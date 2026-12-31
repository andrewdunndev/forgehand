package vmtest

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"gitlab.com/gitlab-org/fleeting/fleeting/connector"
	"gitlab.com/gitlab-org/fleeting/fleeting/provider"

	"gitlab.com/dunn.dev/forgehand/internal/runner"
)

const (
	// nvramEnv names a qcow2 volume in the pool "images" with empty UEFI
	// variables, which the plugin's scripts/vm-suite.sh puts there.
	nvramEnv = "FLEETING_LIBVIRT_NVRAM_TEMPLATE"

	// The hash is the one in release.sha256 beside the release's binaries.
	gitlabRunnerVersion = "19.7.0"
	gitlabRunnerSHA256  = "b6136a264e6576c6ac9df727d1922d39988e85e6163f39009d8bc529d64e8aa1"

	// leased is the shortest lease the plugin takes, and leaseLimit bounds a
	// wait for one to run out.
	leased     = `reap_after = "5m"`
	leaseLimit = 7 * time.Minute
	// reapMargin is how many seconds after its end the reaper still leaves a
	// lease alone.
	reapMargin = 60
	never      = math.MaxInt64
)

// slow marks a test that waits minutes for a lease or a guard to run out. All
// of these wait at the same time, after the tests that restart libvirt.
func slow(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("slow")
	}
	suite(t)
	t.Parallel()
}

// TestReapLate kills the daemon under a job. The job must end as if nothing had
// happened, and the reaper must leave the VM alone until its lease has run out.
func TestReapLate(t *testing.T) {
	slow(t)
	key := newGuestKey(t)
	d := startDaemon(t, "late-", 1, 0, extra{plugin: leased, ready: key.install})
	j := d.github.queue()
	vm := d.runnerOf(j)
	g := &guest{t: t, vm: vm, key: key}
	qemu := d.qemus([]string{vm})
	r := newReaper(t)

	l := r.crash(d, vm)
	r.gone(vm, l.Expires)
	if got := g.runner(); got != "listeners=1 exit=none" {
		t.Fatalf("after the daemon's death the job's runner in the guest is %q, want it running", got)
	}

	d.github.finish(j)
	await(t, "the runner in the guest to end its job with code 0", limit, time.Second, func() bool { return g.runner() == "listeners=0 exit=0" })
	if left := l.Expires - uptime(t); left <= 0 {
		t.Fatalf("the lease ran out %d s before the job ended, so this proves nothing", -left)
	}
	r.gone(vm, l.Expires)
	if now := d.qemus([]string{vm}); !slices.Equal(now, qemu) {
		t.Fatalf("the QEMU process of %s was %v and is %v", vm, qemu, now)
	}

	r.reaps(d, vm, l)
}

// TestReapRunner kills a real gitlab-runner under a job. Its VM boots UEFI, so
// the reaper has a domain, a disk and an NVRAM volume to remove.
func TestReapRunner(t *testing.T) {
	slow(t)
	nvram := os.Getenv(nvramEnv)
	if nvram == "" {
		t.Skipf("%s is not set", nvramEnv)
	}
	plugin, volume := suite(t)
	bin := gitlabRunner(t)
	key := newGuestKey(t)
	const started = "/run/job-started"
	gitlab := httptest.NewServer(gitlabStandIn("touch " + started + "; sleep 3600"))
	t.Cleanup(gitlab.Close)

	d := &daemon{t: t, prefix: "glr-", address: freeAddress()}
	dir := t.TempDir()
	conf := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(conf, fmt.Appendf(nil, `
listen_address = %q
concurrent = 1
check_interval = 3
[[runners]]
name = "vmtest"
url = %q
token = "stand-in"
executor = "instance"
builds_dir = "/root/builds"
cache_dir = "/root/cache"
[runners.autoscaler]
plugin = %q
capacity_per_instance = 1
max_use_count = 1
max_instances = 1
instance_ready_command = %q
[runners.autoscaler.plugin_config]
pool_name = "images"
base_volume_name = %q
name_prefix = "glr-"
firmware = "efi"
nvram_template = %q
vcpu_count = 1
memory_mib = 768
%s
[runners.autoscaler.connector_config]
username = "root"
[[runners.autoscaler.policy]]
idle_count = 0
`, d.address, gitlab.URL, plugin, key.install, volume, nvram, leased), 0o600); err != nil {
		t.Fatal(err)
	}
	d.start(exec.Command(bin, "run", "--config", conf, "--working-directory", dir))

	vm := d.acquired()
	g := &guest{t: t, vm: vm, key: key}
	d.wait("the job's script to run in the guest", vmLimit, func() bool {
		out, err := g.try("[ -e " + started + " ] && echo yes")
		return err == nil && out == "yes"
	})
	if got := g.run("[ -d /sys/firmware/efi ] && echo UEFI || echo BIOS"); got != "UEFI" {
		t.Fatalf("the guest booted with %s, so it proves nothing about NVRAM", got)
	}
	r := newReaper(t)

	l := r.crash(d, vm)
	r.gone(vm, l.Expires)
	d.qemus([]string{vm})
	if got, want := d.volumes(), []string{vm, vm + ".nvram"}; !slices.Equal(got, want) {
		t.Fatalf("after gitlab-runner's death the volumes are %v, want %v", got, want)
	}

	r.reaps(d, vm, l)
}

// TestPluginCut takes libvirt away from one plugin until the lease of its VM
// has run out. The daemon lives, so its job may too: the reaper must leave the
// VM alone, and the daemon must report the job that waits for another one.
func TestPluginCut(t *testing.T) {
	slow(t)
	key := newGuestKey(t)
	libvirt := newRelay(t)
	d := startDaemon(t, "cut-", 2, 0, extra{plugin: leased + "\nuri = \"" + libvirt.uri + "\"", ready: key.install})
	vm := d.runnerOf(d.github.queue())
	g := &guest{t: t, vm: vm, key: key}
	d.wait("no job to wait while the only one runs", limit, func() bool { return d.waiting("0") })
	qemu, plugin := d.qemus([]string{vm}), d.plugins()
	r := newReaper(t)

	libvirt.cut()
	l := d.leaseOf(vm)
	next := d.github.queue()
	d.wait("the daemon to report the job that waits", limit, func() bool { return d.waiting("1") })
	d.wait("the lease to have run out for longer than the reaper's margin", leaseLimit, func() bool {
		time.Sleep(5 * time.Second)
		if !d.waiting("1") {
			t.Fatalf("job %d waits for a VM that libvirt cannot create, but the daemon no longer reports it", next.id)
		}
		before := uptime(t)
		r.gone(vm, never)
		return before-reapMargin > l.Expires
	})
	if now := d.leaseOf(vm); now != l {
		t.Fatalf("the lease was %+v and is %+v, so the plugin still reached libvirt", l, now)
	}
	if now := d.plugins(); len(plugin) != 1 || !slices.Equal(now, plugin) {
		t.Fatalf("the daemon's plugin was process %v and is %v, want one that lives on", plugin, now)
	}
	if now := d.qemus([]string{vm}); !slices.Equal(now, qemu) {
		t.Fatalf("the QEMU process of %s was %v and is %v", vm, qemu, now)
	}
	if got := g.runner(); got != "listeners=1 exit=none" {
		t.Errorf("the job's runner in the guest is %q, want it running", got)
	}
	if got := d.domains(); !slices.Equal(got, []string{vm}) {
		t.Errorf("the VMs are %v, want only %s while libvirt is cut", got, vm)
	}

	// The daemon's life is all that kept the VM.
	r.reaps(d, vm, r.crash(d, vm))
}

// TestIdleGuard kills the daemon while its runner still waits for a job. The
// guard in the guest must stop that runner, or it could take a job much later
// and lose it to the reaper.
func TestIdleGuard(t *testing.T) {
	slow(t)
	const (
		wait  = 30 * time.Second
		guard = 2*wait + 5*time.Minute
	)
	key := newGuestKey(t)
	d := startDaemon(t, "guard-", 1, 0, extra{
		runner: fmt.Sprintf("listen_timeout = %q\nidle_timeout = %q", wait, wait),
		ready:  key.install,
		// GitHub has no job for this one.
		script: "#!/bin/sh\necho '" + runner.MarkerListening + "'\nexec sleep 3600\n",
	})
	d.github.queue()
	vm := d.acquired()
	g := &guest{t: t, vm: vm, key: key}
	const listening = "grep -c '^" + runner.MarkerListening + "' /opt/actions-runner/runner.log"
	d.wait("the runner in the guest to listen", vmLimit, func() bool {
		out, err := g.try(listening)
		return err == nil && out == "1"
	})
	qemu := d.qemus([]string{vm})

	d.crash()
	const waits = "sleepers=1 exit=none"
	state := func() string {
		return g.run("cd /opt/actions-runner; echo sleepers=$(pgrep -fc '^sleep 3600$') exit=$(cat runner.exit 2>/dev/null || echo none)")
	}
	if got := state(); got != waits {
		t.Fatalf("after the daemon's death the runner in the guest is %q, want %q", got, waits)
	}

	listened, last, end := time.Now(), time.Now(), waits
	// The guard counts its own short sleeps, so it is late by what the commands
	// between them take: up to 30 s here on a slow machine.
	await(t, "the guard in the guest to stop a runner without a job", guard+guard/4, 2*time.Second, func() bool {
		if end = state(); end == waits {
			last = time.Now()
		}
		return !strings.HasSuffix(end, " exit=none")
	}, func() {
		// Tells a slow guard from a stuck one.
		out, err := g.try("exec 2>&1; cd /opt/actions-runner; uptime; ps -o pid,ppid,stat,etime,time,args -s \"$(cat runner.pid)\"; tail -n 20 runner.log")
		t.Logf("the guest after the wait (error: %v):\n%s", err, out)
	})
	// The test saw the runner a little after the guard began to count.
	if alive := last.Sub(listened); alive < guard-wait {
		t.Errorf("the runner ended %s after the daemon, which is before the guard's %s", alive, guard)
	}
	// 143 is an end by SIGTERM.
	if want := "sleepers=0 exit=143"; end != want {
		t.Errorf("the runner in the guest is %q, want %q", end, want)
	}
	if log := g.run("cat /opt/actions-runner/runner.log"); !strings.Contains(log, "no job started within "+guard.String()) {
		t.Errorf("runner.log does not say why the runner ended:\n%s", log)
	}
	if now := d.qemus([]string{vm}); !slices.Equal(now, qemu) {
		t.Errorf("the QEMU process of %s was %v and is %v", vm, qemu, now)
	}

	// Without a lease the VM stays until someone removes it. A longer one would
	// only make this test wait for the reaper as well.
	virsh(t, "destroy", vm)
	virsh(t, "vol-delete", "--pool", "images", vm)
	d.empty()
}

// await polls until ok. When that takes longer than limit, it calls late and
// fails the test.
func await(t *testing.T, what string, limit, every time.Duration, ok func() bool, late ...func()) {
	t.Helper()
	defer logWait(t, what, time.Now())
	for end := time.Now().Add(limit); !ok(); time.Sleep(every) {
		if time.Now().After(end) {
			for _, f := range late {
				f()
			}
			t.Fatalf("waited %s for %s", limit, what)
		}
	}
}

// crash kills the daemon and its plugin, as a service manager ends what a dead
// daemon leaves behind.
func (d *daemon) crash() {
	d.t.Helper()
	select {
	case <-d.exited:
		d.t.Fatal("the daemon had exited before the test killed it")
	default:
	}
	if err := syscall.Kill(-d.cmd.Process.Pid, syscall.SIGKILL); err != nil {
		d.t.Fatal(err)
	}
	select {
	case <-d.exited:
	case <-time.After(limit):
		d.t.Fatalf("waited %s for the daemon to die of SIGKILL", limit)
	}
	if s, ok := d.cmd.ProcessState.Sys().(syscall.WaitStatus); !ok || s.Signal() != syscall.SIGKILL {
		d.t.Fatalf("the daemon ended with %v, not of SIGKILL", d.cmd.ProcessState)
	}
}

// acquired waits until a job has the daemon's only VM, and returns its name. By
// then the VM has taken the test's key. A guest that is asked sooner counts the
// refused logins and may shut the daemon out as well.
func (d *daemon) acquired() string {
	d.t.Helper()
	d.wait("a VM to be ready and handed to a job", vmLimit, func() bool {
		for line := range strings.Lines(d.metrics()) {
			if strings.Contains(line, `state="acquired"`) && strings.HasSuffix(line, " 1\n") {
				return true
			}
		}
		return false
	})
	vms := d.domains()
	if len(vms) != 1 {
		d.t.Fatalf("the VMs are %v, want one", vms)
	}
	return vms[0]
}

// plugins lists the plugin's processes that belong to this daemon.
func (d *daemon) plugins() []int {
	plugin := os.Getenv(pluginEnv)
	return slices.DeleteFunc(processes(func(args []string) bool { return args[0] == plugin }), func(pid int) bool {
		group, err := syscall.Getpgid(pid)
		return err != nil || group != d.cmd.Process.Pid
	})
}

func (d *daemon) waiting(jobs string) bool {
	return strings.Contains(d.metrics(), `forgehand_waiting_jobs{scaleset="vmtest"} `+jobs+"\n")
}

// lease is what the plugin wrote into a VM's metadata.
type lease struct {
	PID     int   `xml:"daemon>pid"`
	Expires int64 `xml:"expires"` // in seconds since boot
}

// leaseOf reads a VM's lease, which must name this daemon.
func (d *daemon) leaseOf(vm string) lease {
	d.t.Helper()
	var l lease
	out := virsh(d.t, "metadata", vm, "urn:fleeting-plugin-libvirt:lease:v1")
	if err := xml.Unmarshal([]byte(out), &l); err != nil || l.Expires == 0 {
		d.t.Fatalf("the lease of %s is %q: %v", vm, out, err)
	}
	if l.PID != d.cmd.Process.Pid {
		d.t.Fatalf("the lease of %s names process %d, not the daemon, %d", vm, l.PID, d.cmd.Process.Pid)
	}
	return l
}

func uptime(t *testing.T) int64 {
	t.Helper()
	b, err := os.ReadFile("/proc/uptime")
	if err != nil {
		t.Fatal(err)
	}
	var s int64
	if _, err := fmt.Sscanf(string(b), "%d", &s); err != nil {
		t.Fatal(err)
	}
	return s
}

// reaper runs the plugin's reap subcommand as another user than the daemon's.
type reaper struct {
	t   *testing.T
	uri string
	// from is the first of reapRuns to judge.
	from int
}

// A reaper looks at every VM, so one test's reaper may remove another's VM.
// Runs take turns, and each records what libvirt had before and after it.
var reapRuns struct {
	sync.Mutex
	all []reapRun
}

type reapRun struct {
	start, end    int64 // in seconds since boot
	before, after []string
	out           string
}

func newReaper(t *testing.T) *reaper {
	t.Helper()
	return &reaper{t: t, uri: newRelay(t).uri}
}

// run runs the reaper once. The caller holds reapRuns.
func (r *reaper) run() {
	r.t.Helper()
	const nobody = 65534
	ctx, cancel := context.WithTimeout(context.Background(), callLimit)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Getenv(pluginEnv), "reap", "-uri", r.uri)
	cmd.Dir = "/"
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: nobody, Gid: nobody}}

	var run reapRun
	run.before = strings.Fields(virsh(r.t, "list", "--name"))
	run.start = uptime(r.t)
	out, err := cmd.CombinedOutput()
	run.end = uptime(r.t)
	run.after = strings.Fields(virsh(r.t, "list", "--name"))
	run.out = string(out)
	reapRuns.all = append(reapRuns.all, run)
	if err != nil {
		r.t.Fatalf("reap: %v\n%s", err, out)
	}
}

// crash kills the daemon between two reaper runs, and returns the lease that it
// left on the VM. Only the runs after it are judged by that lease.
func (r *reaper) crash(d *daemon, vm string) lease {
	r.t.Helper()
	reapRuns.Lock()
	defer reapRuns.Unlock()
	d.crash()
	r.from = len(reapRuns.all)
	return d.leaseOf(vm)
}

// gone runs the reaper and reports whether the VM was removed by this run or an
// earlier one. It fails the test if that was wrong. While the VM's daemon lives,
// expires is never.
func (r *reaper) gone(vm string, expires int64) bool {
	r.t.Helper()
	reapRuns.Lock()
	defer reapRuns.Unlock()
	r.run()
	gone, err := judge(reapRuns.all[r.from:], vm, expires)
	if err != nil {
		r.t.Fatal(err)
	}
	return gone
}

// reaps runs the reaper until it has removed the VM of a dead daemon, which
// must be right after the lease and its margin, and then looks for leftovers.
func (r *reaper) reaps(d *daemon, vm string, l lease) {
	r.t.Helper()
	await(r.t, "the reaper to remove "+vm, leaseLimit, 5*time.Second, func() bool {
		return r.gone(vm, l.Expires)
	})
	d.empty()
}

// judge reports whether one of the runs removed the VM. It is an error if the
// VM went before its lease and the margin had passed, stayed after that, or
// went between two runs, when no reaper can have removed it.
func judge(runs []reapRun, vm string, expires int64) (gone bool, err error) {
	seen := false
	for _, run := range runs {
		if !slices.Contains(run.before, vm) {
			if seen {
				return false, fmt.Errorf("%s went while no reaper ran", vm)
			}
			continue
		}
		seen = true
		stayed := slices.Contains(run.after, vm)
		switch {
		case !stayed && expires == never:
			return false, fmt.Errorf("the reaper removed %s, but its daemon lives:\n%s", vm, run.out)
		case !stayed && run.end-reapMargin < expires:
			return false, fmt.Errorf("the reaper removed %s at %d s of uptime, but its lease lasts until %d s:\n%s", vm, run.end, expires, run.out)
		case stayed && run.start-reapMargin >= expires:
			return false, fmt.Errorf("the reaper left %s at %d s of uptime, although its lease ended at %d s:\n%s", vm, run.start, expires, run.out)
		case !stayed:
			return true, nil
		}
	}
	return false, nil
}

func TestJudge(t *testing.T) {
	at := func(uptime int64, before, after string) reapRun {
		return reapRun{start: uptime, end: uptime, before: strings.Fields(before), after: strings.Fields(after)}
	}
	early := []reapRun{at(1, "other", "other"), at(100, "vm other", "vm other")}
	for name, tc := range map[string]struct {
		last    reapRun
		expires int64
		gone    bool
		err     string
	}{
		"left before the lease ends":     {at(199, "vm", "vm"), 200, false, ""},
		"left within the margin":         {at(259, "vm", "vm"), 200, false, ""},
		"removed after the margin":       {at(260, "vm other", "other"), 200, true, ""},
		"removed before the lease ends":  {at(199, "vm", ""), 200, false, "lease lasts until"},
		"removed within the margin":      {at(259, "vm", ""), 200, false, "lease lasts until"},
		"left after the margin":          {at(260, "vm", "vm"), 200, false, "although its lease ended"},
		"gone by another hand":           {at(260, "other", "other"), 200, false, "while no reaper ran"},
		"removed while its daemon lives": {at(1000, "vm", ""), never, false, "daemon lives"},
		"left while its daemon lives":    {at(1000, "vm", "vm"), never, false, ""},
	} {
		gone, err := judge(append(slices.Clone(early), tc.last), "vm", tc.expires)
		if gone != tc.gone || (err == nil) != (tc.err == "") || err != nil && !strings.Contains(err.Error(), tc.err) {
			t.Errorf("%s: got %t, %v, want %t and an error with %q", name, gone, err, tc.gone, tc.err)
		}
	}
}

// relay is a second socket to libvirt that any user may open, and that can be
// cut without touching anyone else's connection.
type relay struct {
	uri string
	l   net.Listener

	mu    sync.Mutex
	isCut bool
	conns []net.Conn
}

func newRelay(t *testing.T) *relay {
	t.Helper()
	// Another user cannot enter t.TempDir.
	dir, err := os.MkdirTemp("", "relay")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "sock")
	r := &relay{uri: "qemu+unix:///system?socket=" + url.QueryEscape(sock)}
	if r.l, err = net.Listen("unix", sock); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.cut)
	if err := errors.Join(os.Chmod(dir, 0o755), os.Chmod(sock, 0o666)); err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			down, err := r.l.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("unix", "/run/libvirt/libvirt-sock")
			if err != nil {
				_ = down.Close()
				continue
			}
			r.keep(down, up)
			for _, c := range [][2]net.Conn{{up, down}, {down, up}} {
				go func() {
					_, _ = io.Copy(c[0], c[1])
					_ = c[0].Close()
				}()
			}
		}
	}()
	return r
}

// keep remembers connections for cut, or closes them if that came first.
func (r *relay) keep(conns ...net.Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.conns = append(r.conns, conns...)
	if r.isCut {
		r.hangUp()
	}
}

func (r *relay) hangUp() {
	for _, c := range r.conns {
		_ = c.Close()
	}
}

// cut closes the socket and every connection through it, for good.
func (r *relay) cut() {
	_ = r.l.Close()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.isCut = true
	r.hangUp()
}

// guestKey lets the test into a VM with a key of its own, since the plugin
// keeps the one it made.
type guestKey struct {
	private []byte
	install string // the command that makes a guest take it
}

func newGuestKey(t *testing.T) guestKey {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	const kind = "ssh-ed25519"
	wire := append([]byte{0, 0, 0, byte(len(kind))}, kind...)
	wire = append(append(wire, 0, 0, 0, byte(len(public))), public...)
	return guestKey{
		private: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}),
		// The plugin's key is already there, with no newline after it.
		install: "printf '\\n%s\\n' '" + kind + " " + base64.StdEncoding.EncodeToString(wire) + "' >> /root/.ssh/authorized_keys\n",
	}
}

// guest is a running VM, seen from the inside.
type guest struct {
	t   *testing.T
	vm  string
	key guestKey
}

// try runs a command in the guest and returns its trimmed output.
func (g *guest) try(command string) (string, error) {
	g.t.Helper()
	address := addressOf(g.t, g.vm)
	if address == "" {
		return "", errors.New("it has no address yet")
	}
	ctx, cancel := context.WithTimeout(context.Background(), callLimit)
	defer cancel()
	var out, stderr bytes.Buffer
	err := connector.Run(ctx, provider.ConnectInfo{
		ConnectorConfig: provider.ConnectorConfig{
			OS: "linux", Arch: "amd64", Protocol: provider.ProtocolSSH, Username: "root", Key: g.key.private, Timeout: callLimit,
		},
		InternalAddr: address,
	}, connector.ConnectorOptions{RunOptions: connector.RunOptions{Command: command, Stdout: &out, Stderr: &stderr}})
	if err != nil {
		err = fmt.Errorf("%w: %s", err, stderr.String())
	}
	return strings.TrimSpace(out.String()), err
}

func (g *guest) run(command string) string {
	g.t.Helper()
	out, err := g.try(command)
	if err != nil {
		g.t.Fatalf("in VM %s, %q: %v", g.vm, command, err)
	}
	return out
}

// runner says whether runnerScript runs in the guest, and how it ended.
func (g *guest) runner() string {
	g.t.Helper()
	return g.run("cd /opt/actions-runner; echo listeners=$(pgrep -fc '^/bin/sh bin/Runner[.]Listener') exit=$(cat runner.exit 2>/dev/null || echo none)")
}

// gitlabRunner downloads the pinned gitlab-runner.
func gitlabRunner(t *testing.T) string {
	t.Helper()
	defer logWait(t, "the download of gitlab-runner", time.Now())
	bin := filepath.Join(t.TempDir(), "gitlab-runner")
	from := "https://gitlab-runner-downloads.s3.amazonaws.com/v" + gitlabRunnerVersion + "/binaries/gitlab-runner-linux-amd64"
	ctx, cancel := context.WithTimeout(context.Background(), vmLimit)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "curl", "-fsSL", "--proto", "=https", "--retry", "3", "--retry-all-errors",
		"--speed-limit", "1000000", "--speed-time", "15", "-o", bin, from).CombinedOutput(); err != nil {
		t.Fatalf("downloading %s: %v\n%s", from, err, out)
	}
	f, err := os.Open(bin)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprintf("%x", h.Sum(nil)); got != gitlabRunnerSHA256 {
		t.Fatalf("%s has the SHA-256 %s, want %s", from, got, gitlabRunnerSHA256)
	}
	if err := os.Chmod(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	return bin
}

// gitlabStandIn is as much of GitLab as gitlab-runner needs to run one job. It
// checks nothing and is never asked what happened.
func gitlabStandIn(script string) http.Handler {
	var once sync.Once
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v4/jobs/request", func(w http.ResponseWriter, r *http.Request) {
		status := http.StatusNoContent
		once.Do(func() { status = http.StatusCreated })
		if status == http.StatusNoContent {
			w.WriteHeader(status)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": 1, "token": "stand-in",
			"job_info":    map[string]any{"name": "vmtest", "stage": "test", "project_id": 1, "project_name": "vmtest"},
			"git_info":    map[string]any{"repo_url": "http://" + r.Host + "/vmtest/job.git", "ref": "main", "sha": "0", "ref_type": "branch"},
			"runner_info": map[string]any{"timeout": 7200},
			"variables":   []any{map[string]any{"key": "GIT_STRATEGY", "value": "none", "public": true}},
			"steps":       []any{map[string]any{"name": "script", "script": []string{script}, "timeout": 7200, "when": "on_success"}},
		})
	})
	mux.HandleFunc("PATCH /api/v4/jobs/1/trace", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) })
	mux.HandleFunc("PUT /api/v4/jobs/1", func(http.ResponseWriter, *http.Request) {})
	return mux
}
