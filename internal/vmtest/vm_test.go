// Package vmtest runs the real daemon and the real fleeting-plugin-libvirt
// against real VMs. Only GitHub and the actions runner are stood in for.
package vmtest

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const (
	// pluginEnv names a fleeting-plugin-libvirt binary, and volumeEnv a volume
	// in the pool "images" that boots under BIOS and takes the plugin's key for
	// root. The plugin's scripts/vm-suite.sh sets up both.
	pluginEnv = "FORGEHAND_LIBVIRT_PLUGIN"
	volumeEnv = "FLEETING_LIBVIRT_BASE_VOLUME"

	// vmLimit bounds a wait that includes booting a VM.
	vmLimit = 3 * time.Minute
	limit   = time.Minute
	// callLimit bounds one question to libvirt or the daemon, so that a wait
	// on one that hangs still ends and says what it waited for.
	callLimit = 20 * time.Second

	memoryMiB = 768
)

// TestJob takes one job from GitHub's offer to a deleted VM.
func TestJob(t *testing.T) {
	d := startDaemon(t, "job-", 1, 0, extra{})
	j := d.github.queue()
	vm := d.runnerOf(j)
	if got := d.domains(); !slices.Equal(got, []string{vm}) {
		t.Errorf("runner %s has the job, but the VMs are %v", vm, got)
	}
	if got := d.volumes(); !slices.Equal(got, []string{vm}) {
		t.Errorf("runner %s has the job, but the volumes are %v", vm, got)
	}
	d.finish(j)
	d.gone(vm)
	d.stop()
}

// TestLibvirtRestart restarts libvirt's QEMU daemon under a VM that runs a job
// and an idle one. Both must live on, and forgehand must still delete and
// create VMs. The plugin's connection is to virtproxyd, which stays open.
func TestLibvirtRestart(t *testing.T) {
	d := startDaemon(t, "restart-", 3, 1, extra{})
	first := d.github.queue()
	busy := d.runnerOf(first)
	d.wait("a second VM to be ready and idle", vmLimit, func() bool {
		m := d.metrics()
		return strings.Contains(m, `state="acquired"} 1`) && strings.Contains(m, `state="idle"} 1`)
	})
	before := d.domains()
	if len(before) != 2 || !slices.Contains(before, busy) {
		t.Fatalf("the VMs are %v, want %s and an idle one", before, busy)
	}
	vms := d.qemus(before)

	d.restartLibvirt()

	if after := d.qemus(before); !slices.Equal(after, vms) {
		t.Fatalf("the QEMU processes of %v were %v and are %v after the restart", before, vms, after)
	}

	// One of these takes the idle VM, so the other needs a new one.
	next := []*job{d.github.queue(), d.github.queue()}
	created := 0
	for _, j := range next {
		if !slices.Contains(before, d.runnerOf(j)) {
			created++
		}
	}
	if created != 1 {
		t.Errorf("%d of 2 jobs ran on a VM created after the restart, want 1", created)
	}

	// By now the daemon has listed and created VMs through the restarted
	// libvirt, and must have left the busy one alone.
	if after := d.qemus([]string{busy})[0]; after != vms[slices.Index(before, busy)] {
		t.Fatalf("the QEMU process of %s is %d, no longer one of %v", busy, after, vms)
	}
	d.finish(first)
	d.gone(busy)
	for _, j := range next {
		d.finish(j)
	}

	d.wait("the next idle VM to be ready and the others to be gone", vmLimit, func() bool {
		return strings.Contains(d.metrics(), `state="idle"} 1`) && len(d.domains()) == 1
	})
	d.stop()
}

// daemon is a running forgehand with one scale set, whose VMs carry prefix. In
// TestReapRunner it is a gitlab-runner, with neither github nor address.
type daemon struct {
	t       *testing.T
	github  *standIn
	prefix  string
	address string
	log     string
	cmd     *exec.Cmd
	exited  chan struct{}
}

// extra is configuration that only some tests need.
type extra struct {
	runner    string // more keys of the runner table
	plugin    string // more keys of plugin_config
	connector string // more keys of connector_config
	ready     string // more commands for a VM that has booted
	script    string // in place of runnerScript
	volume    string // in place of the suite's base volume
}

// suite returns the plugin and the base volume to test with.
func suite(t *testing.T) (plugin, volume string) {
	t.Helper()
	plugin, volume = os.Getenv(pluginEnv), os.Getenv(volumeEnv)
	if plugin == "" || volume == "" {
		t.Skipf("%s and %s are not set", pluginEnv, volumeEnv)
	}
	return plugin, volume
}

func startDaemon(t *testing.T, prefix string, maxInstances, idle int, more extra) *daemon {
	t.Helper()
	plugin, volume := suite(t)
	dir := t.TempDir()
	bin := filepath.Join(dir, "forgehand")
	if out, err := exec.Command("go", "build", "-o", bin, "../../cmd/forgehand").CombinedOutput(); err != nil {
		t.Fatalf("building forgehand: %v\n%s", err, out)
	}
	d := &daemon{t: t, github: newStandIn(t), prefix: prefix, address: freeAddress()}

	if more.script == "" {
		more.script = runnerScript
	}
	if more.volume != "" {
		volume = more.volume
	}
	install := "mkdir -p /opt/actions-runner/bin && cd /opt/actions-runner/bin && cat > Runner.Listener <<'EOF' && chmod +x Runner.Listener\n" + more.script + "EOF\n" + more.ready
	conf := filepath.Join(dir, "forgehand.toml")
	if err := os.WriteFile(conf, fmt.Appendf(nil, `
listen_address = %q
[[scalesets]]
name = "vmtest"
url = "https://github.com/owner/repo"
labels = ["vmtest"]
[scalesets.github_app]
client_id = "stand-in"
installation_id = 1
private_key_path = %q
[scalesets.runner]
dir = "/opt/actions-runner"
%s
[scalesets.autoscaler]
plugin = %q
max_instances = %d
instance_ready_command = %q
[scalesets.autoscaler.plugin_config]
pool_name = "images"
base_volume_name = %q
name_prefix = %q
firmware = "bios"
vcpu_count = 1
memory_mib = %d
%s
[scalesets.autoscaler.connector_config]
username = "root"
%s
[[scalesets.autoscaler.policy]]
idle_count = %d
`, d.address, d.github.appKey, more.runner, plugin, maxInstances, install, volume, prefix, memoryMiB, more.plugin, more.connector, idle), 0o600); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(bin, "run", "-c", conf)
	cmd.Env = append(os.Environ(), "HTTPS_PROXY="+d.github.proxy, "SSL_CERT_FILE="+d.github.ca, "STATE_DIRECTORY="+filepath.Join(dir, "state"))
	d.start(cmd)
	return d
}

// start runs cmd as the daemon, in a process group that its plugin shares.
func (d *daemon) start(cmd *exec.Cmd) {
	d.t.Helper()
	d.log = filepath.Join(d.t.TempDir(), "log")
	log, err := os.Create(d.log)
	if err != nil {
		d.t.Fatal(err)
	}
	exited := make(chan struct{})
	d.cmd, d.exited = cmd, exited
	cmd.Stdout, cmd.Stderr = log, log
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		d.t.Fatal(err)
	}
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	d.t.Cleanup(func() {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		<-exited
		if d.t.Failed() {
			out, _ := os.ReadFile(log.Name())
			lines := strings.SplitAfter(string(out), "\n")
			d.t.Logf("the end of the log of %s:\n%s", filepath.Base(cmd.Path), strings.Join(lines[max(0, len(lines)-40):], ""))
		}
	})
}

// stop ends the daemon as a service manager does. It must delete its VMs.
func (d *daemon) stop() {
	d.t.Helper()
	d.terminate()
	d.ends("SIGTERM", 0)
}

func (d *daemon) terminate() {
	d.t.Helper()
	if err := d.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		d.t.Fatal(err)
	}
}

// ends waits until the daemon exits after what, with code and without VMs.
func (d *daemon) ends(what string, code int) {
	d.t.Helper()
	d.exits(what, code)
	d.empty()
}

func (d *daemon) exits(what string, code int) {
	d.t.Helper()
	select {
	case <-d.exited:
	case <-time.After(limit):
		d.t.Fatalf("waited %s for forgehand to exit after %s", limit, what)
	}
	if got := d.cmd.ProcessState.ExitCode(); got != code {
		d.t.Errorf("forgehand exited with code %d after %s, want %d", got, what, code)
	}
}

// wait polls until ok, and fails the test when that takes longer than limit or
// the daemon exits first.
func (d *daemon) wait(what string, limit time.Duration, ok func() bool) {
	d.t.Helper()
	defer logWait(d.t, what, time.Now())
	for end := time.Now().Add(limit); !ok(); {
		if time.Now().After(end) {
			d.t.Fatalf("waited %s for %s", limit, what)
		}
		select {
		case <-d.exited:
			if !ok() {
				d.t.Fatalf("forgehand exited while the test waited for %s", what)
			}
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// logWait shows which wait made a slow run slow.
func logWait(t *testing.T, what string, start time.Time) {
	t.Helper()
	if took := time.Since(start).Round(time.Second); took > 0 {
		t.Logf("%s after waiting for %s", took, what)
	}
}

// runnerOf waits until a runner takes j and returns its name, which is its
// VM's too.
func (d *daemon) runnerOf(j *job) string {
	d.t.Helper()
	d.wait(fmt.Sprintf("a runner to take job %d", j.id), vmLimit, func() bool { return d.github.runner(j) != "" })
	return d.github.runner(j)
}

func (d *daemon) finish(j *job) {
	d.t.Helper()
	// Told that a job ended before it saw the job run, forgehand keeps the VM
	// for two more minutes.
	d.sees(j)
	d.github.finish(j)
	d.wait(fmt.Sprintf("job %d to finish", j.id), limit, func() bool { return d.github.done(j) })
}

// sees waits until the daemon knows that j runs, as every job before it did.
func (d *daemon) sees(j *job) {
	d.t.Helper()
	d.wait(fmt.Sprintf("forgehand to see job %d run", j.id), limit, func() bool {
		return strings.Contains(d.metrics(), fmt.Sprintf("forgehand_started_jobs_total{scaleset=\"vmtest\"} %d\n", d.github.started()))
	})
}

func (d *daemon) gone(vm string) {
	d.t.Helper()
	d.wait("VM "+vm+" and its volume to be deleted after its job", limit, func() bool {
		return !slices.Contains(d.domains(), vm) && !slices.Contains(d.volumes(), vm)
	})
}

var lastPort atomic.Int32

// freeAddress returns a loopback address for one daemon. Its port is below
// those that Linux gives to a listener on port 0, so no such listener can take
// it before the daemon does.
func freeAddress() string {
	return fmt.Sprintf("127.0.0.1:%d", 20000+lastPort.Add(1))
}

func (d *daemon) logged() string {
	out, _ := os.ReadFile(d.log)
	return string(out)
}

// empty checks that none of the daemon's VMs and volumes are left.
func (d *daemon) empty() {
	d.t.Helper()
	if doms, vols := d.domains(), d.volumes(); len(doms)+len(vols) > 0 {
		d.t.Errorf("the VMs %v and the volumes %v are left behind", doms, vols)
	}
}

func (d *daemon) metrics() string {
	client := http.Client{Timeout: callLimit}
	resp, err := client.Get("http://" + d.address + "/metrics")
	if err != nil {
		return ""
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	return string(body)
}

// domains lists the daemon's VMs, and volumes its volumes.
func (d *daemon) domains() []string {
	d.t.Helper()
	return d.virsh("list", "--all", "--name")
}

func (d *daemon) volumes() []string {
	d.t.Helper()
	return d.virsh("vol-list", "--pool", "images")
}

// virsh returns the first word of each line of the command's output that
// starts with the daemon's prefix.
func (d *daemon) virsh(args ...string) []string {
	d.t.Helper()
	var names []string
	for line := range strings.Lines(virsh(d.t, args...)) {
		if f := strings.Fields(line); len(f) > 0 && strings.HasPrefix(f[0], d.prefix) {
			names = append(names, f[0])
		}
	}
	slices.Sort(names)
	return names
}

func virsh(t *testing.T, args ...string) string {
	t.Helper()
	var stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), callLimit)
	defer cancel()
	cmd := exec.CommandContext(ctx, "virsh", append([]string{"--connect", "qemu:///system"}, args...)...)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("virsh %s: %v: %s", strings.Join(args, " "), err, stderr.String())
	}
	return string(out)
}

// addressOf returns the VM's address, or nothing while libvirt knows none.
func addressOf(t *testing.T, vm string) string {
	t.Helper()
	for line := range strings.Lines(virsh(t, "domifaddr", vm)) {
		if f := strings.Fields(line); len(f) == 4 && f[2] == "ipv4" {
			address, _, _ := strings.Cut(f[3], "/")
			return address
		}
	}
	return ""
}

// qemus returns the process of each VM.
func (d *daemon) qemus(vms []string) []int {
	d.t.Helper()
	var pids []int
	for _, vm := range vms {
		found := processes(func(args []string) bool { return slices.Contains(args, "guest="+vm+",debug-threads=on") })
		if len(found) != 1 {
			d.t.Fatalf("VM %s has the QEMU processes %v, want one", vm, found)
		}
		pids = append(pids, found[0])
	}
	return pids
}

// restartLibvirt does what a service manager would, and returns once the new
// virtqemud answers.
func (d *daemon) restartLibvirt() {
	d.t.Helper()
	running := func() []int {
		return processes(func(args []string) bool { return filepath.Base(args[0]) == "virtqemud" })
	}
	old := running()
	if len(old) != 1 {
		d.t.Fatalf("the virtqemud processes are %v, want one", old)
	}
	if err := syscall.Kill(old[0], syscall.SIGTERM); err != nil {
		d.t.Fatal(err)
	}
	d.wait("virtqemud to exit after SIGTERM", limit, func() bool { return len(running()) == 0 })
	if err := exec.Command("virtqemud", "--daemon").Run(); err != nil {
		d.t.Fatalf("starting virtqemud again: %v", err)
	}
	// The process that puts virtqemud in the background can outlast the command.
	d.wait("exactly one new virtqemud to be left", limit, func() bool {
		now := running()
		return len(now) == 1 && now[0] != old[0]
	})
}

// processes lists the processes whose arguments match. A process that has
// exited but was not reaped has no arguments, so it does not count.
func processes(match func(args []string) bool) []int {
	var pids []int
	files, _ := filepath.Glob("/proc/[0-9]*/cmdline")
	for _, file := range files {
		raw, _ := os.ReadFile(file)
		if len(raw) == 0 || !match(strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00")) {
			continue
		}
		pid, _ := strconv.Atoi(filepath.Base(filepath.Dir(file)))
		pids = append(pids, pid)
	}
	return pids
}
