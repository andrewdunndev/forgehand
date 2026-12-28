package vmtest

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestBreaker makes every new runner fail while a job runs. The fifth failure
// in a row trips forgehand's breaker. It must then take no more jobs, let the
// running one finish on its VM, and exit with an error.
func TestBreaker(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, "breaker-", 2, 0, extra{})
	first := d.github.queue()
	busy := d.runnerOf(first)
	process := d.qemus([]string{busy})

	d.github.breakRunners()
	d.github.queue()
	failure := regexp.MustCompile(`slot failed: .*runner=(\S+) .*runner exited before it was listening: exit code 3`)
	var failed []string
	// 75 s of this is forgehand's own delay between the attempts.
	d.wait("five runners to exit with code 3", 6*time.Minute, func() bool {
		failed = nil
		for _, m := range failure.FindAllStringSubmatch(d.logged(), -1) {
			failed = append(failed, m[1])
		}
		return len(failed) >= 5 || d.ended()
	})
	vms := append([]string{busy}, failed...)
	slices.Sort(vms)
	ran := d.everRan()
	missing := slices.DeleteFunc(slices.Clone(vms), func(vm string) bool { return slices.Contains(ran, vm) })
	if len(failed) != 5 || len(slices.Compact(vms)) != 6 || len(missing) > 0 {
		t.Fatalf("the runners on %v failed beside the job on %s, and QEMU ran %v; want five failures, each on a VM of its own", failed, busy, ran)
	}
	// On a slow host a VM can be replaced before it is ready.
	for _, vm := range ran {
		if slices.Contains(vms, vm) {
			continue
		}
		for line := range strings.Lines(d.logged()) {
			if strings.Contains(line, vm) {
				t.Logf("VM %s got no runner: %s", vm, strings.TrimSpace(line))
			}
		}
	}

	next := d.github.queue()
	d.wait("forgehand to pass over a new job and delete the failed VMs", limit, func() bool {
		return d.ended() || d.github.declined(next) && len(d.domains()) <= 1 && len(d.volumes()) <= 1
	})
	if doms := d.domains(); !slices.Equal(doms, []string{busy}) {
		t.Fatalf("after the breaker tripped the VMs are %v, want only %s, whose job still runs", doms, busy)
	}
	if now := d.qemus([]string{busy}); !slices.Equal(now, process) {
		t.Fatalf("the QEMU process of %s was %v and is %v after the breaker tripped", busy, process, now)
	}
	d.finish(first)
	d.ends("the breaker tripped and the last job finished", 1)
	if now := d.everRan(); !slices.Equal(now, ran) {
		t.Errorf("QEMU ran %v, want no VM beyond %v once the breaker tripped", now, ran)
	}
}

// TestDeadIdleVM stops the SSH server of one of two idle VMs. forgehand must
// replace that VM before a job gets it, and hand out the healthy one.
func TestDeadIdleVM(t *testing.T) {
	t.Parallel()
	// The test has no key to the guests, so each stops its SSH server when
	// something connects to port 9.
	d := startDaemon(t, "idle-", 2, 2, extra{
		ready: "systemd-run --quiet --socket-property=ListenStream=9 systemctl stop sshd.socket sshd.service",
	})
	ready := func() bool { return strings.Contains(d.metrics(), `state="idle"} 2`) && len(d.domains()) == 2 }
	d.wait("two VMs to be ready and idle", vmLimit, ready)
	vms := d.domains()
	processes := d.qemus(vms)
	dead, healthy := vms[0], vms[1]
	for _, vm := range vms {
		if err := d.dial(vm, "22"); err != nil {
			t.Fatalf("before the fault, SSH to %s: %v", vm, err)
		}
	}

	if err := d.dial(dead, "9"); err != nil {
		t.Fatalf("telling %s to stop its SSH server: %v", dead, err)
	}
	// A refusal comes from the guest's kernel, so the guest still runs.
	d.wait("the guest of "+dead+" to refuse SSH", limit, func() bool { return errors.Is(d.dial(dead, "22"), syscall.ECONNREFUSED) })
	if err := d.dial(healthy, "22"); err != nil {
		t.Fatalf("SSH to %s, which has no fault: %v", healthy, err)
	}
	if now := d.qemus(vms); !slices.Equal(now, processes) {
		t.Fatalf("the QEMU processes of %v were %v and are %v after the fault", vms, processes, now)
	}

	// With two VMs at most, the second job has to wait for a replacement.
	jobs := []*job{d.github.queue(), d.github.queue()}
	used := []string{d.runnerOf(jobs[0]), d.runnerOf(jobs[1])}
	if slices.Contains(used, dead) || !slices.Contains(used, healthy) {
		t.Fatalf("the jobs ran on %v, want %s and a VM that replaced %s", used, healthy, dead)
	}
	if now := d.qemus([]string{healthy}); now[0] != processes[1] {
		t.Fatalf("the QEMU process of %s was %d and is %d", healthy, processes[1], now[0])
	}
	d.gone(dead)
	// Had a job got the dead VM, that VM would be gone too, but as a failure.
	log := d.logged()
	if strings.Contains(log, "slot failed") {
		t.Errorf("forgehand handed out %s, whose SSH server is dead", dead)
	}
	if reason := `instance marked for removal: instance=` + dead + ` .*reason="instance is unhealthy"`; !regexp.MustCompile(reason).MatchString(log) {
		t.Errorf("forgehand deleted %s, but not as unhealthy", dead)
	}

	for i, j := range jobs {
		d.finish(j)
		d.gone(used[i])
	}
	d.wait("two new VMs to be ready and idle", vmLimit, ready)
	d.stop()
}

// TestMemoryBudget wants four VMs from two daemons, each with a plugin process
// of its own, whose shared limit has room for three. The same demand without
// the limit must go over it.
func TestMemoryBudget(t *testing.T) {
	t.Parallel()
	const (
		overheadMiB = 1024
		budgetMiB   = 3 * (memoryMiB + overheadMiB)
	)
	// demand returns the daemons with the two jobs of each, and what their VMs
	// are charged.
	demand := func(t *testing.T, name string, limited bool) ([]*daemon, map[*daemon][]*job, func() int) {
		suite(t)
		partition := "/machine/" + name
		makePartition(t, partition)
		config := fmt.Sprintf("resource_partition = %q", partition)
		if limited {
			config += fmt.Sprintf("\nlock_file = %q\nmemory_overhead_mib = %d\nmemory_budget_mib = { %q = %d }",
				filepath.Join(t.TempDir(), "lock"), overheadMiB, partition, budgetMiB)
		}
		daemons := []*daemon{startDaemon(t, name+"-a-", 2, 0, extra{plugin: config}), startDaemon(t, name+"-b-", 2, 0, extra{plugin: config})}
		jobs := map[*daemon][]*job{}
		for range 2 {
			for _, d := range daemons {
				jobs[d] = append(jobs[d], d.github.queue())
			}
		}
		return daemons, jobs, func() int {
			charged := 0
			for _, mib := range memoryIn(t, partition) {
				charged += mib + overheadMiB
			}
			return charged
		}
	}
	// taken lists the daemon's jobs that run.
	taken := func(d *daemon, jobs []*job) []*job {
		return slices.DeleteFunc(slices.Clone(jobs), func(j *job) bool { return d.github.runner(j) == "" })
	}
	finish := func(d *daemon, jobs []*job) {
		for _, j := range jobs {
			vm := d.runnerOf(j)
			d.finish(j)
			d.gone(vm)
		}
		d.stop()
	}

	t.Run("limit", func(t *testing.T) {
		t.Parallel()
		daemons, jobs, charged := demand(t, "limit", true)
		a, b := daemons[0], daemons[1]
		// A VM too many would run until its job ends, so no wait can miss it.
		within := func() {
			if now := charged(); now > budgetMiB {
				t.Fatalf("the VMs are charged %d MiB, over the shared limit of %d", now, budgetMiB)
			}
		}
		running := func() int { return len(taken(a, jobs[a])) + len(taken(b, jobs[b])) }
		refused := regexp.MustCompile(`(?m)^forgehand_admission_refusals_total\{.*\} [1-9]`)
		a.wait("three jobs to run and the fourth VM to be refused", vmLimit, func() bool {
			within()
			return running() == 3 && charged() == budgetMiB && (refused.MatchString(a.metrics()) || refused.MatchString(b.metrics()))
		})

		// The daemon with one job running waits for memory, which the other frees.
		full, short := a, b
		if len(taken(a, jobs[a])) == 1 {
			full, short = b, a
		}
		ending := jobs[full][0]
		vm := full.runnerOf(ending)
		full.finish(ending)
		full.gone(vm)
		short.wait("the refused VM to start in the memory that the other daemon freed", vmLimit, func() bool {
			within()
			return running() == 4
		})
		if now := charged(); now != budgetMiB {
			t.Errorf("with three jobs running again the VMs are charged %d MiB, want %d", now, budgetMiB)
		}
		finish(full, jobs[full][1:])
		finish(short, jobs[short])
	})

	t.Run("no limit", func(t *testing.T) {
		t.Parallel()
		daemons, jobs, charged := demand(t, "nolimit", false)
		daemons[0].wait("the same demand to go over the limit", vmLimit, func() bool { return charged() > budgetMiB })
		for _, d := range daemons {
			finish(d, jobs[d])
		}
	})
}

func (d *daemon) ended() bool {
	select {
	case <-d.exited:
		return true
	default:
		return false
	}
}

// everRan lists the VMs that QEMU ran, also those deleted since. libvirt keeps
// a log for each.
func (d *daemon) everRan() []string {
	var names []string
	files, _ := filepath.Glob("/var/log/libvirt/qemu/" + d.prefix + "*.log")
	for _, file := range files {
		names = append(names, strings.TrimSuffix(filepath.Base(file), ".log"))
	}
	slices.Sort(names)
	return names
}

func (d *daemon) dial(vm, port string) error {
	d.t.Helper()
	address := addressOf(d.t, vm)
	if address == "" {
		d.t.Fatalf("libvirt has no address for %s", vm)
	}
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(address, port), callLimit)
	if err != nil {
		return err
	}
	return conn.Close()
}

// makePartition makes a cgroup where libvirt looks for the partition when there
// is no systemd to ask for a slice.
func makePartition(t *testing.T, partition string) {
	t.Helper()
	dir := "/sys/fs/cgroup" + partition + ".partition"
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	// The kernel refuses this while a VM is left in it.
	t.Cleanup(func() {
		if err := os.Remove(dir); err != nil {
			t.Errorf("removing the partition: %v", err)
		}
	})
}

// memoryIn returns the memory in MiB of each QEMU process that runs in the
// partition.
func memoryIn(t *testing.T, partition string) []int {
	t.Helper()
	size := regexp.MustCompile(`\x00-m\x00size=(\d+)k`)
	var sizes []int
	for _, pid := range processes(func(args []string) bool { return strings.HasPrefix(filepath.Base(args[0]), "qemu") }) {
		cgroup, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", pid))
		args, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		if len(args) == 0 || !strings.Contains(string(cgroup), partition+".partition/") {
			continue
		}
		m := size.FindSubmatch(args)
		if m == nil {
			t.Fatalf("QEMU process %d does not say how much memory it has: %q", pid, args)
		}
		kib, _ := strconv.Atoi(string(m[1]))
		sizes = append(sizes, kib>>10)
	}
	return sizes
}
