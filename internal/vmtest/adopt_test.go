package vmtest

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestAdopt replaces the daemon under a job, as an upgrade does. The new daemon
// must take over the job's VM and its lease before the old lease runs out, or
// the reaper removes the VM, and must see the job end there.
func TestAdopt(t *testing.T) {
	slow(t)
	key := newGuestKey(t)
	keyPath := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyPath, key.private, 0o600); err != nil {
		t.Fatal(err)
	}
	d := startDaemon(t, "adopt-", 1, 0, extra{
		plugin:    leased,
		volume:    volumeWith(t, key),
		connector: fmt.Sprintf("use_static_credentials = true\nkey_path = %q", keyPath),
	})
	j := d.github.queue()
	vm := d.runnerOf(j)
	d.sees(j)
	g := &guest{t: t, vm: vm, key: key}
	qemu := d.qemus([]string{vm})
	r := newReaper(t)

	d.handOff()
	old := d.leaseOf(vm)
	d.restart()
	d.wait("the new daemon to adopt "+vm, limit, func() bool {
		return regexp.MustCompile(`adopting a restored instance: .*runner=` + vm).MatchString(d.logged())
	})

	d.wait("the old daemon's lease to have run out for longer than the reaper's margin", leaseLimit, func() bool {
		time.Sleep(5 * time.Second)
		before := uptime(t)
		r.gone(vm, never)
		return before-reapMargin > old.Expires
	})
	// The lease that the new daemon took at its start is about to end as well.
	if left := d.leaseOf(vm).Expires - uptime(t); left < 2*60 {
		t.Errorf("the lease of %s ends in %d s, so the new daemon does not renew it", vm, left)
	}
	if now := d.qemus([]string{vm}); !slices.Equal(now, qemu) {
		t.Fatalf("the QEMU process of %s was %v and is %v", vm, qemu, now)
	}
	if got := g.runner(); got != "listeners=1 exit=none" {
		t.Fatalf("the job's runner in the guest is %q, want it running", got)
	}

	d.github.finish(j)
	d.wait("the new daemon to hear that the job succeeded", limit, func() bool {
		return regexp.MustCompile(`job completed: .*runner=` + vm + ` .*result=succeeded`).MatchString(d.logged())
	})
	d.gone(vm)
	if strings.Contains(d.logged(), "slot failed") || strings.Contains(d.metrics(), "forgehand_slot_failures_total{") {
		t.Error("the new daemon counts the adopted job as failed")
	}
	if ran := d.everRan(); !slices.Equal(ran, []string{vm}) {
		t.Errorf("QEMU ran %v, want only %s", ran, vm)
	}
	d.stop()
}

// volumeWith returns a base volume whose guests take the key. A daemon that
// restarts needs one, since the plugin gives a guest only keys that it made.
// The volume is that of a VM which took the key and was then shut down.
func volumeWith(t *testing.T, key guestKey) string {
	t.Helper()
	d := startDaemon(t, "keyed-", 1, 1, extra{ready: key.install})
	d.wait("a VM to have taken the key", vmLimit, func() bool { return strings.Contains(d.metrics(), `state="idle"} 1`) })
	vm := d.domains()[0]
	// A daemon that lives would replace the VM and delete its volume.
	d.crash()
	virsh(t, "shutdown", vm, "--mode", "acpi")
	await(t, "the VM with the key to shut down", limit, time.Second, func() bool { return len(d.domains()) == 0 })
	t.Cleanup(func() { virsh(t, "vol-delete", "--pool", "images", vm) })
	return vm
}

// handOff ends the daemon as an upgrade does: it leaves the VMs of running jobs.
func (d *daemon) handOff() {
	d.t.Helper()
	if err := d.cmd.Process.Signal(syscall.SIGUSR1); err != nil {
		d.t.Fatal(err)
	}
	d.exits("SIGUSR1", 0)
}

// restart starts the daemon again after its end, with the same configuration
// and state.
func (d *daemon) restart() {
	d.t.Helper()
	cmd := exec.Command(d.cmd.Path, d.cmd.Args[1:]...)
	cmd.Env = d.cmd.Env
	d.start(cmd)
}
