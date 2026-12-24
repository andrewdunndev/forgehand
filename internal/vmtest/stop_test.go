package vmtest

import (
	"os"
	"strings"
	"syscall"
	"testing"
)

// TestStopDuringCreation stops the daemon while the plugin creates a VM that
// the daemon has not discovered yet. Neither the VM nor its volume may stay.
func TestStopDuringCreation(t *testing.T) {
	d := startDaemon(t, "stop-", 1, 1, extra{})
	discovered := func() bool {
		log, err := os.ReadFile(d.cmd.Stdout.(*os.File).Name())
		if err != nil {
			t.Fatal(err)
		}
		return strings.Contains(string(log), "instance discovery")
	}

	d.wait("the volume of the first VM", limit, func() bool { return len(d.volumes()) > 0 })
	// The frozen daemon cannot discover the VM, but its plugin still creates it.
	if err := d.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	d.wait("the first VM", limit, func() bool { return len(d.domains()) > 0 })
	if discovered() {
		t.Fatal("the daemon discovered the VM before the stop, so no creation was in flight")
	}

	// SIGTERM is pending when SIGCONT lets the daemon run again.
	d.terminate()
	if err := d.cmd.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	d.ends("SIGTERM", 0)
	if !discovered() {
		t.Error("the daemon's log never names the discovery of the VM, so this test cannot tell when it happens")
	}
}
