package main

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/actions/scaleset"

	"gitlab.com/dunn.dev/forgehand/internal/config"
	"gitlab.com/dunn.dev/forgehand/internal/fleet"
	"gitlab.com/dunn.dev/forgehand/internal/fleettest"
)

const partlyNote = "READY=1\nSTATUS=serving 1 of 2 scale sets; the log says why the rest cannot start"

// brokenRig has a scale set "example" that starts and one "pci" whose plugin
// answers each start with what start returns for its number, from 1 on.
type brokenRig struct {
	*rig
	pci *fleettest.Fake

	mu    sync.Mutex
	tries []time.Time
}

func newBrokenRig(t *testing.T, cfg *config.Config, start func(try int) error) *brokenRig {
	pci := cfg.ScaleSets[0]
	pci.Name = "pci"
	// First, so that the test covers a failure before the others start.
	cfg.ScaleSets = append([]config.ScaleSet{pci}, cfg.ScaleSets...)
	b := &brokenRig{rig: newRig(t, cfg), pci: fleettest.NewFake(fleet.Options{})}
	b.d.deps.startFleet = func(_ config.Autoscaler, o fleet.Options) (fleet.Fleet, error) {
		if o.Name != "pci" {
			return b.fl, nil
		}
		b.mu.Lock()
		b.tries = append(b.tries, time.Now())
		n := len(b.tries)
		b.mu.Unlock()
		if err := start(n); err != nil {
			return nil, err
		}
		return b.pci, nil
	}
	return b
}

func (b *brokenRig) tried() []time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.tries)
}

func (b *brokenRig) wantStopped(within time.Duration) {
	b.t.Helper()
	if err, ok := b.result(within); !ok || err != nil {
		b.t.Fatalf("run = %v (returned %v)\nlog:\n%s", err, ok, b.out)
	}
}

func TestAScaleSetThatCannotStartIsRetriedBesideTheOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBrokenRig(t, testConfig(5), func(try int) error {
			switch {
			case try <= 3:
				return errors.New("bound to the host's driver")
			case try <= 20:
				return errors.New("no such device")
			}
			return nil
		})
		b.d.reconnectMin, b.d.fleetRetryMax = 5*time.Second, 5*time.Minute
		b.start()
		b.wait("READY without the broken scale set", func() bool { return slices.Contains(b.notified(), partlyNote) })
		if n := b.sessions(); n != 1 {
			t.Errorf("%d sessions, want the healthy scale set's alone", n)
		}

		time.Sleep(3 * time.Hour)
		synctest.Wait()
		tries := b.tried()
		if len(tries) != 21 {
			t.Fatalf("%d starts, want 21", len(tries))
		}
		if first, last := tries[1].Sub(tries[0]), tries[20].Sub(tries[19]); first < 5*time.Second || first > 6*time.Second || last != 5*time.Minute {
			t.Errorf("pauses went from %s to %s, want 5s to 5m", first, last)
		}
		for line, want := range map[string]int{
			"[ERROR] scale set cannot start: serving the others":       1,
			"[ERROR] scale set still cannot start, for another reason": 1,
			"scale set started after earlier failures":                 1,
		} {
			if got := strings.Count(b.out.String(), line); got != want {
				t.Errorf("%q logged %d times, want %d", line, got, want)
			}
		}
		notes := b.notified()
		if got, want := notes[len(notes)-1], "READY=1\nSTATUS=serving 2 scale sets"; got != want || b.sessions() != 2 {
			t.Errorf("last note %q with %d sessions, want %q with 2", got, b.sessions(), want)
		}

		b.sigs <- syscall.SIGTERM
		b.wantStopped(5 * time.Second)
		if !b.pci.IsShutdown() || !b.fl.IsShutdown() {
			t.Error("a fleet was not shut down")
		}
	})
}

func TestAnOutdatedStatusIsNotSent(t *testing.T) {
	r := newBrokenRig(t, testConfig(5), nil)
	connected := make(chan struct{})
	close(connected)
	units := []*unit{{connected: connected}, {connected: connected}}
	r.d.announceReady(context.Background(), units)
	r.d.announceReady(context.Background(), units[:1])
	if got := r.notified(); !slices.Equal(got, []string{"READY=1\nSTATUS=serving 2 scale sets"}) {
		t.Errorf("notified %q, want the count of 2 alone", got)
	}
}

func TestRunEndsWhenNoScaleSetCanStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBrokenRig(t, testConfig(5), nil)
		b.d.deps.startFleet = func(_ config.Autoscaler, o fleet.Options) (fleet.Fleet, error) {
			return nil, errors.New("no plugin for " + o.Name)
		}
		b.start()
		err, ok := b.result(time.Second)
		if !ok || err == nil || !strings.Contains(err.Error(), `scaleset "pci": no plugin for pci`) || !strings.Contains(err.Error(), `scaleset "example": no plugin for example`) {
			t.Fatalf("run = %v (returned %v), want both failures", err, ok)
		}
	})
}

func TestAMistakeThatCheckFindsEndsRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(5)
		cfg.ScaleSets[0].Autoscaler.Plugin = "good"
		b := newBrokenRig(t, cfg, func(int) error { return nil })
		cfg.ScaleSets[0].Autoscaler.Plugin = "missing"
		b.d.deps.lookPlugin = func(plugin string) (string, error) {
			if plugin == "missing" {
				return "", errors.New("not found")
			}
			return plugin, nil
		}
		b.start()
		if err, ok := b.result(time.Second); !ok || err == nil || !strings.Contains(err.Error(), "install the plugin") {
			t.Fatalf("run = %v (returned %v), want the missing plugin", err, ok)
		}
		if n := len(b.tried()); n != 0 {
			t.Errorf("the plugin was started %d times", n)
		}
	})
}

func TestSignalsEndTheRetries(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGQUIT, syscall.SIGUSR1} {
		t.Run(sig.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Setenv("STATE_DIRECTORY", t.TempDir())
				cfg := testConfig(5)
				cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = true
				b := newBrokenRig(t, cfg, func(int) error { return errors.New("bound to the host's driver") })
				b.d.reconnectMin = time.Hour
				b.start()
				b.wait("READY", func() bool { return slices.Contains(b.notified(), partlyNote) })
				b.sigs <- sig
				b.wantStopped(time.Second)
				time.Sleep(2 * time.Hour)
				if n := len(b.tried()); n != 1 {
					t.Errorf("%d starts, want none after the signal", n)
				}
			})
		})
	}
}

// The retried start may adopt a VM with a running job, so a drain that begins
// meanwhile has to wait for it.
func TestADrainWaitsForTheJobsOfAScaleSetThatWasStarting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Setenv("STATE_DIRECTORY", t.TempDir())
		cfg := testConfig(5)
		cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = true
		gate := make(chan struct{})
		b := newBrokenRig(t, cfg, func(try int) error {
			if try == 1 {
				return errors.New("bound to the host's driver")
			}
			<-gate
			return nil
		})
		b.api.Runners["vm-old"] = &scaleset.RunnerReference{ID: 1, Name: "vm-old"}
		b.api.SetRemoveErr(scaleset.JobStillRunningError)
		b.pci.Restore("example-1", &fleettest.FakeInstance{ID: "vm-old"})
		b.start()
		b.wait("the second start", func() bool { return len(b.tried()) == 2 })
		b.sigs <- syscall.SIGQUIT
		b.wait("the drain", func() bool { return slices.Contains(b.notified(), drainingNote) })
		close(gate)
		if err, ok := b.result(stillRunning); ok {
			t.Fatalf("run returned (%v) while an adopted job was running", err)
		}
		if b.pci.IsShutdown() {
			t.Error("the fleet with the running job was shut down")
		}
		b.sigs <- syscall.SIGTERM
		if _, ok := b.result(10 * time.Second); !ok {
			t.Fatal("run did not stop")
		}
	})
}

func TestAFleetRetriedTooLateIsDiscarded(t *testing.T) {
	for _, c := range []struct {
		sig          syscall.Signal
		static, shut bool
	}{
		{syscall.SIGTERM, true, true},
		{syscall.SIGQUIT, true, false},
		{syscall.SIGQUIT, false, true},
	} {
		t.Run(c.sig.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Setenv("STATE_DIRECTORY", t.TempDir())
				cfg := testConfig(1)
				cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = c.static
				gate := make(chan struct{})
				b := newBrokenRig(t, cfg, func(try int) error {
					if try == 1 {
						return errors.New("bound to the host's driver")
					}
					<-gate
					return nil
				})
				b.start()
				b.wait("the second start", func() bool { return len(b.tried()) == 2 })
				b.sigs <- c.sig
				b.wantStopped(5 * time.Second)
				close(gate)
				synctest.Wait()
				if got := b.pci.IsShutdown(); got != c.shut {
					t.Errorf("late fleet shut down = %v with static=%v, want %v", got, c.static, c.shut)
				}
			})
		})
	}
}
