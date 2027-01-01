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
	"github.com/hashicorp/go-hclog"
	"gitlab.com/gitlab-org/fleeting/fleeting/plugin/fleeting-plugin-dummy"
	"gitlab.com/gitlab-org/fleeting/fleeting/provider"

	"gitlab.com/dunn.dev/forgehand/internal/config"
	"gitlab.com/dunn.dev/forgehand/internal/fleet"
	"gitlab.com/dunn.dev/forgehand/internal/fleettest"
)

const partlyNote = "READY=1\nSTATUS=serving 1 of 2 scale sets; see the log for why these cannot start: pci"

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
		o.Logger.Info("instance rate limiting")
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
		b.d.reconnectMin = 5 * time.Second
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
		if first, last := tries[1].Sub(tries[0]), tries[20].Sub(tries[19]); first < 5*time.Second || first > 6*time.Second || last != time.Minute {
			t.Errorf("pauses went from %s to %s, want 5s to 1m", first, last)
		}
		for line, want := range map[string]int{
			"[ERROR] scale set cannot start: trying it again: scaleset=pci at_least_every=1m0s": 1,
			"[ERROR] scale set still cannot start, for another reason":                          1,
			"scale set started after earlier failures":                                          1,
			"[INFO]  instance rate limiting":                                                    1,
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
	r.d.serving = map[string]*serving{}
	for _, s := range r.d.cfg.ScaleSets {
		r.d.serving[s.Name] = &serving{wait: fleet.NewWait(r.d.log, s.Name)}
	}
	connected := make(chan struct{})
	close(connected)
	units := []*unit{{name: "pci", connected: connected}, {name: "example", connected: connected}}
	r.d.announceReady(context.Background(), units)
	r.d.announceReady(context.Background(), units[:1])
	if got := r.notified(); !slices.Equal(got, []string{"READY=1\nSTATUS=serving 2 scale sets"}) {
		t.Errorf("notified %q, want the count of 2 alone", got)
	}
}

func TestADaemonWithNoScaleSetServingWaitsForOne(t *testing.T) {
	const none = "serving 0 of 2 scale sets; see the log for why these cannot start: pci, example"
	synctest.Test(t, func(t *testing.T) {
		b := newBrokenRig(t, testConfig(5), nil)
		fixed := make(chan struct{})
		b.d.deps.startFleet = func(_ config.Autoscaler, o fleet.Options) (fleet.Fleet, error) {
			select {
			case <-fixed:
			default:
				return nil, errors.New("no plugin for " + o.Name)
			}
			if o.Name == "pci" {
				return nil, errors.New("bound to the host's driver")
			}
			return b.fl, nil
		}
		b.start()
		time.Sleep(time.Hour)
		if err, ok := b.result(0); ok {
			t.Fatalf("run returned (%v)", err)
		}
		if got := b.notified(); !slices.Equal(got, []string{"STATUS=" + none}) {
			t.Errorf("notified %q, want the status alone: nothing serves", got)
		}
		close(fixed)
		time.Sleep(time.Minute)
		b.wait("READY", func() bool { return slices.Contains(b.notified(), partlyNote) })
		b.sigs <- syscall.SIGTERM
		b.wantStopped(5 * time.Second)
	})
}

// What systemd does at TimeoutStartSec, with the unit's KillSignal.
func TestSignalsEndADaemonWithNoScaleSetServing(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGQUIT} {
		t.Run(sig.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newBrokenRig(t, testConfig(5), nil)
				b.d.deps.startFleet = func(config.Autoscaler, fleet.Options) (fleet.Fleet, error) {
					return nil, errors.New("no plugin")
				}
				b.start()
				time.Sleep(10 * time.Minute)
				b.sigs <- sig
				b.wantStopped(time.Second)
			})
		})
	}
}

func TestARetryLogsTheLinesOfAPluginStartAtDebug(t *testing.T) {
	var out strings.Builder
	log := retryLogger{hclog.New(&hclog.LoggerOptions{Output: &out})}.Named("fleeting-plugin").With("group", "g")
	log.Info("instance rate limiting")
	log.Info("plugin process exited")
	if out.Len() > 0 {
		t.Errorf("logged %q", out.String())
	}
	log.Error("plugin process exited")
	log.Info("instance update")
	if got := strings.Count(out.String(), "\n"); got != 2 {
		t.Errorf("%d lines, want the error and the other line:\n%s", got, out.String())
	}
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

// pluginGroup is a plugin that fails to create VMs with err until it is nil.
type pluginGroup struct {
	provider.InstanceGroup
	mu  sync.Mutex
	err error
}

func (g *pluginGroup) set(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.err = err
}

func (g *pluginGroup) Increase(ctx context.Context, n int) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.err != nil {
		return 0, g.err
	}
	return g.InstanceGroup.Increase(ctx, n)
}

// A scale set that loses its device stays started, and the status names it
// beside one that never started.
func TestTheStatusNamesAScaleSetThatCannotCreateVMs(t *testing.T) {
	const (
		all    = "READY=1\nSTATUS=serving 3 scale sets"
		down   = "READY=1\nSTATUS=serving 2 of 3 scale sets; see the log for why these cannot start: pci"
		faulty = "READY=1\nSTATUS=serving 2 of 3 scale sets; see the log for why these could not create their last VM: gpu"
		both   = "READY=1\nSTATUS=serving 1 of 3 scale sets; see the log for why these cannot start: pci, and why these could not create their last VM: gpu"
	)
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(5)
		gpu := cfg.ScaleSets[0]
		gpu.Name = "gpu"
		gpu.Autoscaler.UpdateInterval = config.Duration(time.Second)
		gpu.Autoscaler.ShutdownDeletionInterval = config.Duration(time.Second)
		gpu.Autoscaler.UpdateIntervalWhenExpecting = config.Duration(time.Second)
		gpu.Autoscaler.Policy = []config.Policy{{IdleCount: 1}}
		cfg.ScaleSets = append(cfg.ScaleSets, gpu)
		fixed := make(chan struct{})
		b := newBrokenRig(t, cfg, func(int) error {
			select {
			case <-fixed:
				return nil
			default:
				return errors.New("bound to the host's driver")
			}
		})
		group := &pluginGroup{InstanceGroup: &dummy.InstanceGroup{MaxSize: 5}}
		group.set(errors.New("admission refused for vm-1: no free device"))
		start := b.d.deps.startFleet
		b.d.deps.startFleet = func(a config.Autoscaler, o fleet.Options) (fleet.Fleet, error) {
			if o.Name == "gpu" {
				return fleet.New(group, a, o)
			}
			return start(a, o)
		}
		wantLast := func(when, want string) {
			t.Helper()
			time.Sleep(2 * time.Minute)
			synctest.Wait()
			if notes := b.notified(); len(notes) == 0 || notes[len(notes)-1] != want {
				t.Errorf("notified %q %s, want %q last", notes, when, want)
			}
		}
		b.start()
		wantLast("while the host is full", down)
		group.set(errors.New("Unmanaged PCI device 0000:03:00.0 must be manually detached"))
		wantLast("with a lost device", both)
		close(fixed)
		wantLast("with the other scale set started", faulty)
		if err, ok := b.result(0); ok {
			t.Fatalf("run returned (%v)", err)
		}
		group.set(nil)
		wantLast("with the device back", all)

		b.sigs <- syscall.SIGTERM
		b.wantStopped(30 * time.Second)
		time.Sleep(2 * time.Second) // for the library's loops, see loopsEnd
	})
}

func TestAFaultIsAnnouncedOnlyWhileTheDaemonServes(t *testing.T) {
	r := newRig(t, testConfig(5))
	wait := fleet.NewWait(r.d.log, "example")
	r.d.serving = map[string]*serving{"example": {wait: wait}}
	r.d.announceCreates()
	if got := r.notified(); len(got) != 0 {
		t.Errorf("notified %q before a scale set started, want nothing", got)
	}
	connected := make(chan struct{})
	close(connected)
	r.d.announceReady(context.Background(), []*unit{{name: "example", connected: connected}})
	r.d.announceStopping("draining")
	r.d.announceCreates()
	if got := r.notified(); !slices.Equal(got, []string{readyNote, drainingNote}) {
		t.Errorf("notified %q, want no status after STOPPING", got)
	}
}
