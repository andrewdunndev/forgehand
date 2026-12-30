package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/actions/scaleset"
	"github.com/hashicorp/go-hclog"
	"github.com/prometheus/client_golang/prometheus"
	"gitlab.com/gitlab-org/fleeting/fleeting/plugin/fleeting-plugin-dummy"
	"gitlab.com/gitlab-org/fleeting/fleeting/provider"
	"gitlab.com/gitlab-org/fleeting/taskscaler"

	"gitlab.com/dunn.dev/forgehand/internal/config"
	"gitlab.com/dunn.dev/forgehand/internal/fleet"
	"gitlab.com/dunn.dev/forgehand/internal/fleettest"
	"gitlab.com/dunn.dev/forgehand/internal/github"
	"gitlab.com/dunn.dev/forgehand/internal/githubtest"
	"gitlab.com/dunn.dev/forgehand/internal/scaler"
)

func testConfig(shutdown int) *config.Config {
	return &config.Config{
		ShutdownTimeout: config.Seconds(shutdown),
		ScaleSets: []config.ScaleSet{{
			Name:   "example",
			URL:    "https://github.com/example/Example",
			Labels: []string{"self-hosted", "example"},
			Runner: config.Runner{ListenTimeout: config.Duration(time.Minute), IdleTimeout: config.Duration(time.Minute)},
			Autoscaler: config.Autoscaler{
				MaxInstances:           2,
				InstanceAcquireTimeout: config.Duration(time.Minute),
			},
		}},
	}
}

// guest is a scaler.Runner the test drives by hand.
type guest struct {
	api  *githubtest.Fake
	quit chan struct{}
	mu   sync.Mutex
	run  map[string]*guestRun
}

// newGuest returns a guest whose runners end with the test: a handoff leaves
// them behind on purpose.
func newGuest(t *testing.T, api *githubtest.Fake) *guest {
	g := &guest{api: api, quit: make(chan struct{}), run: map[string]*guestRun{}}
	t.Cleanup(func() { close(g.quit) })
	return g
}

type guestRun struct {
	hooks scaler.Hooks
	exit  chan int
}

func (g *guest) Run(ctx context.Context, _ fleet.Instance, name string, h scaler.Hooks) (int, error) {
	if _, err := g.api.GenerateJitRunnerConfig(ctx, name, 1); err != nil {
		return 0, err
	}
	r := &guestRun{hooks: h, exit: make(chan int, 1)}
	g.mu.Lock()
	g.run[name] = r
	g.mu.Unlock()
	select {
	case code := <-r.exit:
		return code, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-g.quit:
		return 0, scaler.ErrLost
	}
}

func (g *guest) Diag(context.Context, fleet.Instance) string { return "" }

func (g *guest) Attach(ctx context.Context, _ fleet.Instance, _ string, _ scaler.Hooks) (int, error) {
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-g.quit:
		return 0, scaler.ErrLost
	}
}

func (g *guest) get(name string) *guestRun {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.run[name]
}

// stuckFleet is a fleet whose Shutdown ignores its context.
type stuckFleet struct {
	*fleettest.Fake
	release chan struct{}
}

func (f *stuckFleet) Shutdown(context.Context) { <-f.release }

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type rig struct {
	t     *testing.T
	d     *daemon
	api   *githubtest.Fake
	fl    *fleettest.Fake
	guest *guest
	sigs  chan os.Signal
	done  chan error
	ended chan struct{}
	out   *syncBuf

	mu      sync.Mutex
	started int
	opts    fleet.Options
	notes   []string
}

func (r *rig) notified() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.notes)
}

func newRig(t *testing.T, cfg *config.Config) *rig {
	t.Helper()
	api := githubtest.NewFake()
	r := &rig{
		t:     t,
		api:   api,
		fl:    fleettest.NewFake(fleet.Options{}),
		guest: newGuest(t, api),
		sigs:  make(chan os.Signal, 4),
		done:  make(chan error, 1),
		ended: make(chan struct{}),
		out:   &syncBuf{},
	}
	log := hclog.New(&hclog.LoggerOptions{Output: r.out, Level: hclog.Debug})
	r.d = newDaemon(cfg, deps{
		hostname:   "testhost",
		newAPI:     func(config.ScaleSet) (github.API, error) { return api, nil },
		lookPlugin: func(plugin string) (string, error) { return plugin, nil },
		startFleet: func(_ config.Autoscaler, o fleet.Options) (fleet.Fleet, error) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.started++
			r.opts = o
			return r.fl, nil
		},
		newRunner: func(config.ScaleSet, github.API, int, hclog.Logger) scaler.Runner { return r.guest },
		notify: func(state string) error {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.notes = append(r.notes, state)
			return nil
		},
	}, log)
	r.d.reconnectMin, r.d.reconnectMax = time.Millisecond, 4*time.Millisecond
	r.d.sweepInterval = time.Millisecond
	return r
}

func (r *rig) fleetOptions() (int, fleet.Options) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.started, r.opts
}

// start runs the daemon, and stops it when the test ends without doing so.
func (r *rig) start() {
	go func() {
		defer close(r.ended)
		r.done <- r.d.run(context.Background(), r.sigs)
	}()
	r.t.Cleanup(func() {
		select {
		case <-r.ended:
		case r.sigs <- syscall.SIGTERM:
			<-r.ended
		}
	})
}

// wait polls cond. In a synctest bubble its sleeps pass only once every other
// goroutine is blocked, so the deadline is not a race; a test that needs a real
// socket runs outside one.
func (r *rig) wait(what string, cond func() bool) {
	r.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			r.t.Fatalf("timed out waiting for %s\nlog:\n%s", what, r.out.String())
		}
		time.Sleep(time.Millisecond)
	}
}

// stillRunning outlasts every shutdown_timeout these tests set and ends before
// their one minute runner timeouts, so only a drain can explain the wait.
const stillRunning = 30 * time.Second

func (r *rig) result(within time.Duration) (error, bool) {
	select {
	case err := <-r.done:
		return err, true
	case <-time.After(within):
		return nil, false
	}
}

func (r *rig) sessions() int {
	return len(r.api.OwnerList())
}

// boot grants the oldest blocked Acquire an instance called name and returns
// the slot's key with its runner.
func (r *rig) boot(name string) (string, *guestRun) {
	r.t.Helper()
	r.wait("a blocked Acquire", func() bool { return len(r.fl.Waiting()) > 0 })
	key := r.fl.Waiting()[0]
	if !r.fl.Grant(key, &fleettest.FakeInstance{ID: name}) {
		r.t.Fatal("grant")
	}
	r.wait("runner "+name, func() bool { return r.guest.get(name) != nil })
	return key, r.guest.get(name)
}

func assigned(n int) *scaleset.RunnerScaleSetStatistic {
	return &scaleset.RunnerScaleSetStatistic{TotalAssignedJobs: n}
}

func TestExistingSetIsNotRecreatedAndStopDeletesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(5))
		r.api.Sets["example"] = &scaleset.RunnerScaleSet{ID: 9, Name: "example", Labels: []scaleset.Label{{Name: "example"}, {Name: "self-hosted"}}, RunnerSetting: scaleset.RunnerSetting{DisableUpdate: true}}
		r.start()
		r.wait("the session", func() bool { return r.sessions() > 0 })

		r.sigs <- syscall.SIGTERM
		if err, ok := r.result(3 * time.Second); !ok || err != nil {
			t.Fatalf("run = %v (returned %v)", err, ok)
		}
		if n := len(r.api.CreatedSets()); n != 0 {
			t.Errorf("created %d scale sets over an existing one", n)
		}
		if owners := r.api.OwnerList(); owners[0] != "testhost-example" {
			t.Errorf("owners = %v, want hostname-name", owners)
		}
		if !r.api.Session.IsClosed() || !r.fl.IsShutdown() {
			t.Errorf("session closed = %v, fleet shut down = %v", r.api.Session.IsClosed(), r.fl.IsShutdown())
		}
	})
}

func TestMissingSetIsCreatedWithLabelsAndUpdatesOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(5))
		r.start()
		r.wait("the session", func() bool { return r.sessions() > 0 })
		r.sigs <- syscall.SIGTERM
		_, _ = r.result(3 * time.Second)

		created := r.api.CreatedSets()
		if len(created) != 1 {
			t.Fatalf("created %d scale sets", len(created))
		}
		if c := created[0]; len(c.Labels) != 2 || !c.RunnerSetting.DisableUpdate || c.RunnerGroupID != 1 {
			t.Errorf("created %+v", c)
		}
	})
}

func TestLabelDriftRefusesToStartNamingTheRename(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(5))
		r.api.Sets["example"] = &scaleset.RunnerScaleSet{ID: 9, Name: "example", Labels: []scaleset.Label{{Name: "example"}}}
		r.start()
		err, ok := r.result(3 * time.Second)
		if !ok || !errors.Is(err, github.ErrLabelDrift) || !strings.Contains(err.Error(), "rename the scale set") {
			t.Fatalf("run = %v (returned %v)", err, ok)
		}
		started, _ := r.fleetOptions()
		if started != 0 || len(r.api.CreatedSets()) != 0 || r.sessions() != 0 {
			t.Errorf("fleet started %d, created %d, sessions %d: drift must stop before anything starts", started, len(r.api.CreatedSets()), r.sessions())
		}
	})
}

func TestSetThatAllowsUpdatesRefusesToStartNamingTheRename(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(5))
		r.api.Sets["example"] = &scaleset.RunnerScaleSet{ID: 9, Name: "example", Labels: []scaleset.Label{{Name: "self-hosted"}, {Name: "example"}}}
		r.start()
		err, ok := r.result(3 * time.Second)
		if !ok || !errors.Is(err, github.ErrUpdateEnabled) || !strings.Contains(err.Error(), "rename the scale set") {
			t.Fatalf("run = %v (returned %v)", err, ok)
		}
		if started, _ := r.fleetOptions(); started != 0 || r.sessions() != 0 {
			t.Errorf("fleet started %d, sessions %d: the refusal must stop before anything starts", started, r.sessions())
		}
	})
}

func TestSIGQUITRemovesIdleRunnerAtOnceAndWaitsForBusy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(5))
		r.api.Session.Info.Statistics = assigned(2)
		r.start()

		idle, a := r.boot("vm-a")
		_, b := r.boot("vm-b")
		a.hooks.Listening()
		b.hooks.Listening()
		b.hooks.RunningJob()

		r.sigs <- syscall.SIGQUIT
		r.wait("the idle runner released", func() bool { return len(r.fl.Released()) == 1 })
		if released := r.fl.Released(); released[0] != idle {
			t.Errorf("released %v, want only the idle %s", released, idle)
		}
		if err, ok := r.result(stillRunning); ok {
			t.Fatalf("run returned (%v) while a job was running", err)
		}

		r.api.Session.Push(&scaleset.RunnerScaleSetMessage{
			MessageID:            1,
			JobCompletedMessages: []*scaleset.JobCompleted{{RunnerName: "vm-b", Result: "succeeded"}},
		})
		b.exit <- 0
		if err, ok := r.result(3 * time.Second); !ok || err != nil {
			t.Fatalf("run = %v (returned %v)", err, ok)
		}
		if !r.fl.IsShutdown() {
			t.Error("fleet not shut down after the drain")
		}
	})
}

// gatedAPI holds back the scale set lookup until the gate is closed.
type gatedAPI struct {
	*githubtest.Fake
	gate chan struct{}
}

func (a gatedAPI) GetRunnerScaleSet(ctx context.Context, groupID int, name string) (*scaleset.RunnerScaleSet, error) {
	<-a.gate
	return a.Fake.GetRunnerScaleSet(ctx, groupID, name)
}

func TestFailedStartOfALaterScaleSetWaitsForRunningJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(5)
		second := cfg.ScaleSets[0]
		second.Name = "second"
		cfg.ScaleSets = append(cfg.ScaleSets, second)
		r := newRig(t, cfg)
		r.api.Sets["second"] = &scaleset.RunnerScaleSet{ID: 9, Name: "second", Labels: []scaleset.Label{{Name: "other"}}}
		gate := make(chan struct{})
		r.d.deps.newAPI = func(c config.ScaleSet) (github.API, error) {
			if c.Name == "second" {
				return gatedAPI{r.api, gate}, nil
			}
			return r.api, nil
		}
		r.api.Session.Info.Statistics = assigned(1)
		r.start()
		_, a := r.boot("vm-a")
		a.hooks.Listening()
		a.hooks.RunningJob()

		close(gate)
		if err, ok := r.result(stillRunning); ok {
			t.Fatalf("run returned (%v) while a job was running", err)
		}
		if released := r.fl.Released(); len(released) != 0 {
			t.Fatalf("released %v while its job was running", released)
		}

		r.api.Session.Push(&scaleset.RunnerScaleSetMessage{
			MessageID:            1,
			JobCompletedMessages: []*scaleset.JobCompleted{{RunnerName: "vm-a", Result: "succeeded"}},
		})
		a.exit <- 0
		if err, ok := r.result(3 * time.Second); !ok || !errors.Is(err, github.ErrLabelDrift) {
			t.Fatalf("run = %v (returned %v)", err, ok)
		}
		if !r.fl.IsShutdown() {
			t.Error("fleet not shut down after the drain")
		}
	})
}

// sdkLookup answers the scale set lookup through the SDK's own client.
type sdkLookup struct {
	*githubtest.Fake
	client *scaleset.Client
}

func (a sdkLookup) GetRunnerScaleSet(ctx context.Context, groupID int, name string) (*scaleset.RunnerScaleSet, error) {
	return a.client.GetRunnerScaleSet(ctx, groupID, name)
}

// answering returns a rig whose GitHub answers the nth request with status(n),
// and the count of requests.
func answering(t *testing.T, status func(n int32) int) (*rig, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// A wait the server asks for does not stretch the startup retry.
		w.Header().Set("Retry-After", "3600")
		w.WriteHeader(status(requests.Add(1)))
	}))
	t.Cleanup(srv.Close)
	client, err := scaleset.NewClientWithPersonalAccessToken(scaleset.NewClientWithPersonalAccessTokenConfig{
		GitHubConfigURL:     srv.URL + "/example/Example",
		PersonalAccessToken: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	r := newRig(t, testConfig(1))
	r.d.deps.newAPI = func(config.ScaleSet) (github.API, error) { return sdkLookup{r.api, client}, nil }
	return r, &requests
}

func TestStartRetriesOnlyWhatCanClear(t *testing.T) {
	for _, c := range []struct {
		name   string
		status func(n int32) int
		want   int32
	}{
		{"outage", func(n int32) int {
			if n <= startRetries {
				return http.StatusServiceUnavailable
			}
			return http.StatusUnauthorized
		}, startRetries + 1},
		{"bad credentials", func(int32) int { return http.StatusUnauthorized }, 1},
		{"missing permission", func(int32) int { return http.StatusForbidden }, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, requests := answering(t, c.status)
			r.start()
			if err, ok := r.result(30 * time.Second); !ok || err == nil {
				t.Fatalf("run = %v (returned %v)", err, ok)
			}
			if got := requests.Load(); got != c.want {
				t.Errorf("%d requests, want %d", got, c.want)
			}
		})
	}
}

func TestSIGTERMEndsAStartupRetry(t *testing.T) {
	r, requests := answering(t, func(int32) int { return http.StatusServiceUnavailable })
	r.d.reconnectMin, r.d.reconnectMax = time.Hour, time.Hour
	r.start()
	r.wait("the first request", func() bool { return requests.Load() > 0 })

	r.sigs <- syscall.SIGTERM
	if err, ok := r.result(3 * time.Second); !ok || err != nil {
		t.Fatalf("run = %v (returned %v)", err, ok)
	}
}

func TestSIGQUITWhileALaterScaleSetStartsWaitsForRunningJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(5)
		second := cfg.ScaleSets[0]
		second.Name = "second"
		cfg.ScaleSets = append(cfg.ScaleSets, second)
		r := newRig(t, cfg)
		r.d.deps.newAPI = func(c config.ScaleSet) (github.API, error) {
			if c.Name == "second" {
				return hangingAPI{r.api}, nil
			}
			return r.api, nil
		}
		r.api.Session.Info.Statistics = assigned(1)
		r.start()
		_, a := r.boot("vm-a")
		a.hooks.Listening()
		a.hooks.RunningJob()

		r.sigs <- syscall.SIGQUIT
		// Both waits together end before shutdown_timeout, whose fallback would
		// hide a lookup that the signal did not cancel.
		if err, ok := r.result(time.Second); ok {
			t.Fatalf("run returned (%v) while a job was running", err)
		}

		r.api.Session.Push(&scaleset.RunnerScaleSetMessage{
			MessageID:            1,
			JobCompletedMessages: []*scaleset.JobCompleted{{RunnerName: "vm-a", Result: "succeeded"}},
		})
		a.exit <- 0
		if err, ok := r.result(3 * time.Second); !ok || err != nil {
			t.Fatalf("run = %v (returned %v)", err, ok)
		}
	})
}

func TestSIGQUITAsAScaleSetStartsWaitsForAdoptedJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(1))
		r.api.Runners["vm-1"] = &scaleset.RunnerReference{ID: 1, Name: "vm-1"}
		r.api.SetRemoveErr(scaleset.JobStillRunningError)
		r.fl.Restore("old-1", &fleettest.FakeInstance{ID: "vm-1"})
		var late atomic.Bool
		began := time.Now()
		r.d.now = func() time.Time {
			if late.Load() {
				return began.Add(time.Hour)
			}
			return began
		}
		entered, gate := make(chan struct{}), make(chan struct{})
		r.d.deps.startFleet = func(config.Autoscaler, fleet.Options) (fleet.Fleet, error) {
			close(entered)
			<-gate
			return r.fl, nil
		}
		r.start()
		<-entered
		r.sigs <- syscall.SIGQUIT
		r.wait("the signal to be taken", func() bool { return len(r.sigs) == 0 })
		close(gate)

		if err, ok := r.result(stillRunning); ok {
			t.Fatalf("run returned (%v) while an adopted job was running", err)
		}
		if released := r.fl.Released(); len(released) != 0 || r.fl.IsShutdown() {
			t.Fatalf("adopted busy VM deleted: released %v, shutdown %v", released, r.fl.IsShutdown())
		}
		// Only a served unit hears the job end and settles it, which ends the
		// drain without a further signal.
		r.api.Session.Push(&scaleset.RunnerScaleSetMessage{
			MessageID:            1,
			JobCompletedMessages: []*scaleset.JobCompleted{{RunnerName: "vm-1", Result: "succeeded"}},
		})
		r.wait("the job to end", func() bool { return strings.Contains(r.out.String(), "job completed") })
		late.Store(true)
		if err, ok := r.result(3 * time.Second); !ok || err != nil {
			t.Fatalf("run = %v (returned %v)\nlog:\n%s", err, ok, r.out.String())
		}
	})
}

func TestSIGTERMStopsInsideShutdownTimeoutAndKillsJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(1))
		stuck := &stuckFleet{Fake: r.fl, release: make(chan struct{})}
		t.Cleanup(func() { close(stuck.release) })
		r.d.deps.startFleet = func(config.Autoscaler, fleet.Options) (fleet.Fleet, error) { return stuck, nil }
		r.api.Session.Info.Statistics = assigned(1)
		r.start()
		_, a := r.boot("vm-a")
		a.hooks.Listening()

		began := time.Now()
		r.sigs <- syscall.SIGTERM
		err, ok := r.result(5 * time.Second)
		if !ok || err == nil || !strings.Contains(err.Error(), "shutdown_timeout") {
			t.Fatalf("run = %v (returned %v)", err, ok)
		}
		if took := time.Since(began); took != time.Second {
			t.Errorf("stop took %s, want the shutdown_timeout of 1s", took)
		}
		if released := r.fl.Released(); len(released) != 1 {
			t.Errorf("released %v, want the running slot", released)
		}
	})
}

// hangingAPI blocks scale set lookup until its context is cancelled.
type hangingAPI struct{ *githubtest.Fake }

func (hangingAPI) GetRunnerScaleSet(ctx context.Context, _ int, _ string) (*scaleset.RunnerScaleSet, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestSIGTERMDuringStartupStopsInsideShutdownTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
			r := newRig(t, testConfig(1))
			r.d.deps.newAPI = func(config.ScaleSet) (github.API, error) { return hangingAPI{r.api}, nil }
			r.start()
			synctest.Wait()

			began := time.Now()
			r.sigs <- sig
			err, ok := r.result(5 * time.Second)
			if !ok || err != nil {
				t.Fatalf("%v: run = %v (returned %v)\nlog:\n%s", sig, err, ok, r.out.String())
			}
			if took := time.Since(began); took != 0 {
				t.Errorf("%v: startup stop took %s, want the lookup cancelled at once", sig, took)
			}
			if n, _ := r.fleetOptions(); n != 0 {
				t.Errorf("%v: fleet started %d times after the signal", sig, n)
			}
		}
	})
}

func TestFleetStartedAfterShutdownTimeoutIsShutDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(1))
		gate := make(chan struct{})
		r.d.deps.startFleet = func(config.Autoscaler, fleet.Options) (fleet.Fleet, error) {
			<-gate
			return r.fl, nil
		}
		r.start()
		synctest.Wait()

		r.sigs <- syscall.SIGTERM
		if err, ok := r.result(5 * time.Second); !ok || err != nil {
			t.Fatalf("run = %v (returned %v)\nlog:\n%s", err, ok, r.out.String())
		}
		if r.fl.IsShutdown() {
			t.Fatal("fleet shut down before it started")
		}
		close(gate)
		r.wait("the late fleet to be shut down", r.fl.IsShutdown)
	})
}

func TestFleetStartedLateAfterSIGQUIT(t *testing.T) {
	for _, static := range []bool{true, false} {
		t.Run(fmt.Sprintf("static=%t", static), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Setenv("STATE_DIRECTORY", t.TempDir())
				cfg := testConfig(1)
				cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = static
				r := newRig(t, cfg)
				entered, gate := make(chan struct{}), make(chan struct{})
				r.d.deps.startFleet = func(config.Autoscaler, fleet.Options) (fleet.Fleet, error) {
					close(entered)
					<-gate
					return r.fl, nil
				}
				r.start()
				<-entered

				r.sigs <- syscall.SIGQUIT
				if err, ok := r.result(5 * time.Second); !ok || err != nil {
					t.Fatalf("run = %v (returned %v)\nlog:\n%s", err, ok, r.out.String())
				}
				close(gate)
				if !static {
					// Nothing restored, so nothing can hold a job.
					r.wait("the late fleet to be shut down", r.fl.IsShutdown)
					return
				}
				synctest.Wait()
				if r.fl.IsShutdown() {
					t.Error("late fleet shut down, which deletes the VMs it restored")
				}
			})
		})
	}
}

func TestListenerReconnectsWithTheSameOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(5))
		r.api.Session.Errs = []error{errors.New("session evicted")}
		r.start()
		r.wait("a second session", func() bool { return r.sessions() >= 2 })
		if owners := r.api.OwnerList(); owners[0] != owners[1] {
			t.Errorf("owners = %v", owners)
		}
		r.sigs <- syscall.SIGTERM
		_, _ = r.result(3 * time.Second)
	})
}

func TestLeftoverRunnerIsRemovedOnceItStopsReportingAJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(5))
		r.start()
		r.wait("the fleet", func() bool { n, _ := r.fleetOptions(); return n == 1 })
		_, opts := r.fleetOptions()

		jit, _ := r.api.GenerateJitRunnerConfig(context.Background(), "old-vm", 1)
		r.api.SetRemoveErr(scaleset.JobStillRunningError)
		go opts.OnLeftover("old-vm")
		time.Sleep(20 * time.Millisecond)
		if n := len(r.api.RemovedRunners()); n != 0 {
			t.Fatal("removed a runner that still reports a job")
		}
		r.api.SetRemoveErr(nil)
		r.wait("the runner removed", func() bool {
			ref, _ := r.api.GetRunnerByName(context.Background(), "old-vm")
			return ref == nil
		})
		if got := r.api.RemovedRunners(); len(got) != 1 || got[0] != int64(jit.Runner.ID) {
			t.Errorf("removed %v", got)
		}
		r.sigs <- syscall.SIGTERM
		_, _ = r.result(3 * time.Second)
	})
}

func TestPreexistingAndUnexpectedInstancesAreDeletedWithTheirRunners(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Taskscaler's loops look for a shutdown only between sleeps of up to a
		// second, and must have ended when the bubble does. Cleanups run last
		// first, so this one follows the daemon's.
		t.Cleanup(func() { time.Sleep(2 * time.Second) })
		r := newRig(t, testConfig(5))
		group := &dummy.InstanceGroup{MaxSize: 4}
		old := group.AddInstance(provider.StateRunning)
		_, _ = r.api.GenerateJitRunnerConfig(context.Background(), old, 1)
		r.d.deps.startFleet = func(_ config.Autoscaler, o fleet.Options) (fleet.Fleet, error) {
			return fleet.New(group, config.Autoscaler{
				MaxInstances:                2,
				UpdateInterval:              config.Duration(30 * time.Millisecond),
				UpdateIntervalWhenExpecting: config.Duration(10 * time.Millisecond),
				DeletionRetryInterval:       config.Duration(30 * time.Millisecond),
				ShutdownDeletionInterval:    config.Duration(10 * time.Millisecond),
			}, o, taskscaler.WithAcquireDelay(5*time.Millisecond))
		}
		r.start()
		gone := func(id string) func() bool {
			return func() bool {
				s := stateOf(group, id)
				ref, _ := r.api.GetRunnerByName(context.Background(), id)
				return (s == provider.StateDeleting || s == provider.StateDeleted) && ref == nil
			}
		}
		r.wait("the pre-existing instance and its runner gone", gone(old))

		stray := group.AddInstance(provider.StateRunning)
		_, _ = r.api.GenerateJitRunnerConfig(context.Background(), stray, 1)
		r.wait("the unexpected instance and its runner gone", gone(stray))

		r.sigs <- syscall.SIGTERM
		_, _ = r.result(3 * time.Second)
	})
}

func stateOf(g *dummy.InstanceGroup, id string) provider.State {
	for _, i := range g.List() {
		if i.ID == id {
			return i.State
		}
	}
	return provider.StateDeleted
}

func TestMetricsEndpointServesTheFleetCollectors(t *testing.T) {
	cfg := testConfig(5)
	cfg.ListenAddress = "127.0.0.1:0"
	d := newDaemon(cfg, deps{}, hclog.NewNullLogger())
	reg, stop, err := d.serveMetrics()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	group := &dummy.InstanceGroup{MaxSize: 2}
	fl, err := fleet.New(group, config.Autoscaler{
		MaxInstances:                2,
		UpdateInterval:              config.Duration(30 * time.Millisecond),
		UpdateIntervalWhenExpecting: config.Duration(10 * time.Millisecond),
		DeletionRetryInterval:       config.Duration(30 * time.Millisecond),
		ShutdownDeletionInterval:    config.Duration(10 * time.Millisecond),
	}, fleet.Options{Name: "example", Metrics: reg}, taskscaler.WithAcquireDelay(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	defer func() {
		fl.Release("a")
		fl.Shutdown(ctx)
	}()
	if _, err := fl.Acquire(ctx, "a"); err != nil {
		t.Fatal(err)
	}

	resp, err := http.Get("http://" + d.metricsAddr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	for _, want := range []string{"taskscaler_", `scaleset="example"`} {
		if !strings.Contains(string(body), want) {
			t.Errorf("metrics lack %q:\n%.400s", want, body)
		}
	}
}

func TestMetricsAddressInUseIsAnError(t *testing.T) {
	cfg := testConfig(5)
	cfg.ListenAddress = "127.0.0.1:0"
	first := newDaemon(cfg, deps{}, hclog.NewNullLogger())
	_, stop, err := first.serveMetrics()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	cfg.ListenAddress = first.metricsAddr
	if _, _, err := newDaemon(cfg, deps{}, hclog.NewNullLogger()).serveMetrics(); err == nil || !strings.Contains(err.Error(), "listen_address") {
		t.Errorf("err = %v", err)
	}
}

func TestFiveRunnersExitingBeforeTheMarkerEndRunNamingTheCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(1))
		var mu sync.Mutex
		var clock time.Time
		r.d.now = func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			clock = clock.Add(time.Hour)
			return clock
		}
		r.api.Session.Info.Statistics = assigned(1)
		r.start()

		for i := 0; i < 5; i++ {
			_, g := r.boot(fmt.Sprintf("vm-%d", i))
			g.exit <- 1
		}
		err, ok := r.result(5 * time.Second)
		if !ok || err == nil {
			t.Fatalf("run = %v (returned %v), want the breaker error", err, ok)
		}
		if !strings.Contains(err.Error(), "5 consecutive slots failed") || !strings.Contains(err.Error(), `scaleset "example"`) {
			t.Fatalf("error does not name the cause: %v", err)
		}
		if got := r.notified(); !slices.Contains(got, "STOPPING=1\nSTATUS=draining after the failure breaker tripped") {
			t.Errorf("notified %q, want STOPPING when the breaker trips", got)
		}
	})
}

func TestOccupiedRunnerNameKeepsDaemonUpUntilItClears(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(1))
		var mu sync.Mutex
		var clock time.Time
		r.d.now = func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			clock = clock.Add(31 * time.Second)
			return clock
		}
		r.api.Runners["vm-1"] = &scaleset.RunnerReference{ID: 1, Name: "vm-1"}
		r.api.RejectDuplicates = true
		r.api.SetRemoveErr(scaleset.JobStillRunningError)
		r.api.Session.Info.Statistics = assigned(1)
		r.start()

		for i := 1; i <= 6; i++ {
			r.wait("a blocked Acquire", func() bool { return len(r.fl.Waiting()) > 0 })
			r.fl.Grant(r.fl.Waiting()[0], &fleettest.FakeInstance{ID: "vm-1"})
			r.wait("the instance to be released", func() bool { return len(r.fl.Released()) == i })
		}
		if err, ok := r.result(stillRunning); ok {
			t.Fatalf("daemon exited with %v while the runner name was occupied", err)
		}

		r.api.SetRemoveErr(nil)
		for i := 0; r.guest.get("vm-1") == nil; i++ {
			if i > 5 {
				t.Fatalf("no runner started once the registration was removable\nlog:\n%s", r.out.String())
			}
			r.wait("a blocked Acquire", func() bool { return len(r.fl.Waiting()) > 0 })
			r.fl.Grant(r.fl.Waiting()[0], &fleettest.FakeInstance{ID: "vm-1"})
			synctest.Wait()
		}
	})
}

func TestStaticCredentialsNeedStateDirectoryToRunNotToCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Setenv("STATE_DIRECTORY", "")
		static := func(s *config.ScaleSet) { s.Autoscaler.ConnectorConfig.UseStaticCredentials = true }

		var out bytes.Buffer
		if err := checkDaemon(t, githubtest.NewFake(), nil, static).check(context.Background(), &out); err != nil {
			t.Fatalf("check without STATE_DIRECTORY: %v", err)
		}

		cfg := testConfig(5)
		static(&cfg.ScaleSets[0])
		r := newRig(t, cfg)
		r.start()
		if err, ok := r.result(3 * time.Second); !ok || err == nil || !strings.Contains(err.Error(), "STATE_DIRECTORY") {
			t.Fatalf("run = %v (returned %v), want it to name STATE_DIRECTORY", err, ok)
		}
		if started, _ := r.fleetOptions(); started != 0 {
			t.Errorf("fleet started %d times, want 0", started)
		}

		t.Setenv("STATE_DIRECTORY", t.TempDir())
		r = newRig(t, cfg)
		r.start()
		r.wait("fleet start", func() bool { n, _ := r.fleetOptions(); return n == 1 })
		r.sigs <- syscall.SIGTERM
		if err := <-r.done; err != nil {
			t.Errorf("run after SIGTERM: %v", err)
		}
	})
}

func TestStorageIsPerScaleSetAndOnlyForStaticCredentials(t *testing.T) {
	for _, tt := range []struct {
		name   string
		static bool
		want   string
	}{
		{"static credentials", true, "state/example"},
		{"generated credentials", false, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Setenv("STATE_DIRECTORY", "state")
				cfg := testConfig(5)
				cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = tt.static
				r := newRig(t, cfg)
				r.start()
				r.wait("fleet start", func() bool { n, _ := r.fleetOptions(); return n == 1 })
				_, opts := r.fleetOptions()
				if opts.StateDir != tt.want {
					t.Errorf("StateDir = %q, want %q", opts.StateDir, tt.want)
				}
				r.sigs <- syscall.SIGTERM
				if err := <-r.done; err != nil {
					t.Errorf("run after SIGTERM: %v", err)
				}
			})
		})
	}
}

func TestSIGUSR1HandsOffLeavingBusyVMsAndNeverShutsTheFleetDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Setenv("STATE_DIRECTORY", t.TempDir())
		cfg := testConfig(5)
		cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = true
		r := newRig(t, cfg)
		r.api.Session.Info.Statistics = assigned(2)
		r.api.Session.CloseDelay = 100 * time.Millisecond
		r.start()

		idle, a := r.boot("vm-a")
		_, b := r.boot("vm-b")
		a.hooks.Listening()
		b.hooks.Listening()
		b.hooks.RunningJob()

		r.sigs <- syscall.SIGUSR1
		if err, ok := r.result(3 * time.Second); !ok || err != nil {
			t.Fatalf("run = %v (returned %v), want a clean exit with a job running", err, ok)
		}
		if released := r.fl.Released(); len(released) != 1 || released[0] != idle {
			t.Errorf("released %v, want only the idle %s", released, idle)
		}
		if r.fl.IsShutdown() {
			t.Error("fleet shut down by a handoff")
		}
		if !r.api.Session.IsClosed() {
			t.Error("handoff exited before the message session was closed")
		}
	})
}

func TestSIGUSR1IsIgnoredWithGeneratedCredentials(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(5))
		r.api.Session.Info.Statistics = assigned(1)
		r.start()
		_, a := r.boot("vm-a")
		a.hooks.Listening()

		r.sigs <- syscall.SIGUSR1
		r.wait("the ignored signal logged as an error", func() bool {
			return strings.Contains(r.out.String(), "[ERROR] ignoring SIGUSR1")
		})
		if err, ok := r.result(stillRunning); ok {
			t.Fatalf("run returned (%v) after an ignored SIGUSR1", err)
		}
		if got := r.fl.Released(); len(got) != 0 {
			t.Errorf("released %v after an ignored SIGUSR1", got)
		}

		r.sigs <- syscall.SIGTERM
		if _, ok := r.result(3 * time.Second); !ok {
			t.Fatal("run did not stop on SIGTERM")
		}
		if !r.fl.IsShutdown() {
			t.Error("fleet not shut down by SIGTERM")
		}
	})
}

func TestSIGUSR1NeedsStaticCredentialsOnEveryScaleSet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, static := range [][2]bool{{true, false}, {false, true}} {
			t.Setenv("STATE_DIRECTORY", t.TempDir())
			cfg := testConfig(5)
			second := cfg.ScaleSets[0]
			second.Name = "second"
			cfg.ScaleSets = append(cfg.ScaleSets, second)
			for i := range cfg.ScaleSets {
				cfg.ScaleSets[i].Autoscaler.ConnectorConfig.UseStaticCredentials = static[i]
			}
			r := newRig(t, cfg)
			r.start()
			r.wait("both scale sets serving", func() bool { n, _ := r.fleetOptions(); return n == 2 })

			r.sigs <- syscall.SIGUSR1
			r.wait("the ignored signal logged as an error", func() bool {
				return strings.Contains(r.out.String(), "[ERROR] ignoring SIGUSR1")
			})
			if err, ok := r.result(stillRunning); ok {
				t.Fatalf("%v: run returned (%v) after an ignored SIGUSR1", static, err)
			}
			r.sigs <- syscall.SIGTERM
			if _, ok := r.result(3 * time.Second); !ok {
				t.Fatalf("%v: run did not stop on SIGTERM", static)
			}
		}
	})
}

func TestSIGUSR1DuringStartupIsIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, static := range []bool{false, true} {
			t.Setenv("STATE_DIRECTORY", t.TempDir())
			cfg := testConfig(5)
			cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = static
			r := newRig(t, cfg)
			r.d.deps.newAPI = func(config.ScaleSet) (github.API, error) { return hangingAPI{r.api}, nil }
			r.start()
			synctest.Wait()

			r.sigs <- syscall.SIGUSR1
			r.wait("the ignored signal logged as an error", func() bool {
				return strings.Contains(r.out.String(), "[ERROR] ignoring SIGUSR1")
			})
			if err, ok := r.result(stillRunning); ok {
				t.Fatalf("static=%v: run returned (%v) after SIGUSR1 during startup", static, err)
			}
			r.sigs <- syscall.SIGTERM
			if _, ok := r.result(5 * time.Second); !ok {
				t.Fatalf("static=%v: run did not stop on SIGTERM", static)
			}
		}
	})
}

func TestForcefulSignalsEndAHandoffWaitAndReleaseEverything(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
		t.Run(sig.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Setenv("STATE_DIRECTORY", t.TempDir())
				cfg := testConfig(5)
				cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = true
				r := newRig(t, cfg)
				r.api.Session.Info.Statistics = assigned(1)
				r.start()
				r.boot("vm-a")

				r.sigs <- syscall.SIGUSR1
				if err, ok := r.result(stillRunning); ok {
					t.Fatalf("run returned (%v) while a slot was still starting", err)
				}
				r.sigs <- sig
				if _, ok := r.result(5 * time.Second); !ok {
					t.Fatal("run did not return after a forceful signal")
				}
				if !r.fl.IsShutdown() {
					t.Error("fleet not shut down")
				}
				if released := r.fl.Released(); len(released) != 1 {
					t.Errorf("released %v, want the slot", released)
				}
			})
		})
	}
}

func TestOnlyTERMAndINTAreForcefulDuringADrainOrHandoff(t *testing.T) {
	for _, c := range []struct {
		first  syscall.Signal
		others []syscall.Signal
	}{
		{syscall.SIGQUIT, []syscall.Signal{syscall.SIGUSR1, syscall.SIGQUIT}},
		{syscall.SIGUSR1, []syscall.Signal{syscall.SIGQUIT, syscall.SIGUSR1}},
	} {
		t.Run(c.first.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Setenv("STATE_DIRECTORY", t.TempDir())
				cfg := testConfig(5)
				cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = true
				r := newRig(t, cfg)
				r.api.Session.Info.Statistics = assigned(1)
				r.start()
				r.boot("vm-a")

				r.sigs <- c.first
				for _, sig := range c.others {
					r.sigs <- sig
					want := "in progress; ignoring " + sigName(sig)
					r.wait("the ignored signal logged", func() bool {
						return strings.Count(r.out.String(), want) > 0
					})
				}
				if err, ok := r.result(stillRunning); ok {
					t.Fatalf("run returned (%v) after ignored signals", err)
				}
				if r.fl.IsShutdown() {
					t.Fatal("fleet shut down by an ignored signal")
				}
				r.sigs <- syscall.SIGTERM
				if _, ok := r.result(5 * time.Second); !ok {
					t.Fatal("run did not stop on SIGTERM")
				}
				if !r.fl.IsShutdown() {
					t.Error("fleet not shut down by SIGTERM")
				}
			})
		})
	}
}

// manualClock makes the daemon's time move only when later is called, an hour
// at a time, which clears any spawn backoff.
func (r *rig) manualClock() (later func()) {
	var mu sync.Mutex
	var clock time.Time
	r.d.now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return clock
	}
	return func() {
		mu.Lock()
		defer mu.Unlock()
		clock = clock.Add(time.Hour)
	}
}

// failSlots ends n runners before they listen, one after the other.
func (r *rig) failSlots(n int, later func()) {
	r.t.Helper()
	for i := range n {
		_, g := r.boot(fmt.Sprintf("bad-%d", i))
		g.exit <- 1
		r.wait("the failure", func() bool { return strings.Count(r.out.String(), "slot failed") > i })
		later()
	}
}

func (r *rig) complete(name string, g *guestRun) {
	r.api.Session.Push(&scaleset.RunnerScaleSetMessage{
		MessageID:            1,
		JobCompletedMessages: []*scaleset.JobCompleted{{RunnerName: name, Result: "succeeded"}},
	})
	g.exit <- 0
}

func TestATrippedBreakerDrainsAndLeavesBusyJobsRunning(t *testing.T) {
	for _, forced := range []bool{false, true} {
		t.Run(fmt.Sprintf("forced=%v", forced), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRig(t, testConfig(5))
				later := r.manualClock()
				r.api.Session.Info.Statistics = assigned(2)
				r.start()
				busy, job := r.boot("vm-job")
				job.hooks.Listening()
				job.hooks.RunningJob()

				r.failSlots(5, later)
				r.wait("STOPPING", func() bool {
					return slices.ContainsFunc(r.notified(), func(s string) bool { return strings.HasPrefix(s, "STOPPING=1") })
				})
				if err, ok := r.result(stillRunning); ok {
					t.Fatalf("run returned (%v) while a job was running; released %v", err, r.fl.Released())
				}
				if slices.Contains(r.fl.Released(), busy) || r.fl.IsShutdown() {
					t.Fatalf("busy VM deleted by the breaker: released %v, shutdown %v", r.fl.Released(), r.fl.IsShutdown())
				}

				if forced {
					r.sigs <- syscall.SIGTERM
				} else {
					r.complete("vm-job", job)
				}
				err, ok := r.result(5 * time.Second)
				if !ok || err == nil || !strings.Contains(err.Error(), "5 consecutive slots failed") {
					t.Fatalf("run = %v (returned %v), want the breaker error", err, ok)
				}
				if !r.fl.IsShutdown() || !slices.Contains(r.fl.Released(), busy) {
					t.Errorf("released %v, shutdown %v after the drain", r.fl.Released(), r.fl.IsShutdown())
				}
			})
		})
	}
}

func TestATrippedBreakerWaitsForTheBusyJobsOfOtherScaleSets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(5)
		other := cfg.ScaleSets[0]
		other.Name, other.Labels = "other", []string{"self-hosted", "other"}
		cfg.ScaleSets = append(cfg.ScaleSets, other)
		r := newRig(t, cfg)
		later := r.manualClock()

		api, fl := githubtest.NewFake(), fleettest.NewFake(fleet.Options{})
		g := newGuest(t, api)
		r.d.deps.newAPI = func(c config.ScaleSet) (github.API, error) {
			if c.Name == "other" {
				return api, nil
			}
			return r.api, nil
		}
		// Scale sets start one after the other, in config order.
		fleets := []fleet.Fleet{r.fl, fl}
		r.d.deps.startFleet = func(config.Autoscaler, fleet.Options) (fleet.Fleet, error) {
			f := fleets[0]
			fleets = fleets[1:]
			return f, nil
		}
		r.d.deps.newRunner = func(c config.ScaleSet, _ github.API, _ int, _ hclog.Logger) scaler.Runner {
			if c.Name == "other" {
				return g
			}
			return r.guest
		}
		api.Session.Info.Statistics = assigned(1)
		r.api.Session.Info.Statistics = assigned(1)
		r.start()

		r.wait("the other set's Acquire", func() bool { return len(fl.Waiting()) == 1 })
		busy := fl.Waiting()[0]
		fl.Grant(busy, &fleettest.FakeInstance{ID: "vm-job"})
		r.wait("the job's runner", func() bool { return g.get("vm-job") != nil })
		job := g.get("vm-job")
		job.hooks.Listening()
		job.hooks.RunningJob()

		r.failSlots(5, later)
		r.wait("STOPPING", func() bool {
			return slices.ContainsFunc(r.notified(), func(s string) bool { return strings.HasPrefix(s, "STOPPING=1") })
		})
		if err, ok := r.result(stillRunning); ok {
			t.Fatalf("run returned (%v) while another scale set ran a job", err)
		}
		if slices.Contains(fl.Released(), busy) || fl.IsShutdown() {
			t.Fatalf("busy VM of another scale set deleted: released %v, shutdown %v", fl.Released(), fl.IsShutdown())
		}

		api.Session.Push(&scaleset.RunnerScaleSetMessage{
			MessageID:            1,
			JobCompletedMessages: []*scaleset.JobCompleted{{RunnerName: "vm-job", Result: "succeeded"}},
		})
		job.exit <- 0
		err, ok := r.result(5 * time.Second)
		if !ok || err == nil || !strings.Contains(err.Error(), `scaleset "example"`) || strings.Contains(err.Error(), `scaleset "other"`) {
			t.Fatalf("run = %v (returned %v), want the breaker error of the set that tripped", err, ok)
		}
	})
}

func TestABreakerTripDuringADrainOrHandoffLetsItFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var want string
		for _, handoff := range []bool{true, false} {
			t.Setenv("STATE_DIRECTORY", t.TempDir())
			cfg := testConfig(1)
			cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = true
			r := newRig(t, cfg)
			later := r.manualClock()
			r.api.Session.Info.Statistics = assigned(2)
			r.start()

			for i := 0; i < 2; i++ {
				_, a := r.boot(fmt.Sprintf("vm-%d-a", i))
				_, b := r.boot(fmt.Sprintf("vm-%d-b", i))
				a.exit <- 1
				b.exit <- 1
				r.wait("the failures", func() bool { return strings.Count(r.out.String(), "slot failed") >= 2*(i+1) })
				later()
			}
			_, last := r.boot("vm-last")
			busy, job := r.boot("vm-job")
			job.hooks.Listening()
			job.hooks.RunningJob()
			if handoff {
				r.sigs <- syscall.SIGUSR1
			} else {
				r.sigs <- syscall.SIGQUIT
			}
			r.wait("the drain to begin", func() bool {
				return strings.Contains(r.out.String(), "signal received")
			})
			last.exit <- 1
			if !handoff {
				if err, ok := r.result(stillRunning); ok {
					t.Fatalf("run returned (%v): the trip cut the drain short", err)
				}
				if slices.Contains(r.fl.Released(), busy) {
					t.Fatal("busy VM deleted by a trip during a drain")
				}
				r.complete("vm-job", job)
			}
			err, ok := r.result(5 * time.Second)
			if !ok || err == nil || !strings.Contains(err.Error(), "5 consecutive slots failed") {
				t.Fatalf("handoff=%v: run = %v (returned %v), want the breaker error", handoff, err, ok)
			}
			if got := r.fl.IsShutdown(); got == handoff {
				t.Errorf("handoff=%v: fleet shut down = %v", handoff, got)
			}
			if want == "" {
				want = err.Error()
			} else if err.Error() != want {
				t.Errorf("handoff=%v: error %q differs from %q, so the exit code could differ", handoff, err, want)
			}
		}
	})
}

func TestHandoffWaitsForTheListenersAndTheDeletionOfRemovedIdleVMs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Setenv("STATE_DIRECTORY", t.TempDir())
		cfg := testConfig(5)
		cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = true
		r := newRig(t, cfg)
		r.api.Session.Info.Statistics = assigned(2)
		r.fl.HoldDeletions()
		r.start()

		_, a := r.boot("vm-a")
		_, b := r.boot("vm-b")
		a.hooks.Listening()
		b.hooks.Listening()
		b.hooks.RunningJob()

		r.sigs <- syscall.SIGUSR1
		// The five seconds of shutdown_timeout bound this wait.
		if _, ok := r.result(4 * time.Second); ok {
			t.Fatal("handoff exited before the removed idle VM was deleted")
		}
		r.fl.FinishDeletions()
		if err, ok := r.result(3 * time.Second); !ok || err != nil {
			t.Fatalf("run = %v (returned %v), want a clean exit once the deletions finished", err, ok)
		}
	})
}

func TestHandoffGivesUpOnSlowDeletionsAtShutdownTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Setenv("STATE_DIRECTORY", t.TempDir())
		cfg := testConfig(1)
		cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = true
		r := newRig(t, cfg)
		r.api.Session.Info.Statistics = assigned(1)
		r.fl.HoldDeletions()
		r.start()

		_, a := r.boot("vm-a")
		a.hooks.Listening()

		r.sigs <- syscall.SIGUSR1
		if err, ok := r.result(4 * time.Second); !ok || err != nil {
			t.Fatalf("run = %v (returned %v), want a clean exit at shutdown_timeout", err, ok)
		}
		if !strings.Contains(r.out.String(), "VMs still being deleted") {
			t.Errorf("log does not say the deletions were left:\n%s", r.out.String())
		}
		if r.fl.IsShutdown() {
			t.Error("fleet shut down by a handoff")
		}
	})
}

func TestHandoffGivesUpOnAStuckListenerWithoutDeletingVMs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Setenv("STATE_DIRECTORY", t.TempDir())
		cfg := testConfig(1)
		cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = true
		r := newRig(t, cfg)
		r.api.Session.Info.Statistics = assigned(1)
		r.api.Session.CloseDelay = time.Minute
		t.Cleanup(func() { time.Sleep(r.api.Session.CloseDelay) })
		r.start()
		_, a := r.boot("vm-a")
		a.hooks.Listening()
		a.hooks.RunningJob()

		began := time.Now()
		r.sigs <- syscall.SIGUSR1
		if err, ok := r.result(5 * time.Second); !ok || err != nil {
			t.Fatalf("run = %v (returned %v), want a clean exit at shutdown_timeout", err, ok)
		}
		if took := time.Since(began); took != time.Second {
			t.Errorf("handoff took %s, want the shutdown_timeout of 1s", took)
		}
		if released := r.fl.Released(); len(released) != 0 || r.fl.IsShutdown() {
			t.Errorf("released %v, fleet shut down = %v: the job's VM must stay", released, r.fl.IsShutdown())
		}
		if !strings.Contains(r.out.String(), "listeners still running") {
			t.Errorf("log does not say a listener was left:\n%s", r.out.String())
		}
	})
}

func TestMetricsServerBoundsHeaderReads(t *testing.T) {
	cfg := testConfig(5)
	cfg.ListenAddress = "127.0.0.1:0"
	d := newDaemon(cfg, deps{}, hclog.NewNullLogger())
	_, stop, err := d.serveMetrics()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	if d.metricsSrv.ReadHeaderTimeout <= 0 {
		t.Fatal("metrics server has no ReadHeaderTimeout")
	}
}

// preparingGroup is a plugin whose ConnectInfo honors its context but, left
// alone, takes preparationTime to answer, as a guest whose DHCP never replies.
type preparingGroup struct {
	*dummy.InstanceGroup
	preparing atomic.Int32

	mu        sync.Mutex
	decreased []string
}

const preparationTime = 30 * time.Second

func (g *preparingGroup) ConnectInfo(ctx context.Context, _ string) (provider.ConnectInfo, error) {
	g.preparing.Add(1)
	select {
	case <-ctx.Done():
		return provider.ConnectInfo{}, ctx.Err()
	case <-time.After(preparationTime):
		return provider.ConnectInfo{}, errors.New("no address")
	}
}

func (g *preparingGroup) Decrease(ctx context.Context, ids []string) ([]string, error) {
	done, err := g.InstanceGroup.Decrease(ctx, ids)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.decreased = append(g.decreased, done...)
	return done, err
}

// removed counts the instances deleted. At shutdown fleeting's loop and its
// final removal can overlap and request the same deletion twice.
func (g *preparingGroup) removed() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	ids := map[string]struct{}{}
	for _, id := range g.decreased {
		ids[id] = struct{}{}
	}
	return len(ids)
}

// It runs in real time: taskscaler holds an instance's lock for as long as its
// connection is prepared, and a goroutine waiting for a lock stops a synctest
// bubble's clock.
func TestStopDeletesInstancesStillInConnectionPreparation(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGQUIT, syscall.SIGTERM} {
		t.Run(sig.String(), func(t *testing.T) { stopDuringPreparation(t, sig) })
	}
}

func stopDuringPreparation(t *testing.T, sig syscall.Signal) {
	t.Helper()
	group := &preparingGroup{InstanceGroup: &dummy.InstanceGroup{MaxSize: 4}}
	r := newRig(t, testConfig(3))
	r.d.deps.startFleet = func(config.Autoscaler, fleet.Options) (fleet.Fleet, error) {
		return fleet.New(group, config.Autoscaler{
			MaxInstances:                2,
			UpdateInterval:              config.Duration(30 * time.Millisecond),
			UpdateIntervalWhenExpecting: config.Duration(10 * time.Millisecond),
			DeletionRetryInterval:       config.Duration(30 * time.Millisecond),
			ShutdownDeletionInterval:    config.Duration(10 * time.Millisecond),
		}, fleet.Options{}, taskscaler.WithAcquireDelay(5*time.Millisecond))
	}
	r.api.Session.Info.Statistics = assigned(2)
	r.start()
	r.wait("both instances in connection preparation", func() bool { return group.preparing.Load() == 2 })
	time.Sleep(200 * time.Millisecond)

	began := time.Now()
	r.sigs <- sig
	err, ok := r.result(2 * time.Second)
	if !ok || err != nil {
		t.Fatalf("run = %v (returned %v) after %s, want a clean stop inside shutdown_timeout\nlog:\n%s", err, ok, time.Since(began), r.out.String())
	}
	if n := group.removed(); n != 2 {
		t.Errorf("plugin deleted %d instances, want the 2 still in preparation\nlog:\n%s", n, r.out.String())
	}
}

func TestFailedSlotsAreCountedByReason(t *testing.T) {
	cfg := testConfig(1)
	cfg.ListenAddress = "127.0.0.1:0"
	r := newRig(t, cfg)
	var mu sync.Mutex
	var clock time.Time
	r.d.now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		clock = clock.Add(time.Hour)
		return clock
	}
	r.api.Session.Info.Statistics = assigned(1)
	r.start()

	for i := 0; i < 3; i++ {
		_, g := r.boot(fmt.Sprintf("vm-%d", i))
		g.exit <- 1
	}
	r.waitMetric(`forgehand_slot_failures_total{reason="runner_exit",scaleset="example"}`, "3")
}

// metric returns the value /metrics shows for series, or "" without one. It
// needs a start the test has already seen past the listen.
func (r *rig) metric(series string) string {
	resp, err := http.Get("http://" + r.d.metricsAddr + "/metrics")
	if err != nil {
		return ""
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	for line := range strings.Lines(string(body)) {
		if v, ok := strings.CutPrefix(line, series+" "); ok {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func (r *rig) waitMetric(series, want string) {
	r.t.Helper()
	r.wait(series+" "+want, func() bool { return r.metric(series) == want })
}

const (
	waitingJobs = `forgehand_waiting_jobs{scaleset="example"}`
	startedJobs = `forgehand_started_jobs_total{scaleset="example"}`
	lastPoll    = `forgehand_last_poll_timestamp_seconds{scaleset="example"}`
	refused     = `forgehand_admission_refused{scaleset="example"}`
	refusedFor  = `forgehand_admission_refused_seconds_total{scaleset="example"}`
	queuedJobs  = `forgehand_job_queue_duration_seconds_count{scaleset="example"}`
	queuedFor   = `forgehand_job_queue_duration_seconds_sum{scaleset="example"}`
)

func TestServingMetricsAreServedBeforeGitHubAnswers(t *testing.T) {
	cfg := testConfig(1)
	cfg.ListenAddress = "127.0.0.1:0"
	r := newRig(t, cfg)
	starting := make(chan struct{})
	r.d.deps.newAPI = func(config.ScaleSet) (github.API, error) {
		close(starting)
		return hangingAPI{r.api}, nil
	}
	r.start()
	<-starting
	for _, series := range []string{waitingJobs, startedJobs, lastPoll, refused, refusedFor, queuedJobs} {
		if got := r.metric(series); got != "0" {
			t.Errorf("%s = %q while GitHub does not answer, want 0", series, got)
		}
	}
}

// fullGroup refuses every create, as the plugin does on a full host.
type fullGroup struct{ provider.InstanceGroup }

func (fullGroup) Increase(context.Context, int) (int, error) {
	return 0, errors.New("admission refused for job-ab: no room")
}

func TestAFullHostShowsWhileAJobWaits(t *testing.T) {
	cfg := testConfig(1)
	cfg.ListenAddress = "127.0.0.1:0"
	cfg.ScaleSets[0].Autoscaler.UpdateInterval = config.Duration(10 * time.Millisecond)
	cfg.ScaleSets[0].Autoscaler.UpdateIntervalWhenExpecting = config.Duration(10 * time.Millisecond)
	r := newRig(t, cfg)
	starting := make(chan struct{})
	r.d.deps.startFleet = func(c config.Autoscaler, o fleet.Options) (fleet.Fleet, error) {
		close(starting)
		return fleet.New(fullGroup{&dummy.InstanceGroup{MaxSize: 2}}, c, o, taskscaler.WithAcquireDelay(5*time.Millisecond))
	}
	r.api.Session.Info.Statistics = assigned(1)
	r.start()
	<-starting
	r.waitMetric(refused, "1")
	r.api.Session.Push(&scaleset.RunnerScaleSetMessage{Statistics: assigned(0)})
	r.waitMetric(refused, "0")
}

func TestQueueTimeIsServed(t *testing.T) {
	cfg := testConfig(1)
	cfg.ListenAddress = "127.0.0.1:0"
	r := newRig(t, cfg)
	r.api.Session.Info.Statistics = assigned(1)
	r.start()
	_, job := r.boot("vm-job")
	job.hooks.Listening()
	at := time.Date(2026, 10, 28, 12, 0, 0, 0, time.UTC)
	r.api.Session.Push(&scaleset.RunnerScaleSetMessage{JobStartedMessages: []*scaleset.JobStarted{{
		RunnerName:     "vm-job",
		JobMessageBase: scaleset.JobMessageBase{ScaleSetAssignTime: at, RunnerAssignTime: at.Add(90 * time.Second)},
	}}})
	r.waitMetric(queuedJobs, "1")
	if got := r.metric(queuedFor); got != "90" {
		t.Errorf("%s = %q, want 90", queuedFor, got)
	}
}

func TestLastPollCountsOnlyAHandledPoll(t *testing.T) {
	cfg := testConfig(1)
	cfg.ListenAddress = "127.0.0.1:0"
	r := newRig(t, cfg)
	r.api.Session.Errs = []error{errors.New("token expired"), errors.New("token expired")}
	r.api.Session.AcquireFn = func([]int64) ([]int64, error) { return nil, errors.New("500 server error") }
	r.api.Session.Messages = []*scaleset.RunnerScaleSetMessage{{JobAvailableMessages: []*scaleset.JobAvailable{{}}}}
	r.start()

	r.wait("a session after two failed polls and a failed Scale", func() bool { return r.sessions() == 4 })
	if got := r.metric(lastPoll); got != "0" {
		t.Fatalf("%s = %q with no poll handled, want 0", lastPoll, got)
	}
	began := time.Now()
	r.api.Session.Push(nil)
	r.wait("the idle poll", func() bool { return r.metric(lastPoll) != "0" })
	got, err := strconv.ParseFloat(r.metric(lastPoll), 64)
	if err != nil || got < float64(began.Unix()) {
		t.Errorf("%s = %v (%v), want the time of the poll", lastPoll, got, err)
	}
}

// wantJobs checks the waiting and started jobs once the scaler has counted them
// again. It reads the collectors themselves, as a listening socket would stop
// the bubble's clock.
func (r *rig) wantJobs(waiting, started float64) {
	r.t.Helper()
	time.Sleep(2 * time.Second)
	synctest.Wait()
	reg := prometheus.NewRegistry()
	sv := r.d.serving["example"]
	reg.MustRegister(sv.waiting, sv.started)
	mfs, err := reg.Gather()
	if err != nil {
		r.t.Fatal(err)
	}
	got := map[string]float64{}
	for _, mf := range mfs {
		m := mf.GetMetric()[0]
		got[mf.GetName()] = m.GetGauge().GetValue() + m.GetCounter().GetValue()
	}
	if w, s := got["forgehand_waiting_jobs"], got["forgehand_started_jobs_total"]; w != waiting || s != started {
		r.t.Fatalf("waiting = %v, started = %v, want %v and %v", w, s, waiting, started)
	}
}

func TestOnlyARequestedDrainHidesWaitingJobs(t *testing.T) {
	for _, c := range []struct {
		name string
		stop func(r *rig, later func())
		note string
		want float64
	}{
		{"SIGQUIT", func(r *rig, _ func()) { r.sigs <- syscall.SIGQUIT }, drainingNote, 0},
		{"SIGUSR1", func(r *rig, _ func()) {
			r.boot("vm-starting") // keeps the handoff from ending at once
			r.sigs <- syscall.SIGUSR1
		}, handoffNote, 0},
		{"breaker", func(r *rig, later func()) { r.failSlots(5, later) }, "STOPPING=1\nSTATUS=draining after the failure breaker tripped", 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Setenv("STATE_DIRECTORY", t.TempDir())
				cfg := testConfig(1)
				cfg.ScaleSets[0].Autoscaler.MaxInstances = 3
				cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = true
				r := newRig(t, cfg)
				later := r.manualClock()
				r.api.Session.Info.Statistics = assigned(2)
				r.start()
				_, job := r.boot("vm-job")
				job.hooks.Listening()
				job.hooks.RunningJob()
				r.wantJobs(1, 1)

				c.stop(r, later)
				r.wait(c.note, func() bool { return slices.Contains(r.notified(), c.note) })
				// More demand, so the breaker's count is one made during the drain.
				r.api.Session.Push(&scaleset.RunnerScaleSetMessage{Statistics: assigned(3)})
				r.wantJobs(c.want, 1)
			})
		})
	}
}

const (
	readyNote    = "READY=1\nSTATUS=serving 1 scale sets"
	drainingNote = "STOPPING=1\nSTATUS=draining"
	handoffNote  = "STOPPING=1\nSTATUS=handing off"
)

func TestReadyWaitsForTheFirstMessageSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(5))
		r.api.SetSessionErr(errors.New("github unreachable"))
		r.start()

		r.wait("three failed session attempts", func() bool { return r.sessions() >= 3 })
		if notes := r.notified(); len(notes) != 0 {
			t.Fatalf("notified %q while no session could be created", notes)
		}
		r.api.SetSessionErr(nil)
		r.wait("READY once a session exists", func() bool { return slices.Contains(r.notified(), readyNote) })
		if notes := r.notified(); len(notes) != 1 {
			t.Errorf("notified %q, want READY once", notes)
		}
	})
}

func TestStoppingIsAnnouncedAtTheStartOfADrainAndAHandoff(t *testing.T) {
	for _, c := range []struct {
		sig  syscall.Signal
		want string
	}{
		{syscall.SIGQUIT, drainingNote},
		{syscall.SIGUSR1, handoffNote},
	} {
		t.Run(c.sig.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Setenv("STATE_DIRECTORY", t.TempDir())
				cfg := testConfig(5)
				cfg.ScaleSets[0].Autoscaler.ConnectorConfig.UseStaticCredentials = true
				r := newRig(t, cfg)
				r.api.Session.Info.Statistics = assigned(1)
				r.start()
				_, g := r.boot("vm-a")
				g.hooks.Listening()
				g.hooks.RunningJob()
				r.wait("READY", func() bool { return slices.Contains(r.notified(), readyNote) })

				r.sigs <- c.sig
				r.wait("STOPPING while the job still runs", func() bool { return slices.Contains(r.notified(), c.want) })
				if got := r.notified(); got[len(got)-1] != c.want {
					t.Errorf("notified %q, want %q last", got, c.want)
				}
				if c.sig == syscall.SIGQUIT {
					if err, ok := r.result(stillRunning); ok {
						t.Fatalf("run returned (%v) while a job was running", err)
					}
					r.sigs <- syscall.SIGTERM
				}
				if _, ok := r.result(5 * time.Second); !ok {
					t.Fatal("run did not return")
				}
			})
		})
	}
}

func TestSIGUSR1IgnoredWithoutStaticCredentialsAnnouncesNoStopping(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(5))
		r.start()
		r.wait("READY", func() bool { return slices.Contains(r.notified(), readyNote) })
		r.sigs <- syscall.SIGUSR1
		r.wait("the ignored signal logged", func() bool { return strings.Contains(r.out.String(), "ignoring SIGUSR1") })
		if got := r.notified(); len(got) != 1 {
			t.Errorf("notified %q, want READY alone", got)
		}
		r.sigs <- syscall.SIGTERM
		if _, ok := r.result(5 * time.Second); !ok {
			t.Fatal("run did not stop on SIGTERM")
		}
		if got := r.notified(); got[len(got)-1] != "STOPPING=1\nSTATUS=stopping" {
			t.Errorf("notified %q, want STOPPING last after SIGTERM", got)
		}
	})
}

func TestReadyIsNotSentAfterStopping(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, testConfig(5))
		r.d.announceStopping("stopping")
		r.d.announceReady(context.Background(), nil)
		if got := r.notified(); !slices.Equal(got, []string{"STOPPING=1\nSTATUS=stopping"}) {
			t.Errorf("notified %q, want STOPPING alone", got)
		}
	})
}
