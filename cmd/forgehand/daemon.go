package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/actions/scaleset"
	"github.com/actions/scaleset/listener"
	"github.com/hashicorp/go-hclog"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"gitlab.com/dunn.dev/forgehand/internal/config"
	"gitlab.com/dunn.dev/forgehand/internal/fleet"
	"gitlab.com/dunn.dev/forgehand/internal/github"
	"gitlab.com/dunn.dev/forgehand/internal/runner"
	"gitlab.com/dunn.dev/forgehand/internal/scaler"
)

const (
	reconnectMin = 5 * time.Second
	reconnectMax = 60 * time.Second
	closeTimeout = 10 * time.Second
	// startRetries lasts over four minutes between the reconnect delays, so
	// failing starts do not reach the example unit's start limit.
	startRetries  = 7
	sweepInterval = 10 * time.Second
	sweepAttempts = 30
)

// deps are the outside world the daemon is built on.
type deps struct {
	hostname   string
	newAPI     func(config.ScaleSet) (github.API, error)
	lookPlugin func(plugin string) (string, error)
	startFleet func(config.Autoscaler, fleet.Options) (fleet.Fleet, error)
	newRunner  func(cfg config.ScaleSet, api github.API, scaleSetID int, log hclog.Logger) scaler.Runner
	notify     func(state string) error
}

func realDeps() deps {
	host, _ := os.Hostname()
	return deps{
		hostname:   host,
		newAPI:     func(c config.ScaleSet) (github.API, error) { return github.New(c, version()) },
		lookPlugin: fleet.LookPath,
		startFleet: fleet.Start,
		notify:     sdNotify,
		newRunner: func(c config.ScaleSet, api github.API, id int, log hclog.Logger) scaler.Runner {
			return runner.New(c.Runner, c.Autoscaler.ConnectorConfig.UseExternalAddr, api, id, log.Named("runner"))
		},
	}
}

type daemon struct {
	cfg  *config.Config
	deps deps
	log  hclog.Logger

	reconnectMin, reconnectMax time.Duration
	fleetRetryMax              time.Duration
	sweepInterval              time.Duration
	sweepAttempts              int
	metricsAddr                string
	metricsSrv                 *http.Server
	now                        func() time.Time
	serving                    map[string]*serving
	// drainRequested is set once a signal asked for a drain or handoff, which
	// leaves waiting jobs to others on purpose.
	drainRequested atomic.Bool

	notifyMu      sync.Mutex
	notifyStopped bool
	// notifyUnits are the scale sets announced as started. A later, shorter
	// list comes from an announcement that waited longer and is out of date.
	notifyUnits []*unit
}

func newDaemon(cfg *config.Config, d deps, log hclog.Logger) *daemon {
	return &daemon{
		cfg: cfg, deps: d, log: log,
		reconnectMin: reconnectMin, reconnectMax: reconnectMax, fleetRetryMax: fleet.RetryMax,
		sweepInterval: sweepInterval, sweepAttempts: sweepAttempts,
	}
}

// sessions hands the scaler whichever message session is current.
type sessions struct {
	mu  sync.Mutex
	cur github.Session
}

func (s *sessions) set(cur github.Session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cur = cur
}

func (s *sessions) AcquireJobs(ctx context.Context, ids []int64) ([]int64, error) {
	s.mu.Lock()
	cur := s.cur
	s.mu.Unlock()
	if cur == nil {
		return nil, errors.New("no message session")
	}
	return cur.AcquireJobs(ctx, ids)
}

// unit is one scale set: its GitHub session, scaler and fleet.
type unit struct {
	name        string
	owner       string
	cfg         config.ScaleSet
	api         github.API
	set         *scaleset.RunnerScaleSet
	sessions    *sessions
	fleet       fleet.Fleet
	scaler      *scaler.Scaler
	serving     *serving
	metrics     prometheus.Registerer
	onFailed    func(reason string)
	log         hclog.Logger
	d           *daemon
	listened    chan struct{}
	connected   chan struct{}
	connectOnce sync.Once
}

// start brings one scale set up. lookup bounds only the scale set lookup; the
// unit itself lives on ctx. An error with a unit is one that startFleet may get
// past later; an error without one is a mistake that check finds too, or GitHub
// that cannot be reached.
func (d *daemon) start(ctx, lookup context.Context, cfg config.ScaleSet, metrics prometheus.Registerer) (*unit, error) {
	log := d.log.With("scaleset", cfg.Name)
	if err := d.checkLocal(cfg, io.Discard); err != nil {
		return nil, err
	}
	api, err := d.deps.newAPI(cfg)
	if err != nil {
		return nil, err
	}
	// A short GitHub or DNS outage must not leave the unit failed. The SDK
	// retries only what can clear by itself, so a bad key or config still
	// fails at once.
	lookup = scaleset.WithRequestRetry(lookup, func(c *scaleset.RetryConfig) {
		c.Max, c.WaitMin, c.WaitMax = startRetries, d.reconnectMin, d.reconnectMax
		c.Backoff = func(waitMin, waitMax time.Duration, attempt int, _ *http.Response) time.Duration {
			// Without the response: the SDK follows a Retry-After of any
			// length, which would break startRetries' bound either way.
			wait := scaleset.DefaultBackoff(waitMin, waitMax, attempt, nil)
			log.Warn("GitHub request failed during startup, retrying", "in", wait)
			return wait
		}
	})
	set, err := github.EnsureScaleSet(lookup, api, cfg.Name, cfg.Labels)
	if err != nil {
		return nil, err
	}

	u := &unit{
		name:      cfg.Name,
		owner:     d.deps.hostname + "-" + cfg.Name,
		cfg:       cfg,
		api:       api,
		set:       set,
		serving:   d.serving[cfg.Name],
		metrics:   metrics,
		sessions:  &sessions{},
		log:       log,
		d:         d,
		listened:  make(chan struct{}),
		connected: make(chan struct{}),
	}
	if u.onFailed, err = slotFailures(metrics, cfg.Name); err != nil {
		return nil, err
	}
	return u, u.startFleet(ctx, u.log)
}

// startFleet starts the plugin and the scaler on it. After an error it can be
// called again.
func (u *unit) startFleet(ctx context.Context, log hclog.Logger) error {
	d, cfg := u.d, u.cfg
	sw := sweeper{reg: u.api, log: u.log, interval: d.sweepInterval, attempts: d.sweepAttempts}
	opts := fleet.Options{
		Logger:     log,
		Name:       cfg.Name,
		Metrics:    u.metrics,
		Wait:       u.serving.wait,
		OnLeftover: func(id string) { sw.remove(ctx, id) },
	}
	if cfg.Autoscaler.ConnectorConfig.UseStaticCredentials {
		opts.StateDir = filepath.Join(os.Getenv("STATE_DIRECTORY"), cfg.Name)
	}
	fl, err := d.deps.startFleet(cfg.Autoscaler, opts)
	if err != nil {
		return err
	}
	u.fleet = fl
	u.scaler = scaler.New(scaler.Config{
		MaxInstances:           cfg.Autoscaler.MaxInstances,
		ListenTimeout:          time.Duration(cfg.Runner.ListenTimeout),
		IdleTimeout:            time.Duration(cfg.Runner.IdleTimeout),
		InstanceAcquireTimeout: time.Duration(cfg.Autoscaler.InstanceAcquireTimeout),
		Logger:                 u.log,
		Now:                    d.now,
		OnSlotFailed:           u.onFailed,
		OnJobStarted:           u.serving.started.Inc,
		OnJobQueued:            func(t time.Duration) { u.serving.queued.Observe(t.Seconds()) },
		OnWaiting: func(jobs int) {
			if d.drainRequested.Load() {
				jobs = 0
			}
			u.serving.waiting.Set(float64(jobs))
			u.serving.wait.Jobs(jobs)
		},
	}, u.sessions, u.api, u.fleet, d.deps.newRunner(cfg, u.api, u.set.ID, u.log))
	return nil
}

// retryFleet calls startFleet with a doubling delay until it succeeds or ctx
// ends, and reports whether it did. It logs a cause once, not at every try.
func (u *unit) retryFleet(ctx, retry context.Context, cause error) bool {
	delay := u.d.reconnectMin
	for {
		select {
		case <-retry.Done():
			return false
		case <-time.After(delay):
		}
		err := u.startFleet(ctx, retryLogger{u.log})
		if err == nil {
			u.log.Info("scale set started after earlier failures")
			return true
		}
		delay = min(delay*2, u.d.fleetRetryMax)
		if err.Error() != cause.Error() {
			u.log.Error("scale set still cannot start, for another reason", "error", err)
			cause = err
		} else {
			u.log.Debug("scale set still cannot start", "error", err, "in", delay)
		}
	}
}

// slotFailures registers the counter of failed slots by reason and returns the
// scaler's hook for it. With no registry the hook is nil.
func slotFailures(reg prometheus.Registerer, scaleset string) (func(string), error) {
	if reg == nil {
		return nil, nil
	}
	c := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name:        "forgehand_slot_failures_total",
		Help:        "Slots that failed, by reason",
		ConstLabels: prometheus.Labels{"scaleset": scaleset},
	}, []string{"reason"})
	if err := reg.Register(c); err != nil {
		return nil, fmt.Errorf("registering metrics: %w", err)
	}
	return func(reason string) { c.WithLabelValues(reason).Inc() }, nil
}

// listen keeps a message session open, recreating it with a doubling delay
// whenever the listener stops.
func (u *unit) listen(ctx context.Context) {
	defer close(u.listened)
	delay := u.d.reconnectMin
	for ctx.Err() == nil {
		began := time.Now()
		err := u.listenOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		if time.Since(began) > u.d.reconnectMax {
			delay = u.d.reconnectMin
		}
		u.log.Warn("listener stopped, reconnecting", "error", err, "in", delay)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay = min(delay*2, u.d.reconnectMax)
	}
}

func (u *unit) listenOnce(ctx context.Context) error {
	sess, err := u.api.MessageSessionClient(ctx, u.set.ID, u.owner)
	if err != nil {
		return fmt.Errorf("creating the message session: %w", err)
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
		defer cancel()
		_ = sess.Close(cctx)
	}()
	u.sessions.set(sess)
	u.connectOnce.Do(func() { close(u.connected) })

	l, err := listener.New(sess, listener.Config{ScaleSetID: u.set.ID, MaxRunners: u.cfg.Autoscaler.MaxInstances})
	if err != nil {
		return err
	}
	return l.Run(ctx, polled{u.scaler, u.serving.lastPoll})
}

// run serves every scale set until a signal arrives or a scale set's failure
// breaker trips. One whose plugin does not start is retried, whether others serve
// or not; run ends if a scale set fails to start for another reason.
// SIGQUIT, a tripped breaker and a failed start drain: idle runners go, running
// jobs finish. SIGTERM and SIGINT stop within shutdown_timeout, running jobs
// included.
func (d *daemon) run(ctx context.Context, sigs <-chan os.Signal) error {
	if os.Getenv("STATE_DIRECTORY") == "" {
		for _, s := range d.cfg.ScaleSets {
			if s.Autoscaler.ConnectorConfig.UseStaticCredentials {
				return fmt.Errorf("scaleset %q: STATE_DIRECTORY is not set: static guest credentials keep restart state there; run under systemd with StateDirectory=forgehand", s.Name)
			}
		}
	}

	for _, s := range d.cfg.ScaleSets {
		if w := reapWarning(s); w != "" {
			d.log.Warn(w, "scaleset", s.Name)
		}
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	metrics, closeMetrics, err := d.serveMetrics()
	if err != nil {
		return err
	}
	defer closeMetrics()
	d.serving = map[string]*serving{}
	for _, s := range d.cfg.ScaleSets {
		if d.serving[s.Name], err = newServing(metrics, d.log.With("scaleset", s.Name), s.Name); err != nil {
			return err
		}
		d.serving[s.Name].wait.Changed = d.announceCreates
	}

	var units []*unit
	fatal := make(chan error, len(d.cfg.ScaleSets))
	serve := func(u *unit) {
		units = append(units, u)
		go u.listen(ctx)
		go u.scaler.Run(ctx, func(err error) { fatal <- u.wrap(err) })
	}
	type failure struct {
		u   *unit
		err error
	}
	var failed []failure
	for _, s := range d.cfg.ScaleSets {
		u, interrupted, err := d.starting(ctx, s, metrics, sigs)
		// A scale set that started serves even as a signal arrives: its fleet
		// may hold adopted VMs with running jobs, which a drain must wait for.
		if u != nil && err == nil {
			serve(u)
		}
		if interrupted != nil {
			d.log.Info("signal received during startup", "signal", interrupted)
			if interrupted == syscall.SIGQUIT {
				d.drainRequested.Store(true)
				d.announceStopping("draining")
				_, err = d.drain(units, sigs, fatal, false)
			} else {
				d.announceStopping("stopping")
				err = nil
			}
			if stopErr := d.stop(units, cancel); err == nil {
				err = stopErr
			}
			return err
		}
		if u != nil && err != nil {
			failed = append(failed, failure{u, err})
			continue
		}
		if err != nil {
			err = fmt.Errorf("scaleset %q: %w", s.Name, err)
			// Scale sets already serving may hold running jobs.
			d.log.Error("start failed, draining", "error", err)
			d.announceStopping("draining after a scale set failed to start")
			// The start failure is the exit error however the drain ends.
			_, _ = d.drain(units, sigs, fatal, false)
			if stopErr := d.stop(units, cancel); stopErr != nil {
				d.log.Warn("stopping after a failed start", "error", stopErr)
			}
			return err
		}
	}

	retry, stopRetries := context.WithCancel(ctx)
	defer stopRetries()
	late := make(chan *unit, len(failed))
	var retries sync.WaitGroup
	for _, f := range failed {
		f.u.log.Error("scale set cannot start: trying it again", "at_least_every", d.fleetRetryMax, "error", f.err)
		retries.Add(1)
		go func() {
			defer retries.Done()
			if f.u.retryFleet(ctx, retry, f.err) {
				late <- f.u
			}
		}()
	}
	// endRetries lets a start under way finish, for up to shutdown_timeout, as
	// its fleet may hold adopted VMs with running jobs.
	endRetries := func(sig os.Signal) {
		stopRetries()
		go func() { retries.Wait(); close(late) }()
		timeout := time.After(d.cfg.ShutdownDuration())
		for {
			select {
			case u, ok := <-late:
				if !ok {
					return
				}
				serve(u)
			case <-timeout:
				go func() {
					for u := range late {
						d.discard(u, sig)
					}
				}()
				return
			}
		}
	}

	go d.announceReady(ctx, slices.Clone(units))

	handoff := false
wait:
	for {
		select {
		case u := <-late:
			serve(u)
			go d.announceReady(ctx, slices.Clone(units))
		case err = <-fatal:
			d.log.Error("failure breaker tripped, draining", "error", err)
			d.announceStopping("draining after the failure breaker tripped")
			endRetries(nil)
			// Every tripped scale set is in the exit error however the drain ends.
			_, err = d.drain(units, sigs, fatal, false)
			break wait
		case sig := <-sigs:
			d.log.Info("signal received", "signal", sig)
			switch sig {
			case syscall.SIGQUIT:
				d.drainRequested.Store(true)
				d.announceStopping("draining")
				endRetries(sig)
				_, err = d.drain(units, sigs, fatal, false)
				break wait
			case syscall.SIGUSR1:
				if !d.canHandOff() {
					d.log.Error("ignoring SIGUSR1: handing off needs use_static_credentials on every scale set")
					continue
				}
				d.drainRequested.Store(true)
				d.announceStopping("handing off")
				endRetries(sig)
				var forced bool
				forced, err = d.drain(units, sigs, fatal, true)
				handoff = !forced
				break wait
			default:
				d.announceStopping("stopping")
				endRetries(sig)
				break wait
			}
		}
	}
	if handoff {
		d.release(units, cancel)
		return err
	}
	if stopErr := d.stop(units, cancel); err == nil {
		err = stopErr
	}
	return err
}

// announceReady tells the service manager the daemon is up once every scale set
// in units holds a message session, so a unit that cannot reach GitHub never
// reads as started. With no units it sets the status alone: the service manager
// goes on waiting, and restarts the daemon at the unit's start timeout.
func (d *daemon) announceReady(ctx context.Context, units []*unit) {
	for _, u := range units {
		select {
		case <-u.connected:
		case <-ctx.Done():
			return
		}
	}
	d.notifyMu.Lock()
	defer d.notifyMu.Unlock()
	if len(units) < len(d.notifyUnits) {
		return
	}
	d.notifyUnits = units
	d.notifyStatus()
}

// announceCreates updates the status when a started scale set can no longer
// create VMs, or can again. Before the first is announced there is none to
// update.
func (d *daemon) announceCreates() {
	d.notifyMu.Lock()
	defer d.notifyMu.Unlock()
	if len(d.notifyUnits) > 0 {
		d.notifyStatus()
	}
}

// notifyStatus sends which scale sets serve now, unless the daemon is stopping.
// The caller holds notifyMu, so the last status sent is the newest.
func (d *daemon) notifyStatus() {
	if d.notifyStopped {
		return
	}
	var down, faulty, why []string
	for _, s := range d.cfg.ScaleSets {
		if !slices.ContainsFunc(d.notifyUnits, func(u *unit) bool { return u.name == s.Name }) {
			down = append(down, s.Name)
		} else if d.serving[s.Name].wait.Faulty() {
			faulty = append(faulty, s.Name)
		}
	}
	if len(down) > 0 {
		why = append(why, "why these cannot start: "+strings.Join(down, ", "))
	}
	if len(faulty) > 0 {
		why = append(why, "why these could not create their last VM: "+strings.Join(faulty, ", "))
	}
	status := fmt.Sprintf("STATUS=serving %d scale sets", len(d.notifyUnits))
	if len(why) > 0 {
		status = fmt.Sprintf("STATUS=serving %d of %d scale sets; see the log for %s", len(d.notifyUnits)-len(faulty), len(d.cfg.ScaleSets), strings.Join(why, ", and "))
	}
	if len(d.notifyUnits) > 0 {
		status = "READY=1\n" + status
	}
	d.notify(status)
}

// announceStopping tells the service manager the daemon is leaving, so the
// unit reads as deactivating for as long as a drain takes.
func (d *daemon) announceStopping(status string) {
	d.notifyMu.Lock()
	defer d.notifyMu.Unlock()
	d.notifyStopped = true
	d.notify("STOPPING=1\nSTATUS=" + status)
}

func (d *daemon) notify(state string) {
	if d.deps.notify == nil {
		return
	}
	if err := d.deps.notify(state); err != nil {
		d.log.Warn("notifying the service manager", "error", err)
	}
}

// starting runs start while watching for a signal. A signal cancels the scale
// set lookup, leaving the scale sets already serving as they are, and waits up
// to shutdown_timeout for start to return. A start that returns later goes to
// discard.
func (d *daemon) starting(ctx context.Context, cfg config.ScaleSet, metrics prometheus.Registerer, sigs <-chan os.Signal) (*unit, os.Signal, error) {
	lookup, stopLookup := context.WithCancel(ctx)
	defer stopLookup()
	type result struct {
		u   *unit
		err error
	}
	res := make(chan result, 1)
	go func() {
		u, err := d.start(ctx, lookup, cfg, metrics)
		res <- result{u, err}
	}()
	for {
		select {
		case r := <-res:
			return r.u, nil, r.err
		case sig := <-sigs:
			if sig == syscall.SIGUSR1 {
				d.log.Error("ignoring SIGUSR1 during startup; send it again once the start is over")
				continue
			}
			stopLookup()
			select {
			case r := <-res:
				if r.err != nil {
					return nil, sig, nil
				}
				return r.u, sig, nil
			case <-time.After(d.cfg.ShutdownDuration()):
				go func() {
					if late := <-res; late.err == nil {
						d.discard(late.u, sig)
					}
				}()
				return nil, sig, nil
			}
		}
	}
}

// discard shuts down a fleet that started too late to be served. Unless sig
// stops running jobs, one with restart state is left as it is: a shutdown would
// delete adopted VMs with running jobs.
func (d *daemon) discard(u *unit, sig os.Signal) {
	forceful := sig == syscall.SIGTERM || sig == syscall.SIGINT
	if !forceful && u.cfg.Autoscaler.ConnectorConfig.UseStaticCredentials {
		return
	}
	ctx, stop := context.WithTimeout(context.Background(), d.cfg.ShutdownDuration())
	defer stop()
	u.fleet.Shutdown(ctx)
}

// serveMetrics serves the taskscaler and fleeting collectors on listen_address
// and returns the registry they register with. With the key unset it returns
// a nil registry.
func (d *daemon) serveMetrics() (prometheus.Registerer, func(), error) {
	if d.cfg.ListenAddress == "" {
		return nil, func() {}, nil
	}
	ln, err := net.Listen("tcp", d.cfg.ListenAddress)
	if err != nil {
		return nil, nil, fmt.Errorf("listen_address: %w", err)
	}
	d.metricsAddr = ln.Addr().String()
	reg := prometheus.NewRegistry()
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	d.metricsSrv = srv
	go func() { _ = srv.Serve(ln) }()
	return reg, func() { _ = srv.Close() }, nil
}

// canHandOff reports whether every scale set keeps restart state, so a new
// process can adopt the VMs this one leaves.
func (d *daemon) canHandOff() bool {
	for _, s := range d.cfg.ScaleSets {
		if !s.Autoscaler.ConnectorConfig.UseStaticCredentials {
			return false
		}
	}
	return true
}

// drain returns once every scale set has no runner left, or with a handoff
// none but busy ones. A breaker that trips meanwhile does not cut it short; err
// reports every tripped one. SIGTERM or SIGINT end it with forced set. SIGQUIT
// and SIGUSR1 are logged and ignored.
func (d *daemon) drain(units []*unit, sigs <-chan os.Signal, fatal <-chan error, handoff bool) (forced bool, err error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wait, mode := (*scaler.Scaler).Drain, "drain"
	if handoff {
		wait, mode = (*scaler.Scaler).Handoff, "handoff"
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for _, u := range units {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := wait(u.scaler, ctx); err != nil {
					u.log.Warn("draining", "error", err)
				}
			}()
		}
		wg.Wait()
	}()
	for {
		select {
		case <-done:
			return false, breakerErr(units)
		case err := <-fatal:
			d.log.Error("failure breaker tripped, finishing the "+mode, "error", err)
		case sig := <-sigs:
			if sig == syscall.SIGTERM || sig == syscall.SIGINT {
				d.log.Warn("forceful signal during drain", "signal", sig)
				return true, breakerErr(units)
			}
			d.log.Info(mode + " in progress; ignoring " + sigName(sig))
		}
	}
}

// wrap names the scale set an error came from.
func (u *unit) wrap(err error) error {
	return fmt.Errorf("scaleset %q: %w", u.name, err)
}

// breakerErr returns the errors of the scale sets whose failure breaker has
// tripped, or nil.
func breakerErr(units []*unit) error {
	var errs []error
	for _, u := range units {
		if err := u.scaler.Err(); err != nil {
			errs = append(errs, u.wrap(err))
		}
	}
	return errors.Join(errs...)
}

// stop cancels every slot, shuts the fleets down alongside and waits for the
// listeners, all within shutdown_timeout.
func (d *daemon) stop(units []*unit, stopListening context.CancelFunc) error {
	stopListening()
	timeout := d.cfg.ShutdownDuration()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for _, u := range units {
			wg.Add(1)
			go func() {
				defer wg.Done()
				// Slots blocked in Acquire wait on instances still being
				// prepared, and only the fleet's shutdown ends a preparation.
				shut := make(chan struct{})
				go func() {
					defer close(shut)
					u.fleet.Shutdown(ctx)
				}()
				if err := u.scaler.Stop(ctx); err != nil {
					u.log.Warn("stopping the scaler", "error", err)
				}
				<-shut
				select {
				case <-u.listened:
				case <-ctx.Done():
				}
			}()
		}
		wg.Wait()
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("shutdown did not finish within shutdown_timeout (%s)", timeout)
	}
}

// check validates what can be proven without starting a VM: the plugin and
// key files resolve, the App authenticates and each scale set is absent or
// matches its labels. It ends with an ok line only when everything passed.
func (d *daemon) check(ctx context.Context, out io.Writer) error {
	var errs []error
	for _, s := range d.cfg.ScaleSets {
		if w := reapWarning(s); w != "" {
			_, _ = fmt.Fprintf(out, "%s: warning: %s\n", s.Name, w)
		}
		if err := d.checkOne(ctx, s, out); err != nil {
			errs = append(errs, fmt.Errorf("scaleset %q: %w", s.Name, err))
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	_, _ = fmt.Fprintln(out, "ok: the configuration is valid; plugin_config is checked when run starts the plugin")
	return nil
}

// reapWarning says that a job can start after its VM's lease ran out, so that
// the libvirt plugin's reaper could delete the VM under it once the daemon is
// dead. It is empty when reap_after is unset or longer than the guard allows a
// runner to wait. A value that is no duration is the plugin's to refuse.
func reapWarning(cfg config.ScaleSet) string {
	set, _ := cfg.Autoscaler.PluginConfig["reap_after"].(string)
	reapAfter, err := time.ParseDuration(set)
	late := runner.GuardAfter(cfg.Runner)
	if err != nil || reapAfter > late {
		return ""
	}
	return fmt.Sprintf("plugin_config.reap_after is %s, but with listen_timeout %s and idle_timeout %s a job can start up to %s after its VM is handed out: raise reap_after to at least the longest job plus %s",
		set, time.Duration(cfg.Runner.ListenTimeout), time.Duration(cfg.Runner.IdleTimeout), late, late)
}

func (d *daemon) checkLocal(cfg config.ScaleSet, out io.Writer) error {
	var errs []error
	path, err := d.deps.lookPlugin(cfg.Autoscaler.Plugin)
	if err != nil {
		errs = append(errs, fmt.Errorf("autoscaler.plugin %q: %w: install the plugin on this host or set the full path to its binary", cfg.Autoscaler.Plugin, err))
	} else {
		_, _ = fmt.Fprintf(out, "%s: plugin resolves to %s\n", cfg.Name, path)
	}
	for _, f := range []struct{ key, path, next string }{
		{"github_app.private_key_path", cfg.GitHubApp.PrivateKeyPath, "download the App's private key to that path"},
		{"autoscaler.connector_config.key_path", cfg.Autoscaler.ConnectorConfig.KeyPath, "point it at the SSH private key the guest image trusts"},
	} {
		if f.path == "" {
			continue
		}
		if info, err := os.Stat(f.path); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w: %s", f.key, err, f.next))
		} else if info.IsDir() {
			errs = append(errs, fmt.Errorf("%s: %s is a directory: %s", f.key, f.path, f.next))
		}
	}
	return errors.Join(errs...)
}

func (d *daemon) checkOne(ctx context.Context, cfg config.ScaleSet, out io.Writer) error {
	if err := d.checkLocal(cfg, out); err != nil {
		return err
	}
	api, err := d.deps.newAPI(cfg)
	if err != nil {
		return err
	}
	set, err := github.LookupScaleSet(ctx, api, cfg.Name, cfg.Labels)
	switch {
	case errors.Is(err, github.ErrLabelDrift), errors.Is(err, github.ErrUpdateEnabled):
		return err
	case err != nil:
		return fmt.Errorf("%w: check client_id, installation_id and the private key, and that the App is installed on %s with Administration read and write", err, cfg.URL)
	case set == nil:
		_, _ = fmt.Fprintf(out, "%s: authenticated; the scale set will be created at the first run\n", cfg.Name)
	default:
		_, _ = fmt.Fprintf(out, "%s: authenticated; scale set %d exists with the configured labels\n", cfg.Name, set.ID)
	}
	return nil
}

// sigName names a signal as the README and the unit do.
func sigName(sig os.Signal) string {
	switch sig {
	case syscall.SIGQUIT:
		return "SIGQUIT"
	case syscall.SIGUSR1:
		return "SIGUSR1"
	}
	return sig.String()
}

// release ends a handoff: the listeners stop and the plugins finish deleting
// the VMs of the removed idle runners, then the process may exit with the
// fleets untouched, so busy VMs and their runners keep running for the next
// process to adopt. A fleet that is slow to delete is given up on at
// shutdown_timeout.
func (d *daemon) release(units []*unit, stopListening context.CancelFunc) {
	stopListening()
	ctx, cancel := context.WithTimeout(context.Background(), d.cfg.ShutdownDuration())
	defer cancel()
	for _, u := range units {
		select {
		case <-u.listened:
		case <-ctx.Done():
			d.log.Warn("leaving with listeners still running", "error", ctx.Err())
			return
		}
	}
	for _, u := range units {
		if err := u.fleet.WaitDeleted(ctx); err != nil {
			u.log.Warn("leaving with VMs still being deleted", "error", err)
			return
		}
	}
}
