package fleet

import (
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/prometheus/client_golang/prometheus"
)

// refusalExpiry ends Refused when creates stop being tried at all, as when the
// plugin hangs or cannot list its VMs. That is not a full host.
const refusalExpiry = 5 * time.Minute

// After a fault, creates pause for createRetryMin, which doubles up to RetryMax.
const (
	createRetryMin = 5 * time.Second
	// RetryMax is the longest pause between two tries of what failed for a
	// reason that can go away by itself.
	RetryMax = time.Minute
)

// Wait follows one scale set while the plugin creates no VMs for it, either
// because it refuses to or because of a fault, which is any other failure. It
// logs each of them once, in place of the lines the autoscaler library repeats
// at every try, and holds creates for a while after a fault.
type Wait struct {
	// Refused is 1 while jobs wait and creates are refused.
	Refused prometheus.Gauge
	// Seconds counts the time Refused was 1.
	Seconds prometheus.Counter
	// Changed, when set, runs on its own goroutine each time Faulty changes.
	Changed func()

	log hclog.Logger

	mu      sync.Mutex
	jobs    int
	since   time.Time // the wait's first refusal, zero without a wait
	refused time.Time // the last refusal, zero once Refused is 0
	counted time.Time // up to when Seconds has counted
	cause   string

	faulty     time.Time // the first fault since a VM was created, else zero
	faultCause string
	fault      error         // the last fault
	pause      time.Duration // zero unless the plugin's last answer was a fault
	heldUntil  time.Time
}

// NewWait leaves it to the caller to register Refused and Seconds.
func NewWait(log hclog.Logger, scaleset string) *Wait {
	labels := prometheus.Labels{"scaleset": scaleset}
	return &Wait{
		log: log,
		Refused: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "forgehand_admission_refused",
			Help:        "1 while jobs wait and the plugin's admission check refuses to create VMs, else 0",
			ConstLabels: labels,
		}),
		Seconds: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "forgehand_admission_refused_seconds_total",
			Help:        "Seconds in which jobs waited while the plugin's admission check refused to create VMs",
			ConstLabels: labels,
		}),
	}
}

// Jobs tells how many jobs wait for a runner. It has to be called every few
// seconds for Seconds to advance; with 0 the wait is over.
func (w *Wait) Jobs(n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.count()
	w.jobs = n
	if n == 0 {
		w.since = time.Time{}
	}
	if n == 0 || time.Since(w.refused) >= refusalExpiry {
		w.clear()
	}
}

// Faulty reports whether a fault keeps the plugin from creating VMs. Only a
// created VM ends that: a refusal does not show that the fault is gone.
func (w *Wait) Faulty() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.faulty.IsZero()
}

// held returns the last fault while creates pause after it, else nil.
func (w *Wait) held() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.pause == 0 || !time.Now().Before(w.heldUntil) {
		return nil
	}
	return w.fault
}

// increased takes the plugin's answer to a request for VMs. A fault clears
// Refused but does not end the wait. A nil Wait ignores it.
func (w *Wait) increased(created int, err error) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.count()
	switch {
	case created > 0:
		if !w.since.IsZero() {
			w.log.Info("VM created after creates were refused", "waited", time.Since(w.since).Round(time.Second))
		}
		w.since = time.Time{}
		w.clear()
		w.recovered()
	case isRefusal(err):
		w.pause = 0
		if w.jobs == 0 {
			w.clear()
			return
		}
		cause, key := refusalCause(err)
		if w.since.IsZero() {
			w.since = time.Now()
			w.log.Warn("jobs wait: the plugin refuses to create a VM", "cause", cause)
		} else if key != w.cause {
			w.log.Warn("jobs still wait: the plugin refuses to create a VM for another reason", "cause", cause)
		}
		w.cause = key
		w.refused = time.Now()
		w.Refused.Set(1)
	case err != nil:
		w.clear()
		w.failed(err)
	}
}

func (w *Wait) failed(err error) {
	key := faultKey(err)
	if w.faulty.IsZero() {
		w.faulty = time.Now()
		w.log.Error("scale set cannot create VMs: trying it again", "at_least_every", RetryMax, "error", err)
		w.changed()
	} else if key != w.faultCause {
		w.log.Error("scale set still cannot create VMs, for another reason", "error", err)
	}
	w.faultCause, w.fault = key, err
	w.pause = min(max(w.pause*2, createRetryMin), RetryMax)
	w.heldUntil = time.Now().Add(w.pause)
}

func (w *Wait) recovered() {
	w.pause = 0
	if w.faulty.IsZero() {
		return
	}
	w.log.Info("VM created after earlier failures", "after", time.Since(w.faulty).Round(time.Second))
	w.faulty = time.Time{}
	w.changed()
}

func (w *Wait) changed() {
	if w.Changed != nil {
		go w.Changed()
	}
}

func (w *Wait) clear() {
	w.refused = time.Time{}
	w.Refused.Set(0)
}

func (w *Wait) count() {
	now := time.Now()
	if !w.refused.IsZero() {
		w.Seconds.Add(now.Sub(w.counted).Seconds())
	}
	w.counted = now
}

// repeats reports whether a line of the library only repeats a refusal or a
// fault. The library logs a try's failure after increased has taken it.
func (w *Wait) repeats(msg string) bool {
	switch msg {
	case "increasing instances", "increasing instances response", "increasing instances failure", "increase update", "required scaling change":
	default:
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.refused.IsZero() || w.pause > 0
}

// isRefusal looks at the first line only. The plugin stops at a refusal, so
// failures of other kinds in the same request come on the lines before it.
func isRefusal(err error) bool {
	if err == nil {
		return false
	}
	first, _, _ := strings.Cut(err.Error(), "\n")
	return strings.Contains(first, admissionRefused)
}

var (
	refusedVM = regexp.MustCompile(`^` + admissionRefused + ` for (\S+):`)
	number    = regexp.MustCompile(`\d[\d.,]*`)
	// numbered is a word with a digit in it: a number, a device address or the
	// name of a VM, whose random part has one but for rare exceptions.
	numbered   = regexp.MustCompile(`[\w.:-]*\d[\w.:-]*`)
	holdPrefix = regexp.MustCompile(createsHeld + ` \S+ after a refusal: `)
)

// refusalCause returns the refusal without the hold before it, and a key that
// stays equal while only the VM's name and numbers change.
func refusalCause(err error) (cause, key string) {
	cause = err.Error()
	cause = cause[strings.Index(cause, admissionRefused):]
	key = cause
	if m := refusedVM.FindStringSubmatch(cause); m != nil {
		key = strings.ReplaceAll(key, m[1], "")
	}
	return cause, number.ReplaceAllString(key, "N")
}

// faultKey stays equal while only numbers and names of VMs change, and the
// count of VMs in one request, each of which fails on a line of its own.
func faultKey(err error) string {
	key := numbered.ReplaceAllString(holdPrefix.ReplaceAllString(err.Error(), ""), "N")
	lines := strings.Split(key, "\n")
	slices.Sort(lines)
	return strings.Join(slices.Compact(lines), "\n")
}

// waitLogger drops the library's lines that repeat a refusal or a fault.
type waitLogger struct {
	hclog.Logger
	w *Wait
}

func (l waitLogger) With(args ...any) hclog.Logger { return waitLogger{l.Logger.With(args...), l.w} }

func (l waitLogger) Named(name string) hclog.Logger { return waitLogger{l.Logger.Named(name), l.w} }

func (l waitLogger) Info(msg string, args ...any) {
	if !l.w.repeats(msg) {
		l.Logger.Info(msg, args...)
	}
}

func (l waitLogger) Error(msg string, args ...any) {
	if !l.w.repeats(msg) {
		l.Logger.Error(msg, args...)
	}
}
