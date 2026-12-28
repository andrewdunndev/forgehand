package fleet

import (
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/prometheus/client_golang/prometheus"
)

// refusalExpiry ends Refused when creates stop being tried at all, as when the
// plugin hangs or cannot list its VMs. That is not a full host.
const refusalExpiry = 5 * time.Minute

// Wait follows one scale set's jobs while the plugin refuses to create VMs for
// them. It logs each wait once, in place of the lines the autoscaler library
// repeats at every try.
type Wait struct {
	// Refused is 1 while jobs wait and creates are refused.
	Refused prometheus.Gauge
	// Seconds counts the time Refused was 1.
	Seconds prometheus.Counter

	log hclog.Logger

	mu      sync.Mutex
	jobs    int
	since   time.Time // the wait's first refusal, zero without a wait
	refused time.Time // the last refusal, zero once Refused is 0
	counted time.Time // up to when Seconds has counted
	cause   string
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

// increased takes the plugin's answer to a request for VMs. A failure for
// another reason clears Refused but does not end the wait. A nil Wait ignores
// it.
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
	case isRefusal(err) && w.jobs > 0:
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

// repeats reports whether a line of the library only repeats a refusal. The
// library logs a try's failure after increased has taken it, so one that is not
// a refusal is never dropped.
func (w *Wait) repeats(msg string) bool {
	switch msg {
	case "increasing instances", "increasing instances response", "increasing instances failure", "increase update", "required scaling change":
	default:
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.refused.IsZero()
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

// waitLogger drops the library's lines that repeat a refusal.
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
