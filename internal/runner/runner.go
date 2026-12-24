// Package runner starts a just-in-time actions runner on a guest over SSH and
// follows it until it exits.
package runner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/actions/scaleset"
	"github.com/hashicorp/go-hclog"
	"gitlab.com/gitlab-org/fleeting/fleeting/connector"

	"gitlab.com/dunn.dev/forgehand/internal/config"
	"gitlab.com/dunn.dev/forgehand/internal/fleet"
	"gitlab.com/dunn.dev/forgehand/internal/scaler"
)

// The lines of the runner's output that forgehand acts on.
const (
	MarkerListening = "Listening for Jobs"
	MarkerRunning   = "Running job:"
)

const (
	lostWindow   = 5 * time.Minute
	pollInterval = 5 * time.Second
	diagLimit    = 16 << 10
	lineLimit    = 64 << 10

	// guardMargin leaves the daemon time to act on its own timeouts first.
	guardMargin = 5 * time.Minute
	// killGrace is longer than the 30s the listener allows itself after SIGTERM.
	killGrace = time.Minute
	guardTick = 200 * time.Millisecond
)

// JIT is the part of GitHub's API that mints a runner configuration.
type JIT interface {
	GenerateJitRunnerConfig(ctx context.Context, name string, scaleSetID int) (*scaleset.RunnerScaleSetJitRunnerConfig, error)
}

var _ scaler.Runner = (*Runner)(nil)

// Runner implements scaler.Runner over fleeting's connector.
type Runner struct {
	dir      string
	setID    int
	external bool
	jit      JIT
	log      hclog.Logger

	lostWindow   time.Duration
	pollInterval time.Duration
	guardAfter   time.Duration
	killGrace    time.Duration
}

// GuardAfter is how long after its start a runner that has started no job is
// stopped by the guest itself.
func GuardAfter(cfg config.Runner) time.Duration {
	return time.Duration(cfg.ListenTimeout) + time.Duration(cfg.IdleTimeout) + guardMargin
}

func New(cfg config.Runner, useExternalAddr bool, jit JIT, scaleSetID int, log hclog.Logger) *Runner {
	if log == nil {
		log = hclog.NewNullLogger()
	}
	return &Runner{
		dir:          cfg.Dir,
		setID:        scaleSetID,
		external:     useExternalAddr,
		jit:          jit,
		log:          log,
		lostWindow:   lostWindow,
		pollInterval: pollInterval,
		guardAfter:   GuardAfter(cfg),
		killGrace:    killGrace,
	}
}

// Run mints the JIT config for name, writes it to the guest on stdin, starts
// the runner there and returns its exit code. A session that drops while the
// runner lives is redialled and the runner re-attached; ErrLost is returned
// when the guest stays unreachable for the lost window.
func (r *Runner) Run(ctx context.Context, inst fleet.Instance, name string, hooks scaler.Hooks) (int, error) {
	jit, err := r.jit.GenerateJitRunnerConfig(ctx, name, r.setID)
	if err != nil {
		return 0, fmt.Errorf("generating the JIT config: %w", err)
	}

	return r.follow(ctx, inst, name, hooks, startScript(r.dir, r.guardAfter, r.killGrace), strings.NewReader(jit.EncodedJITConfig+"\n"))
}

// Attach follows a runner an earlier daemon run started on inst, from the
// start of its log, and returns as Run does. A runner that was never started
// is an error, and ErrLost is returned when the guest stays unreachable for
// the lost window.
func (r *Runner) Attach(ctx context.Context, inst fleet.Instance, name string, hooks scaler.Hooks) (int, error) {
	return r.follow(ctx, inst, name, hooks, "", nil)
}

// follow runs script, which starts the runner or follows one already running,
// and re-attaches through the probe whenever the session breaks. An empty
// script probes first.
func (r *Runner) follow(ctx context.Context, inst fleet.Instance, name string, hooks scaler.Hooks, script string, stdin io.Reader) (int, error) {
	for first := true; ; first = false {
		if script != "" {
			out := &lineWriter{fn: func(line string) { r.marker(line, hooks) }}
			dialed, err := r.session(ctx, inst, script, stdin, out)
			out.flush()
			if code, ok := exitStatus(err); ok {
				return code, nil
			}
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			if first && !dialed {
				return 0, err
			}
			r.log.Warn("runner session lost", "runner", name, "error", err)
		}

		state, code, err := r.probe(ctx, inst)
		switch {
		case err != nil:
			return 0, fmt.Errorf("%w: %v", scaler.ErrLost, err)
		case state == probeExited:
			return code, nil
		case state == probeNone:
			return 0, errors.New("the runner was never started in the guest")
		}
		script, stdin = followScript(r.dir), nil
	}
}

// Diag returns the tail of the runner log on inst. The runner's _diag tail
// carries HTTP and auth detail, so it is logged at Debug and never returned.
func (r *Runner) Diag(ctx context.Context, inst fleet.Instance) string {
	var out limitedBuffer
	if _, err := r.session(ctx, inst, diagScript(r.dir), nil, &out); err != nil {
		return fmt.Sprintf("diagnostics unavailable: %v", err)
	}
	if r.log.IsDebug() {
		var detail limitedBuffer
		if _, err := r.session(ctx, inst, detailScript(r.dir), nil, &detail); err == nil {
			r.log.Debug("runner _diag tail", "detail", detail.String())
		}
	}
	return out.String()
}

func (r *Runner) marker(line string, hooks scaler.Hooks) {
	r.log.Debug("runner", "line", line)
	switch {
	case strings.Contains(line, MarkerListening):
		hooks.Listening()
	case strings.Contains(line, MarkerRunning):
		hooks.RunningJob()
	}
}

// session runs script on inst. dialed reports whether the SSH session came up.
func (r *Runner) session(ctx context.Context, inst fleet.Instance, script string, stdin io.Reader, stdout io.Writer) (dialed bool, err error) {
	info, err := inst.InstanceConnectInfo(ctx)
	if err != nil {
		return false, fmt.Errorf("connect info: %w", err)
	}
	client, err := connector.Dial(ctx, info, connector.DialOptions{UseExternalAddr: r.external})
	if err != nil {
		return false, err
	}
	defer func() { _ = client.Close() }()
	return true, client.Run(ctx, connector.RunOptions{Command: script, Stdin: stdin, Stdout: stdout})
}

type probeState int

const (
	probeAlive probeState = iota
	probeExited
	probeNone
)

// probe asks the guest whether the runner is still alive, redialling until the
// lost window ends.
func (r *Runner) probe(ctx context.Context, inst fleet.Instance) (probeState, int, error) {
	pctx, cancel := context.WithTimeout(ctx, r.lostWindow)
	defer cancel()
	for {
		var out limitedBuffer
		_, err := r.session(pctx, inst, probeScript(r.dir), nil, &out)
		if err == nil {
			return parseProbe(out.String())
		}
		select {
		case <-pctx.Done():
			return 0, 0, fmt.Errorf("guest unreachable for %s: %w", r.lostWindow, err)
		case <-time.After(r.pollInterval):
		}
	}
}

func parseProbe(out string) (probeState, int, error) {
	f := strings.Fields(out)
	switch {
	case len(f) == 1 && f[0] == "alive":
		return probeAlive, 0, nil
	case len(f) == 1 && f[0] == "none":
		return probeNone, 0, nil
	case len(f) == 2 && f[0] == "exited":
		if code, err := strconv.Atoi(f[1]); err == nil {
			return probeExited, code, nil
		}
	}
	return 0, 0, fmt.Errorf("unexpected probe output %q", strings.TrimSpace(out))
}

// exitStatus reports the runner's exit code if err is the guest command's own
// non-zero exit. A connector error without a status means the session broke.
func exitStatus(err error) (int, bool) {
	if err == nil {
		return 0, true
	}
	var e interface{ ExitCode() int }
	if errors.As(err, &e) && e.ExitCode() != 0 {
		return e.ExitCode(), true
	}
	return 0, false
}

// startScript reads the JIT blob from stdin, starts the listener detached in
// its own session, then follows it. The blob never reaches argv or disk.
//
// A guard beside the listener stops it when no job has started by guardAfter,
// so that it cannot take one long after the daemon died. The guard leaves for
// good at the first job marker. It signals its own process group, which setsid
// made and which holds only this script until a job starts: no pid is stored,
// so none can be reused. The shell traps SIGTERM to outlive the listener and
// record its exit code. Counting ticks keeps a clock step from ending the wait.
func startScript(dir string, guardAfter, killGrace time.Duration) string {
	return fmt.Sprintf(`cd %s || exit 1
IFS= read -r ACTIONS_RUNNER_INPUT_JITCONFIG
export ACTIONS_RUNNER_INPUT_JITCONFIG
export ACTIONS_RUNNER_RETURN_VERSION_DEPRECATED_EXIT_CODE=1
rm -f runner.pid runner.exit
: > runner.log
(setsid sh -c 'echo $$ > runner.pid
trap : TERM
(trap : TERM
i=0
while [ ! -e runner.exit ]; do
  case $(cat runner.log) in *"%s"*) exit;; esac
  if [ "$i" -eq %d ]; then echo "forgehand: no job started within %s, stopping the runner"; kill -TERM 0; fi
  if [ "$i" -eq %d ]; then echo "forgehand: the runner ignored SIGTERM, killing it"; kill -KILL 0; fi
  i=$((i + 1))
  sleep %g
done) &
bin/Runner.Listener run --once
echo $? > runner.exit' > runner.log 2>&1 < /dev/null &)
`, quote(dir), MarkerRunning, guardAfter/guardTick, guardAfter, (guardAfter+killGrace)/guardTick, guardTick.Seconds()) + followBody
}

func followScript(dir string) string {
	return fmt.Sprintf("cd %s || exit 1\n", quote(dir)) + followBody
}

// followBody streams the log until the runner exits and exits with its code,
// or 255 when it died without leaving one. The log is copied by offset, not
// with tail -f, so the drain after the exit is complete however tail polls.
const followBody = `while [ ! -s runner.pid ]; do sleep 0.1; done
p=$(cat runner.pid)
off=0
drain() {
  n=$(wc -c < runner.log 2>/dev/null)
  n=$((${n:-0}))
  if [ "$n" -gt "$off" ]; then tail -c +"$((off + 1))" runner.log | head -c "$((n - off))"; off=$n; fi
}
while :; do
  fin=
  if [ -e runner.exit ] || ! kill -0 "$p" 2>/dev/null; then fin=1; fi
  drain
  [ -n "$fin" ] && break
  sleep 0.2
done
exit "$(cat runner.exit 2>/dev/null || echo 255)"
`

func probeScript(dir string) string {
	return fmt.Sprintf(`cd %s || { echo none; exit 0; }
p=$(cat runner.pid 2>/dev/null)
if [ -z "$p" ]; then echo none
elif [ -e runner.exit ]; then echo "exited $(cat runner.exit)"
elif kill -0 "$p" 2>/dev/null; then echo alive
else echo "exited 255"
fi
`, quote(dir))
}

func diagScript(dir string) string {
	return fmt.Sprintf(`cd %s || exit 1
tail -n 40 runner.log 2>/dev/null
`, quote(dir))
}

func detailScript(dir string) string {
	return fmt.Sprintf(`cd %s || exit 1
for f in $(ls -t _diag/Runner_*.log 2>/dev/null | head -n 1); do tail -n 40 "$f"; done
`, quote(dir))
}

func quote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// lineWriter calls fn once per complete line written to it. A line longer than
// lineLimit comes in pieces, so a job that writes no newline to the runner log
// cannot grow the daemon.
type lineWriter struct {
	fn  func(string)
	mu  sync.Mutex
	buf []byte
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		switch {
		case i >= 0 && i <= lineLimit:
			line := strings.TrimRight(string(w.buf[:i]), "\r")
			w.buf = w.buf[i+1:]
			w.fn(line)
		case len(w.buf) > lineLimit:
			w.fn(string(w.buf[:lineLimit]))
			w.buf = w.buf[lineLimit:]
		default:
			return len(p), nil
		}
	}
}

func (w *lineWriter) flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.buf) > 0 {
		w.fn(string(w.buf))
		w.buf = nil
	}
}

// limitedBuffer keeps the first diagLimit bytes written to it.
type limitedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if room := diagLimit - l.b.Len(); room > 0 {
		l.b.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}

func (l *limitedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}
