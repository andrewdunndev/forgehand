package runner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"gitlab.com/gitlab-org/fleeting/fleeting/connector"

	"gitlab.com/dunn.dev/forgehand/internal/config"
	"gitlab.com/dunn.dev/forgehand/internal/fleettest"
	"gitlab.com/dunn.dev/forgehand/internal/githubtest"
)

// shellGuest serves sessions by running the scripts with the local sh against
// a runner directory holding a scripted Runner.Listener.
type shellGuest struct {
	dir  string
	path string
	env  []string // added to PATH; nil passes the test's own environment on
}

func newShellGuest(t *testing.T, listener string) *shellGuest {
	t.Helper()
	g := &shellGuest{dir: filepath.Join(t.TempDir(), "actions-runner"), path: os.Getenv("PATH")}
	if err := os.MkdirAll(filepath.Join(g.dir, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	g.write(t, filepath.Join("bin", "Runner.Listener"), "#!/bin/sh\n"+listener)
	t.Cleanup(func() { g.wantNothingRunning(t) })

	if _, err := exec.LookPath("setsid"); err != nil {
		perl, err := exec.LookPath("perl")
		if err != nil {
			t.Skip("neither setsid nor perl to stand in for it")
		}
		shim := t.TempDir()
		body := fmt.Sprintf("#!%s\nuse POSIX; POSIX::setsid(); exec @ARGV;\n", perl)
		if err := os.WriteFile(filepath.Join(shim, "setsid"), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
		g.path = shim + string(os.PathListSeparator) + g.path
	}
	return g
}

func (g *shellGuest) write(t *testing.T, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(g.dir, name), []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
}

func (g *shellGuest) read(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(g.dir, name))
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

// wantNothingRunning fails if any process of the runner's session outlives the
// listener.
func (g *shellGuest) wantNothingRunning(t *testing.T) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(g.dir, "runner.pid"))
	if err != nil {
		return
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if errors.Is(syscall.Kill(-pid, 0), syscall.ESRCH) {
			return
		}
	}
	t.Error("processes of the runner's session are still running")
	_ = syscall.Kill(-pid, syscall.SIGKILL)
}

func (g *shellGuest) serve(_ int, ctx context.Context, opts connector.RunOptions) error {
	cmd := exec.CommandContext(ctx, "sh", "-c", opts.Command)
	env := g.env
	if env == nil {
		env = os.Environ()
	}
	cmd.Env = append(slices.Clone(env), "PATH="+g.path)
	cmd.Stdin, cmd.Stdout = opts.Stdin, opts.Stdout
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 500 * time.Millisecond
	err := cmd.Run()
	var ee *exec.ExitError
	if errors.As(err, &ee) && ee.Exited() {
		return &exitErr{code: ee.ExitCode()}
	}
	if err != nil {
		return errors.New(err.Error())
	}
	return nil
}

const listenerSource = `echo "$@" > args
echo "$ACTIONS_RUNNER_INPUT_JITCONFIG" > seen
echo "$ACTIONS_RUNNER_RETURN_VERSION_DEPRECATED_EXIT_CODE" > deprecated
echo "2026-10-28 12:00:00Z: Listening for Jobs"
sleep %s
echo "2026-10-28 12:00:01Z: Running job: build"
sleep %s
exit %d
`

func runShell(t *testing.T, g *shellGuest, hl *hookLog) (int, error) {
	t.Helper()
	useTarget(t, g.serve)
	return run(t, shellRunner(g), hl)
}

func shellRunner(g *shellGuest) *Runner {
	r := newRunner(githubtest.NewFake())
	r.dir = g.dir
	r.lostWindow = 5 * time.Second
	r.pollInterval = 50 * time.Millisecond
	return r
}

// guardedRunner has a guard that acts within a second.
func guardedRunner(g *shellGuest) *Runner {
	r := shellRunner(g)
	r.guardAfter = 800 * time.Millisecond
	r.killGrace = 800 * time.Millisecond
	return r
}

func TestScriptsStartTheListenerOnceWithTheBlobInItsEnvironment(t *testing.T) {
	g := newShellGuest(t, fmt.Sprintf(listenerSource, "0.2", "0.2", 0))
	hl := &hookLog{}
	code, err := runShell(t, g, hl)
	if code != 0 || err != nil {
		t.Fatalf("= %d, %v; want 0, nil", code, err)
	}
	if got := strings.Join(hl.list(), ","); got != "listening,running" {
		t.Errorf("hooks = %s", got)
	}
	if got := g.read(t, "args"); got != "run --once" {
		t.Errorf("listener args = %q", got)
	}
	if got := g.read(t, "seen"); got != "jit-vm-1" {
		t.Errorf("listener saw jit config %q", got)
	}
	if got := g.read(t, "deprecated"); got != "1" {
		t.Errorf("deprecated-exit env = %q", got)
	}
}

// A tail that follows slowly (polling, busybox, inotify exhausted) must not
// cost the markers of a runner that exits soon after printing them.
func TestScriptsDeliverEveryMarkerWhateverTailFollowDoes(t *testing.T) {
	g := newShellGuest(t, fmt.Sprintf(listenerSource, "0.2", "0.2", 0))
	realTail, err := exec.LookPath("tail")
	if err != nil {
		t.Fatal(err)
	}
	shim := t.TempDir()
	body := fmt.Sprintf("#!/bin/sh\ncase \" $* \" in *\" -f \"*) exec sleep 30;; esac\nexec %s \"$@\"\n", realTail)
	if err := os.WriteFile(filepath.Join(shim, "tail"), []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	g.path = shim + string(os.PathListSeparator) + g.path
	hl := &hookLog{}
	if code, err := runShell(t, g, hl); code != 0 || err != nil {
		t.Fatalf("= %d, %v; want 0, nil", code, err)
	}
	if got := strings.Join(hl.list(), ","); got != "listening,running" {
		t.Errorf("hooks = %s", got)
	}
}

func TestScriptsReportTheListenerExitCode(t *testing.T) {
	g := newShellGuest(t, fmt.Sprintf(listenerSource, "0.1", "0.1", 7))
	code, err := runShell(t, g, &hookLog{})
	if code != 7 || err != nil {
		t.Errorf("= %d, %v; want 7, nil", code, err)
	}
}

func TestScriptsLetTheListenerOutliveADroppedSession(t *testing.T) {
	g := newShellGuest(t, fmt.Sprintf(listenerSource, "0.2", "1", 3))
	hl := &hookLog{}
	tg := useTarget(t, func(n int, ctx context.Context, opts connector.RunOptions) error {
		if n == 1 {
			ctx, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
			defer cancel()
			if err := g.serve(n, ctx, opts); err != nil {
				return err
			}
		}
		return g.serve(n, ctx, opts)
	})
	code, err := run(t, shellRunner(g), hl)
	if code != 3 || err != nil {
		t.Fatalf("= %d, %v; want 3, nil", code, err)
	}
	if n := len(tg.all()); n != 3 {
		t.Errorf("sessions = %d, want start, probe, follow", n)
	}
	if got := strings.Join(hl.list(), ","); !strings.HasSuffix(got, "running") {
		t.Errorf("hooks = %s", got)
	}
	if got := g.read(t, "runner.exit"); got != "3" {
		t.Errorf("runner.exit = %q", got)
	}
}

const idleLoop = `while :; do sleep 0.05; done
`

func TestGuardStopsAListenerThatStartsNoJob(t *testing.T) {
	const stopped = "no job started within 800ms"
	for _, tc := range []struct {
		name, listener string
		code           int
		log            string
	}{
		{"listening", "trap 'exit 9' TERM\necho 'Listening for Jobs'\n" + idleLoop, 9, stopped},
		{"never listened", "trap 'exit 9' TERM\n" + idleLoop, 9, stopped},
		{"slow to stop", "trap 'sleep 0.2; exit 9' TERM\n" + idleLoop, 9, stopped},
		{"ignores SIGTERM", "trap '' TERM\n" + idleLoop, 255, "ignored SIGTERM"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newShellGuest(t, tc.listener)
			useTarget(t, g.serve)
			r := guardedRunner(g)
			start := time.Now()
			code, err := run(t, r, &hookLog{})
			if code != tc.code || err != nil {
				t.Errorf("= %d, %v; want %d, nil", code, err, tc.code)
			}
			if d := time.Since(start); d < r.guardAfter {
				t.Errorf("stopped after %s, before the guard was due", d)
			}
			if got := g.read(t, "runner.log"); !strings.Contains(got, tc.log) {
				t.Errorf("runner.log = %q, want it to say %q", got, tc.log)
			}
			if code, err := attach(t, r, &hookLog{}); code != tc.code || err != nil {
				t.Errorf("attach = %d, %v; want %d, nil", code, err, tc.code)
			}
		})
	}
}

func TestGuardNeedsNoDaemon(t *testing.T) {
	g := newShellGuest(t, "trap 'exit 9' TERM\necho 'Listening for Jobs'\n"+idleLoop)
	useTarget(t, g.serve)
	r := guardedRunner(g)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, err := r.Run(ctx, &fleettest.FakeInstance{ID: "vm-1"}, "vm-1", (&hookLog{}).hooks()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want the daemon gone while the listener is idle", err)
	}
	g.wantNothingRunning(t)
	if got := g.read(t, "runner.exit"); got != "9" {
		t.Errorf("runner.exit = %q, want 9", got)
	}
}

func TestGuardNeverSignalsAListenerThatStartedAJob(t *testing.T) {
	for _, tc := range []struct{ name, job string }{
		{"marker written in pieces", "printf 'Runn'; sleep 0.1; printf 'ing job: build'"},
		{"binary noise before the marker", `printf '\377\376\001 noise\nRunning job: build\n'`},
		{"job output after the marker", "echo 'Running job: build'; i=0; while [ $i -lt 5000 ]; do echo \"line $i of the job's own output\"; i=$((i + 1)); done"},
		{"log truncated by the job", "echo 'Running job: build'; sleep 0.4; : > runner.log"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newShellGuest(t, "trap 'exit 9' TERM\necho 'Listening for Jobs'\n"+tc.job+"\nsleep 1.5\nexit 3\n")
			useTarget(t, g.serve)
			if code, err := run(t, guardedRunner(g), &hookLog{}); code != 3 || err != nil {
				t.Errorf("= %d, %v; want the job's own 3, nil", code, err)
			}
		})
	}
}

func TestGuardWaitsForTheDaemonsTimeoutsFirst(t *testing.T) {
	r := New(config.Runner{
		ListenTimeout: config.Duration(3 * time.Minute),
		IdleTimeout:   config.Duration(7 * time.Minute),
	}, false, githubtest.NewFake(), 1, nil)
	if want := 15 * time.Minute; r.guardAfter != want {
		t.Errorf("guard after %s, want %s: both timeouts and the margin", r.guardAfter, want)
	}
	if r.killGrace <= 30*time.Second {
		t.Errorf("kill grace %s does not outlast the listener's own 30s shutdown", r.killGrace)
	}
}

func TestGuardLeavesWithAListenerThatTookNoJob(t *testing.T) {
	g := newShellGuest(t, "exit 7\n")
	if code, err := runShell(t, g, &hookLog{}); code != 7 || err != nil {
		t.Errorf("= %d, %v; want 7, nil", code, err)
	}
	g.wantNothingRunning(t)
}

// A job can delete the log. dash ends a script whose arithmetic is empty, which
// would pass for the runner's own exit code.
func TestScriptsReportTheExitCodeWhenTheJobDeletesTheLog(t *testing.T) {
	g := newShellGuest(t, fmt.Sprintf(listenerSource, "0.1", "0.1; rm runner.log; sleep 0.5", 7))
	if dash, err := exec.LookPath("dash"); err == nil {
		shim := t.TempDir()
		if err := os.Symlink(dash, filepath.Join(shim, "sh")); err != nil {
			t.Fatal(err)
		}
		// serve finds sh through this process's own PATH.
		t.Setenv("PATH", shim+string(os.PathListSeparator)+os.Getenv("PATH"))
	}
	if code, err := runShell(t, g, &hookLog{}); code != 7 || err != nil {
		t.Errorf("= %d, %v; want 7, nil", code, err)
	}
}
