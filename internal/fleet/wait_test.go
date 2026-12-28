package fleet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/prometheus/client_golang/prometheus"
	"gitlab.com/gitlab-org/fleeting/fleeting/plugin/fleeting-plugin-dummy"
	"gitlab.com/gitlab-org/fleeting/fleeting/provider"
)

const noRoom = "rpc error: code = Unknown desc = admission refused for job-%02x: not enough memory: the host has %d MiB available"

func refusedFor(try int) error { return fmt.Errorf(noRoom, 160+try, 900+7*try) }

func heldFor(seconds int) error {
	msg := strings.TrimPrefix(refusedFor(0).Error(), "rpc error: code = Unknown desc = ")
	return fmt.Errorf("rpc error: code = Unknown desc = creates held for %ds after a refusal: %s", seconds, msg)
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type waitRig struct {
	*Wait
	t   *testing.T
	out *lockedBuffer
	reg *prometheus.Registry
}

func newWaitRig(t *testing.T) *waitRig {
	out := &lockedBuffer{}
	w := NewWait(hclog.New(&hclog.LoggerOptions{Output: out}), "set")
	reg := prometheus.NewRegistry()
	reg.MustRegister(w.Refused, w.Seconds)
	return &waitRig{Wait: w, t: t, out: out, reg: reg}
}

func (r *waitRig) wantRefused(when string, want float64) {
	r.t.Helper()
	if got := metric(r.t, r.reg, "forgehand_admission_refused", map[string]string{"scaleset": "set"}); got != want {
		r.t.Errorf("forgehand_admission_refused = %v %s, want %v", got, when, want)
	}
}

func (r *waitRig) wantLogged(line string, want int) {
	r.t.Helper()
	if got := strings.Count(r.out.String(), line); got != want {
		r.t.Errorf("%q logged %d times, want %d:\n%s", line, got, want, r.out)
	}
}

const (
	refusedLine = "jobs wait: the plugin refuses to create a VM"
	changedLine = "for another reason"
	createdLine = "VM created after creates were refused"
)

func TestAWaitIsLoggedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newWaitRig(t)
		r.wantRefused("before any create", 0)
		r.Jobs(1)
		for try := range 3 {
			r.increased(0, refusedFor(try))
			time.Sleep(10 * time.Second)
			r.increased(0, heldFor(5-try))
			time.Sleep(10 * time.Second)
		}
		r.wantRefused("while creates are refused", 1)
		r.wantLogged(refusedLine, 1)
		r.wantLogged(changedLine, 0)

		other := errors.New("admission refused for job-ff: admit_command: exit status 1 (disk nearly full)")
		r.increased(0, other)
		r.increased(0, other)
		r.wantLogged(changedLine, 1)

		r.increased(1, nil)
		r.wantRefused("after a create", 0)
		r.wantLogged(createdLine+": waited=1m0s", 1)
		r.increased(1, nil)
		r.wantLogged(createdLine, 1)
		if got := metric(t, r.reg, "forgehand_admission_refused_seconds_total", nil); got != 60 {
			t.Errorf("refused seconds = %v, want 60", got)
		}
	})
}

func TestTheVMsNameInTheCauseIsNotAChange(t *testing.T) {
	r := newWaitRig(t)
	r.Jobs(1)
	r.increased(0, errors.New("admission refused for job-ab: admit_command: exit status 1 (no room for job-ab)"))
	r.increased(0, errors.New("admission refused for job-cd: admit_command: exit status 1 (no room for job-cd)"))
	r.wantLogged(changedLine, 0)
}

func TestAWaitEndsWhenNoJobWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newWaitRig(t)
		r.increased(0, refusedFor(0))
		r.wantRefused("with no job waiting", 0)

		r.Jobs(1)
		r.increased(0, refusedFor(0))
		time.Sleep(30 * time.Second)
		r.Jobs(0)
		r.wantRefused("with no job waiting", 0)
		time.Sleep(time.Hour)
		r.increased(1, nil)
		r.wantLogged(createdLine, 0)
		if got := metric(t, r.reg, "forgehand_admission_refused_seconds_total", nil); got != 30 {
			t.Errorf("refused seconds = %v, want 30", got)
		}

		r.Jobs(1)
		r.increased(0, refusedFor(0))
		r.wantLogged(refusedLine, 2)
	})
}

func TestAnotherFailureIsNotAFullHost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, msg := range []string{
			"lock timed out",
			"creates held for 12s after a refusal: lock timed out",
			"cloning volume: input/output error\nadmission refused for job-ab: no room",
		} {
			r := newWaitRig(t)
			r.Jobs(1)
			r.increased(0, refusedFor(0))
			time.Sleep(time.Minute)
			r.increased(0, errors.New(msg))
			r.wantRefused("after "+msg, 0)
			time.Sleep(time.Minute)
			r.increased(1, nil)
			r.wantLogged(createdLine+": waited=2m0s", 1)
		}
	})
}

func TestRefusedExpiresWhenCreatesStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newWaitRig(t)
		r.Jobs(1)
		r.increased(0, refusedFor(0))
		time.Sleep(refusalExpiry - time.Second)
		r.Jobs(1)
		r.wantRefused("shortly after a refusal", 1)
		time.Sleep(time.Second)
		r.Jobs(1)
		r.wantRefused("long after the last refusal", 0)
	})
}

// scriptedGroup answers Increase with err until it is nil.
type scriptedGroup struct {
	provider.InstanceGroup
	mu    sync.Mutex
	err   error
	tries int
}

func (g *scriptedGroup) set(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.err, g.tries = err, 0
}

func (g *scriptedGroup) tried(n int) func() bool {
	return func() bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.tries >= n
	}
}

func (g *scriptedGroup) Increase(ctx context.Context, n int) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.tries++
	if g.err != nil {
		return 0, g.err
	}
	return g.InstanceGroup.Increase(ctx, n)
}

func TestTheLibraryDoesNotRepeatARefusal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newWaitRig(t)
		group := &scriptedGroup{InstanceGroup: &dummy.InstanceGroup{MaxSize: 4}}
		group.set(errors.New("lock timed out"))
		log := hclog.New(&hclog.LoggerOptions{Output: r.out})
		f := newFleet(t, group, Options{Logger: log, Wait: r.Wait})
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		r.Jobs(1)
		got := make(chan error, 1)
		go func() {
			_, err := f.Acquire(ctx, "a")
			got <- err
		}()

		eventually(t, "failures of another kind", group.tried(3))
		synctest.Wait()
		for _, line := range []string{"increasing instances: ", "increasing instances response", "increasing instances failure"} {
			if n := strings.Count(r.out.String(), line); n < 3 {
				t.Errorf("%q logged %d times with no wait on, want one per try", line, n)
			}
		}

		group.set(refusedFor(0))
		eventually(t, "the first refusal", group.tried(1))
		synctest.Wait()
		before := r.out.String()
		eventually(t, "more refusals", group.tried(10))
		synctest.Wait()
		if after := r.out.String(); after != before {
			t.Errorf("logged during the wait:\n%s", strings.TrimPrefix(after, before))
		}
		r.wantLogged(refusedLine, 1)
		r.wantLogged(`err="rpc error: code = Unknown desc = admission refused`, 0)

		group.set(errors.New("disk I/O error"))
		eventually(t, "another failure", group.tried(1))
		synctest.Wait()
		if !strings.Contains(r.out.String(), `err="disk I/O error"`) {
			t.Error("a failure that is not a refusal was dropped")
		}

		group.set(refusedFor(0))
		eventually(t, "the last refusal", group.tried(1))
		group.set(nil)
		if err := <-got; err != nil {
			t.Fatal(err)
		}
		r.wantLogged(createdLine, 1)
		r.wantLogged("increase update", 1)
		f.Release("a")
	})
}

func TestTheScalingLineIsDroppedOnlyDuringAWait(t *testing.T) {
	r := newWaitRig(t)
	log := waitLogger{hclog.New(&hclog.LoggerOptions{Output: r.out}), r.Wait}.Named("taskscaler").With("group", "g")
	r.Jobs(1)
	log.Info("required scaling change")
	r.increased(0, refusedFor(0))
	log.Info("required scaling change")
	r.wantLogged("required scaling change", 1)
	log.Info("instance update")
	r.wantLogged("instance update", 1)
}
