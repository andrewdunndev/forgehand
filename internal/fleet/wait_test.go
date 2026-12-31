package fleet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
		group.set(refusedFor(0))
		log := hclog.New(&hclog.LoggerOptions{Output: r.out})
		f := newFleet(t, group, Options{Logger: log, Wait: r.Wait})
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		got := make(chan error, 1)
		go func() {
			_, err := f.Acquire(ctx, "a")
			got <- err
		}()

		eventually(t, "refusals with no wait on", group.tried(3))
		synctest.Wait()
		for _, line := range []string{"increasing instances: ", "increasing instances response", "increasing instances failure"} {
			if n := strings.Count(r.out.String(), line); n < 3 {
				t.Errorf("%q logged %d times with no wait on, want one per try", line, n)
			}
		}

		r.Jobs(1)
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

		group.set(errors.New("disk I/O error"))
		eventually(t, "another failure", group.tried(1))
		synctest.Wait()
		r.wantLogged(`error="disk I/O error"`, 1)

		group.set(refusedFor(0))
		time.Sleep(createRetryMin)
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

const (
	faultLine        = "[ERROR] scale set cannot create VMs: trying it again: at_least_every=1m0s"
	otherFaultLine   = "[ERROR] scale set still cannot create VMs, for another reason"
	faultCreatedLine = "[INFO]  VM created after earlier failures"
)

// lostDevice is what libvirt says of a device back on its normal driver, for
// each VM asked for.
func lostDevice(vms ...string) error {
	var errs []error
	for _, vm := range vms {
		errs = append(errs, fmt.Errorf("starting domain job-%s: Unmanaged PCI device 0000:03:00.0 must be manually detached from the host", vm))
	}
	return errors.Join(errs...)
}

// everySecond asks group for a VM each second and returns after how many
// seconds the plugin was called.
func everySecond(t *testing.T, group provider.InstanceGroup, plugin *scriptedGroup, seconds int) []int {
	t.Helper()
	var at []int
	for i := range seconds {
		plugin.set(plugin.err)
		if _, err := group.Increase(context.Background(), 1); err == nil || err.Error() != plugin.err.Error() {
			t.Fatalf("Increase = %v after %ds, want %v", err, i, plugin.err)
		}
		if plugin.tries > 0 {
			at = append(at, i)
		}
		time.Sleep(time.Second)
	}
	return at
}

func TestCreatesPauseAfterAFault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newWaitRig(t)
		plugin := &scriptedGroup{InstanceGroup: &dummy.InstanceGroup{MaxSize: 4}, err: lostDevice("a1")}
		group := observedGroup{InstanceGroup: plugin, w: r.Wait}
		if got, want := everySecond(t, group, plugin, 200), []int{0, 5, 15, 35, 75, 135, 195}; !slices.Equal(got, want) {
			t.Errorf("the plugin was called after %v s, want %v", got, want)
		}

		time.Sleep(RetryMax)
		plugin.set(refusedFor(0))
		if got, want := everySecond(t, group, plugin, 3), []int{0, 1, 2}; !slices.Equal(got, want) {
			t.Errorf("the plugin was called after %v s of refusals, want %v", got, want)
		}
		plugin.set(lostDevice("a1"))
		if got, want := everySecond(t, group, plugin, 6), []int{0, 5}; !slices.Equal(got, want) {
			t.Errorf("after a refusal the plugin was called after %v s, want %v", got, want)
		}

		time.Sleep(RetryMax)
		plugin.set(nil)
		if n, err := group.Increase(context.Background(), 1); n != 1 || err != nil {
			t.Fatalf("Increase = %d, %v", n, err)
		}
		plugin.set(lostDevice("a1"))
		if got, want := everySecond(t, group, plugin, 6), []int{0, 5}; !slices.Equal(got, want) {
			t.Errorf("after a create the plugin was called after %v s, want %v", got, want)
		}
	})
}

func TestAFaultIsLoggedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newWaitRig(t)
		r.increased(0, lostDevice("a1"))
		r.increased(0, lostDevice("b2", "c3"))
		r.increased(0, refusedFor(0))
		r.increased(0, lostDevice("d4"))
		r.wantLogged(faultLine, 1)
		r.wantLogged("must be manually detached", 1)
		r.wantLogged(otherFaultLine, 0)

		r.increased(0, errors.New("lock timed out"))
		r.increased(0, errors.New("creates held for 12s after a refusal: lock timed out"))
		r.wantLogged(otherFaultLine, 1)

		// Fires ForgehandNotServing, not ForgehandHostFull.
		r.Jobs(1)
		r.increased(0, lostDevice("a1"))
		r.wantRefused("after a fault", 0)

		time.Sleep(90 * time.Second)
		r.increased(1, nil)
		r.increased(1, nil)
		r.wantLogged(faultCreatedLine+": after=1m30s", 1)
		r.wantLogged(faultCreatedLine, 1)
		r.increased(0, lostDevice("a1"))
		r.wantLogged(faultLine, 2)
	})
}

func TestOnlyACreatedVMEndsAFault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newWaitRig(t)
		var changes atomic.Int32
		r.Changed = func() {
			r.Faulty() // takes the lock that increased holds
			changes.Add(1)
		}
		want := func(when string, faulty bool, n int32) {
			t.Helper()
			synctest.Wait()
			if r.Faulty() != faulty || changes.Load() != n {
				t.Errorf("faulty = %v with %d changes %s, want %v with %d", r.Faulty(), changes.Load(), when, faulty, n)
			}
		}
		r.Jobs(1)
		r.increased(0, refusedFor(0))
		want("after a refusal", false, 0)
		r.increased(0, lostDevice("a1"))
		r.increased(0, lostDevice("b2"))
		want("after two faults", true, 1)
		r.increased(0, refusedFor(0))
		r.Jobs(0)
		want("after a refusal and the last job", true, 1)
		r.increased(1, nil)
		want("after a create", false, 2)
	})
}

func TestTheDaemonsStopIsNoFault(t *testing.T) {
	r := newWaitRig(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	group := observedGroup{InstanceGroup: increaseGroup{err: context.Canceled}, w: r.Wait}
	_, _ = group.Increase(ctx, 1)
	if r.held() != nil || r.Faulty() || r.out.String() != "" {
		t.Errorf("held = %v, faulty = %v, logged %q, want nothing", r.held(), r.Faulty(), r.out)
	}
}

func TestTheLibraryDoesNotRepeatAFault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newWaitRig(t)
		group := &scriptedGroup{InstanceGroup: &dummy.InstanceGroup{MaxSize: 4}}
		group.set(lostDevice("a1"))
		// No Jobs call, as for the demand of idle_count.
		f := newFleet(t, group, Options{Logger: hclog.New(&hclog.LoggerOptions{Output: r.out}), Wait: r.Wait})
		got := make(chan error, 1)
		go func() {
			_, err := f.Acquire(context.Background(), "a")
			got <- err
		}()
		eventually(t, "the first fault", group.tried(1))
		synctest.Wait()
		r.wantLogged("increasing instances failure", 0)
		before := r.out.String()
		time.Sleep(10 * time.Minute)
		if after := r.out.String(); after != before {
			t.Errorf("logged after the first fault:\n%s", strings.TrimPrefix(after, before))
		}
		if group.tried(16)() || !group.tried(10)() {
			t.Errorf("the plugin was called %d times in 10 minutes, want about one a minute", group.tries)
		}
		group.set(nil)
		if err := <-got; err != nil {
			t.Fatal(err)
		}
		r.wantLogged(faultCreatedLine, 1)
		r.wantLogged("increase update", 1)
		f.Release("a")
	})
}
