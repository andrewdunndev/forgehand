package fleet

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"gitlab.com/gitlab-org/fleeting/fleeting/plugin/fleeting-plugin-dummy"
	"gitlab.com/gitlab-org/fleeting/fleeting/provider"
	"gitlab.com/gitlab-org/fleeting/taskscaler"

	"gitlab.com/dunn.dev/forgehand/internal/config"
)

// slowGroup takes a while to create an instance.
type slowGroup struct {
	*dummy.InstanceGroup
	takes   time.Duration
	started atomic.Bool
}

func (g *slowGroup) Increase(ctx context.Context, n int) (int, error) {
	g.started.Store(true)
	time.Sleep(g.takes)
	return g.InstanceGroup.Increase(ctx, n)
}

func startCreating(t *testing.T, takes time.Duration) (Fleet, *slowGroup) {
	t.Helper()
	group := &slowGroup{InstanceGroup: &dummy.InstanceGroup{MaxSize: 4}, takes: takes}
	cfg := testConfig()
	cfg.UpdateIntervalWhenExpecting = config.Duration(500 * time.Millisecond)
	cfg.Policy = []config.Policy{{Periods: []string{"* * * * *"}, IdleCount: 1}}
	f, err := New(group, cfg, Options{}, taskscaler.WithAcquireDelay(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "a creation to begin", group.started.Load)
	return f, group
}

func TestShutdownDeletesInstancesStillBeingCreated(t *testing.T) {
	for name, takes := range map[string]time.Duration{
		"created but not discovered": 0,
		"Increase still running":     3 * time.Second,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, group := startCreating(t, takes)
				synctest.Wait()
				for id, st := range states(group.InstanceGroup) {
					if st != provider.StateCreating {
						t.Fatalf("instance %s is %s, so its creation is over before Shutdown", id, st)
					}
				}

				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				f.Shutdown(ctx)
				defer loopsEnd()

				got := states(group.InstanceGroup)
				if len(got) != 1 {
					t.Errorf("instances = %v, want only the one in flight", got)
				}
				for id, st := range got {
					if st != provider.StateDeleted {
						t.Errorf("instance %s is %s after Shutdown", id, st)
					}
				}
			})
		})
	}
}

func TestShutdownGivesUpOnACreationThatHangs(t *testing.T) {
	for _, tt := range []struct{ timeout, want time.Duration }{
		{time.Minute, creationLimit},
		{8 * time.Second, 4 * time.Second},
	} {
		t.Run(tt.timeout.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, group := startCreating(t, time.Hour)
				ctx, cancel := context.WithTimeout(context.Background(), tt.timeout)
				defer cancel()
				start := time.Now()
				f.Shutdown(ctx)
				if took := time.Since(start); took < tt.want || took > tt.want+time.Second {
					t.Errorf("Shutdown took %s, want about %s", took, tt.want)
				}
				time.Sleep(group.takes)
				loopsEnd()
			})
		})
	}
}

func TestSettleRefusesNewCreations(t *testing.T) {
	group := &dummy.InstanceGroup{MaxSize: 4}
	c := newCreations()
	if err := c.settle(t.Context()); err != nil {
		t.Fatal(err)
	}
	n, err := creationTracker{InstanceGroup: group, c: c}.Increase(t.Context(), 1)
	if n != 0 || err != nil || len(group.List()) != 0 {
		t.Errorf("Increase = %d, %v and made %v, want nothing created", n, err, group.List())
	}
}
