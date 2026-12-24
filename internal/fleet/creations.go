package fleet

import (
	"context"
	"sync"

	"gitlab.com/gitlab-org/fleeting/fleeting/provider"
)

// creations follows each instance from the plugin's Increase until taskscaler
// knows it. Taskscaler deletes only instances it knows when it shuts down, so
// one that is still on its way would be left running.
type creations struct {
	mu      sync.Mutex
	closed  bool
	calls   int             // Increase calls under way
	created int             // created, and not yet listed by Update
	listed  map[string]bool // what the last Update listed
	unknown map[string]bool // listed, and not yet known to taskscaler
	changed chan struct{}
}

func newCreations() *creations {
	return &creations{listed: map[string]bool{}, unknown: map[string]bool{}, changed: make(chan struct{})}
}

// update runs f under the lock and wakes settle.
func (c *creations) update(f func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f()
	close(c.changed)
	c.changed = make(chan struct{})
}

// settle refuses new creations, then returns once taskscaler knows every
// instance created so far, or with ctx's error.
func (c *creations) settle(ctx context.Context) error {
	c.update(func() { c.closed = true })
	for {
		c.mu.Lock()
		n, changed := c.calls+c.created+len(c.unknown), c.changed
		c.mu.Unlock()
		if n == 0 {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// creationTracker wraps an instance group so creations learns of its instances.
type creationTracker struct {
	provider.InstanceGroup
	c *creations
}

func (g creationTracker) Increase(ctx context.Context, n int) (int, error) {
	var closed bool
	g.c.update(func() {
		if closed = g.c.closed; !closed {
			g.c.calls++
		}
	})
	if closed {
		return 0, nil
	}
	done, err := g.InstanceGroup.Increase(ctx, n)
	g.c.update(func() {
		g.c.calls--
		g.c.created += done
	})
	return done, err
}

func (g creationTracker) Update(ctx context.Context, fn func(string, provider.State)) error {
	listed := map[string]bool{}
	err := g.InstanceGroup.Update(ctx, func(id string, state provider.State) {
		switch state {
		case provider.StateDeleting, provider.StateDeleted, provider.StateTimeout:
		default:
			listed[id] = true
		}
		fn(id, state)
	})
	if err != nil {
		return err
	}
	g.c.update(func() {
		for id := range listed {
			if !g.c.listed[id] && g.c.created > 0 {
				g.c.created--
				g.c.unknown[id] = true
			}
		}
		for id := range g.c.unknown {
			if !listed[id] {
				delete(g.c.unknown, id)
			}
		}
		g.c.listed = listed
	})
	return nil
}

// ConnectInfo is what taskscaler asks first about an instance it has just
// taken in.
func (g creationTracker) ConnectInfo(ctx context.Context, id string) (provider.ConnectInfo, error) {
	g.c.update(func() { delete(g.c.unknown, id) })
	return g.InstanceGroup.ConnectInfo(ctx, id)
}
