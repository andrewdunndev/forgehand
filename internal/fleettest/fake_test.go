package fleettest

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"

	"gitlab.com/dunn.dev/forgehand/internal/fleet"
)

func TestFakeGrantAndCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := NewFake(fleet.Options{})
		ctx, cancel := context.WithCancel(context.Background())

		type result struct {
			inst fleet.Instance
			err  error
		}
		res := make(chan result, 2)
		go func() { i, err := f.Acquire(context.Background(), "a"); res <- result{i, err} }()
		go func() { i, err := f.Acquire(ctx, "b"); res <- result{i, err} }()
		synctest.Wait()
		if got := f.Waiting(); len(got) != 2 {
			t.Fatalf("waiting = %v, want two blocked acquires", got)
		}

		cancel()
		r := <-res
		if r.err == nil {
			t.Fatal("cancelled acquire returned an instance")
		}
		if got := f.Waiting(); !slices.Equal(got, []string{"a"}) {
			t.Fatalf("waiting = %v", got)
		}
		if !f.Grant("a", &FakeInstance{ID: "vm1"}) {
			t.Fatal("no acquire waiting for a")
		}
		if r := <-res; r.err != nil || r.inst.InstanceID() != "vm1" {
			t.Fatalf("granted acquire = %+v", r)
		}
		f.Release("a")
		if got := f.Released(); !slices.Equal(got, []string{"a"}) {
			t.Errorf("released = %v", got)
		}
	})
}
