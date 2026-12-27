package github_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/actions/scaleset"

	"gitlab.com/dunn.dev/forgehand/internal/github"
	"gitlab.com/dunn.dev/forgehand/internal/githubtest"
)

func labelled(names ...string) []scaleset.Label {
	var out []scaleset.Label
	for _, n := range names {
		out = append(out, scaleset.Label{Name: n, Type: "System"})
	}
	return out
}

func TestEnsureCreatesMissingSet(t *testing.T) {
	f := githubtest.NewFake()
	set, err := github.EnsureScaleSet(context.Background(), f, "example", []string{"self-hosted", "example"})
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Created) != 1 {
		t.Fatalf("created %d sets", len(f.Created))
	}
	c := f.Created[0]
	if c.Name != "example" || c.RunnerGroupID != github.DefaultGroupID || !c.RunnerSetting.DisableUpdate {
		t.Errorf("created set = %+v", c)
	}
	if got := c.Labels; len(got) != 2 || got[0].Name != "self-hosted" || got[1].Name != "example" {
		t.Errorf("created labels = %v", got)
	}
	if set.ID == 0 {
		t.Error("returned set has no id")
	}
}

func TestEnsureReusesExistingSet(t *testing.T) {
	f := githubtest.NewFake()
	f.Sets["example"] = &scaleset.RunnerScaleSet{ID: 7, Name: "example", Labels: labelled("example", "self-hosted"), RunnerSetting: scaleset.RunnerSetting{DisableUpdate: true}}
	set, err := github.EnsureScaleSet(context.Background(), f, "example", []string{"self-hosted", "example"})
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Created) != 0 {
		t.Errorf("created %d sets over an existing one", len(f.Created))
	}
	if set.ID != 7 {
		t.Errorf("set id = %d", set.ID)
	}
}

func TestEnsureRefusesExistingSetThatAllowsUpdates(t *testing.T) {
	f := githubtest.NewFake()
	f.Sets["example"] = &scaleset.RunnerScaleSet{ID: 7, Name: "example", Labels: labelled("example", "self-hosted")}
	_, err := github.EnsureScaleSet(context.Background(), f, "example", []string{"self-hosted", "example"})
	if !errors.Is(err, github.ErrUpdateEnabled) || !strings.Contains(err.Error(), "rename the scale set") {
		t.Fatalf("err = %v, want github.ErrUpdateEnabled naming the rename", err)
	}
	if len(f.Created) != 0 {
		t.Errorf("created %d sets over an existing one", len(f.Created))
	}
}

func TestEnsureLabelDrift(t *testing.T) {
	tests := []struct {
		name string
		have []string
		want []string
	}{
		{"extra label in config", []string{"example"}, []string{"self-hosted", "example"}},
		{"label missing from config", []string{"self-hosted", "example"}, []string{"example"}},
		{"different label", []string{"self-hosted", "example"}, []string{"self-hosted", "other"}},
		{"set created with name-only label", []string{"example"}, []string{"self-hosted", "example"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := githubtest.NewFake()
			f.Sets["example"] = &scaleset.RunnerScaleSet{ID: 7, Name: "example", Labels: labelled(tt.have...)}
			_, err := github.EnsureScaleSet(context.Background(), f, "example", tt.want)
			if !errors.Is(err, github.ErrLabelDrift) {
				t.Fatalf("err = %v, want github.ErrLabelDrift", err)
			}
			if len(f.Created) != 0 {
				t.Error("drift must not create a second set")
			}
		})
	}
}

func TestEnsureLabelsMatchIgnoringOrderAndCase(t *testing.T) {
	f := githubtest.NewFake()
	f.Sets["example"] = &scaleset.RunnerScaleSet{ID: 7, Name: "example", Labels: labelled("Self-Hosted", "example"), RunnerSetting: scaleset.RunnerSetting{DisableUpdate: true}}
	if _, err := github.EnsureScaleSet(context.Background(), f, "example", []string{"example", "self-hosted"}); err != nil {
		t.Fatal(err)
	}
}

func TestEnsureLookupError(t *testing.T) {
	f := githubtest.NewFake()
	f.GetScaleSetErr = errors.New("boom")
	_, err := github.EnsureScaleSet(context.Background(), f, "example", []string{"example"})
	if !errors.Is(err, f.GetScaleSetErr) {
		t.Fatalf("err = %v", err)
	}
	if len(f.Created) != 0 {
		t.Error("created a set after a failed lookup")
	}
}

type noCreate struct{ *githubtest.Fake }

func (noCreate) CreateRunnerScaleSet(context.Context, *scaleset.RunnerScaleSet) (*scaleset.RunnerScaleSet, error) {
	return nil, errors.New("403")
}

func TestEnsureCreateErrorNamesTheSet(t *testing.T) {
	set, err := github.EnsureScaleSet(context.Background(), noCreate{githubtest.NewFake()}, "example", []string{"example"})
	if set != nil || err == nil || !strings.Contains(err.Error(), `create scale set "example": 403`) {
		t.Fatalf("= %v, %v; want no set and an error naming it", set, err)
	}
}
