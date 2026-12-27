package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/actions/scaleset"
	"github.com/hashicorp/go-hclog"

	"gitlab.com/dunn.dev/forgehand/internal/githubtest"
)

func TestSweeperGivesUpSayingWhatIsLeft(t *testing.T) {
	const giveUp = sweepInterval * sweepAttempts
	for _, tc := range []struct {
		name      string
		removeErr error
		absent    bool
		took      time.Duration
		want      string
	}{
		{"error", errors.New("502"), false, giveUp, "[ERROR] could not remove the runner"},
		{"job still running", scaleset.JobStillRunningError, false, giveUp, "[INFO]  a leftover instance's runner still reports a job"},
		{"not registered", nil, true, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				api := githubtest.NewFake()
				if !tc.absent {
					api.Runners["old-vm"] = &scaleset.RunnerReference{ID: 1, Name: "old-vm"}
				}
				api.SetRemoveErr(tc.removeErr)
				var out bytes.Buffer
				log := hclog.New(&hclog.LoggerOptions{Output: &out})
				began := time.Now()
				sweeper{reg: api, log: log, interval: sweepInterval, attempts: sweepAttempts}.remove(context.Background(), "old-vm")
				if took := time.Since(began); took != tc.took {
					t.Errorf("gave up after %s, want %s", took, tc.took)
				}
				if got := out.String(); !strings.Contains(got, tc.want) || (tc.want == "") != (got == "") {
					t.Errorf("logged %q, want %q", got, tc.want)
				}
			})
		})
	}
}
