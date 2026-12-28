package main

import (
	"context"
	"fmt"

	"github.com/actions/scaleset"
	"github.com/actions/scaleset/listener"
	"github.com/hashicorp/go-hclog"
	"github.com/prometheus/client_golang/prometheus"

	"gitlab.com/dunn.dev/forgehand/internal/fleet"
)

// serving is what tells a scale set that serves its jobs from one that is only
// up. It is registered before GitHub is contacted, so a scale set that never
// gets that far reads 0 rather than nothing.
type serving struct {
	waiting  prometheus.Gauge
	started  prometheus.Counter
	lastPoll prometheus.Gauge
	queued   prometheus.Histogram
	wait     *fleet.Wait
}

// newServing registers the series of one scale set. With no registry they are
// kept but not served.
func newServing(reg prometheus.Registerer, log hclog.Logger, scaleset string) (*serving, error) {
	labels := prometheus.Labels{"scaleset": scaleset}
	s := &serving{
		waiting: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "forgehand_waiting_jobs",
			Help:        "Assigned jobs with no runner yet, up to max_instances",
			ConstLabels: labels,
		}),
		started: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "forgehand_started_jobs_total",
			Help:        "Jobs a runner started",
			ConstLabels: labels,
		}),
		lastPoll: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "forgehand_last_poll_timestamp_seconds",
			Help:        "When GitHub last answered a poll and the answer was handled, 0 before the first",
			ConstLabels: labels,
		}),
		queued: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:        "forgehand_job_queue_duration_seconds",
			Help:        "Time from a job's assignment to the scale set until it started on a runner, by GitHub's clock",
			Buckets:     []float64{5, 10, 20, 30, 45, 60, 90, 120, 180, 300, 600, 900, 1200, 1800},
			ConstLabels: labels,
		}),
		wait: fleet.NewWait(log, scaleset),
	}
	if reg == nil {
		return s, nil
	}
	for _, c := range []prometheus.Collector{s.waiting, s.started, s.lastPoll, s.queued, s.wait.Refused, s.wait.Seconds} {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("registering metrics: %w", err)
		}
	}
	return s, nil
}

// polled records in last when the scaler handled a poll. The listener's first
// message comes from the session, not a poll: counting it would make a scale
// set look alive whose sessions open and then always fail.
type polled struct {
	listener.Scaler
	last prometheus.Gauge
}

func (p polled) Scale(ctx context.Context, msg *scaleset.RunnerScaleSetMessage) error {
	if err := p.Scaler.Scale(ctx, msg); err != nil {
		return err
	}
	if msg == nil || msg.MessageID != listener.InitialMessageID {
		p.last.SetToCurrentTime()
	}
	return nil
}
