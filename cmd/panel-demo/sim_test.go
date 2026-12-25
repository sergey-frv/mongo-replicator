package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
	"github.com/sergey-frv/mongo-replicator/internal/statefile"
	"github.com/sergey-frv/mongo-replicator/internal/traffic"
)

var simStart = time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)

func TestSimStep(t *testing.T) {
	for _, c := range []struct {
		name    string
		up      time.Duration
		state   string
		applied int64
		rate    float64
		lag     time.Duration
		retry   int
		lastErr string
	}{
		{"starting", time.Second, replicator.StateStarting, 0, 0, -1, 0, ""},
		{"start of the stream", 2 * time.Second, replicator.StateRunning, 2401, 12000, 26*time.Hour + 8*time.Minute, 0, ""},
		{"catch-up", 10 * time.Second, replicator.StateRunning, 2401, 12000, 18*time.Hour + 40*time.Minute, 0, ""},
		{"tail above catch-up", 29970 * time.Millisecond, replicator.StateRunning, 7, 30, 120060 * time.Millisecond, 0, ""},
		{"start of the tail", 30 * time.Second, replicator.StateRunning, 7, 30, 2 * time.Minute, 0, ""},
		{"tail", 60 * time.Second, replicator.StateRunning, 7, 30, time.Minute, 0, ""},
		{"end of the tail", 86 * time.Second, replicator.StateRunning, 7, 30, 8 * time.Second, 0, ""},
		{"steady stream", 90 * time.Second, replicator.StateRunning, 3, 11, time.Second, 0, ""},
		{"start of retry", 100 * time.Second, replicator.StateRetry, 0, 0, -1, 1,
			"bulk write to marketplace.links: connection reset by peer (demo)"},
		{"retry", 105 * time.Second, replicator.StateRetry, 0, 0, -1, 1,
			"bulk write to marketplace.links: connection reset by peer (demo)"},
		{"end of retry", 110 * time.Second, replicator.StateRunning, 3, 10, 1400 * time.Millisecond, 0, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			demo := newSim(simStart)

			demo.step(simStart.Add(c.up))

			st := demo.status()
			assert.Equal(t, c.state, st.State)
			assert.Equal(t, c.applied, st.Applied)
			assert.Equal(t, c.rate, st.Rate)
			assert.Equal(t, c.lag, st.Lag)
			assert.Equal(t, c.retry, st.Retry)
			assert.Equal(t, c.lastErr, st.LastErr)
		})
	}
}

// After the retry window the stream runs again: the retry and the error are reset.
func TestSimLeavesRetry(t *testing.T) {
	demo := newSim(simStart)
	demo.step(simStart.Add(105 * time.Second))

	demo.step(simStart.Add(115 * time.Second))

	st := demo.status()
	assert.Equal(t, replicator.StateRunning, st.State)
	assert.Equal(t, 0, st.Retry)
	assert.Empty(t, st.LastErr)
}

// Applied accumulates over the steps, and in the retry window the counters of the stream stand still.
func TestSimRetryKeepsCounters(t *testing.T) {
	demo := newSim(simStart)
	demo.step(simStart.Add(10 * time.Second))
	demo.step(simStart.Add(10*time.Second + 200*time.Millisecond))

	demo.step(simStart.Add(105 * time.Second))

	st := demo.status()
	assert.Equal(t, int64(4802), st.Applied, "two catch-up steps of 2401")
	assert.Equal(t, 12000.0, st.Rate)
	assert.Equal(t, 18*time.Hour+28*time.Minute+48*time.Second, st.Lag)
}

func TestSimAppliedAt(t *testing.T) {
	demo := newSim(simStart)

	demo.step(simStart.Add(97 * time.Second))

	assert.Equal(t, time.Date(2026, 10, 17, 12, 1, 36, 900_000_000, time.UTC), demo.status().AppliedAt)
}

// The batch, the process traffic and the machine summary on a steady stream: 4 operations per step.
func TestSimBatchAndTraffic(t *testing.T) {
	demo := newSim(simStart)

	demo.step(simStart.Add(97 * time.Second))

	st := demo.status()
	assert.Equal(t, &replicator.BatchInfo{
		At:    time.Date(2026, 10, 17, 12, 1, 37, 0, time.UTC),
		Ops:   replicator.OpCounts{Ins: 2, Upd: 1, Del: 1},
		Colls: []string{"OrderEvents", "Counters", "OrderItems"},
	}, st.LastBatch)
	assert.Equal(t, traffic.Info{SrcIn: 2040, SrcOut: 60, DstIn: 88, DstOut: 680}, st.Traffic)
	assert.Equal(t, &statefile.Machine{
		At: time.Date(2026, 10, 17, 12, 1, 0, 0, time.UTC), Processes: 3, Active: 2,
		Traffic: traffic.Info{SrcIn: 12_884_903_928, SrcOut: 314_572_860, DstIn: 209_715_288, DstOut: 11_811_160_744},
	}, st.Machine)
}

func TestSimLastDDL(t *testing.T) {
	for _, c := range []struct {
		name string
		up   time.Duration
		want *replicator.DDLInfo
	}{
		{"not yet", 20 * time.Second, nil},
		{"present", 21 * time.Second, &replicator.DDLInfo{At: time.Date(2026, 10, 17, 12, 0, 21, 0, time.UTC), Op: "createIndexes",
			NS: "marketplace.OrderItems", Details: "slug_1"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			demo := newSim(simStart)

			demo.step(simStart.Add(c.up))

			assert.Equal(t, c.want, demo.status().LastDDL)
		})
	}
}

func TestSimRetryWarn(t *testing.T) {
	demo := newSim(simStart)

	enter := demo.step(simStart.Add(105 * time.Second))
	again := demo.step(simStart.Add(106 * time.Second))

	assert.Equal(t, []string{"replication failed, retrying (demo)"}, enter, "entering retry")
	assert.Empty(t, again, "second step in the retry window")
}

func TestSimPeriodicWarn(t *testing.T) {
	demo := newSim(simStart)

	before := demo.step(simStart.Add(10 * time.Second))
	first := demo.step(simStart.Add(11 * time.Second))
	early := demo.step(simStart.Add(35*time.Second + 800*time.Millisecond))
	next := demo.step(simStart.Add(36 * time.Second))

	want := []string{"marketplace.links: collection created without the source options, check it manually (demo)"}
	assert.Empty(t, before, "exactly 10 s after the start")
	assert.Equal(t, want, first, "first one after 10 s")
	assert.Empty(t, early, "24.8 s after the previous one")
	assert.Equal(t, want, next, "exactly 25 s after the previous one")
}

func TestSimStopped(t *testing.T) {
	demo := newSim(simStart)
	demo.step(simStart.Add(10 * time.Second))

	demo.stopped()

	assert.Equal(t, replicator.StateStopped, demo.status().State)
}
