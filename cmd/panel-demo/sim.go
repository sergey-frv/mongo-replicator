package main

import (
	"sync"
	"time"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
	"github.com/sergey-frv/mongo-replicator/internal/statefile"
	"github.com/sergey-frv/mongo-replicator/internal/traffic"
)

// The WARN texts of the scenario.
const (
	retryWarn = "replication failed, retrying (demo)"
	collWarn  = "marketplace.links: collection created without the source options, check it manually (demo)"
	retryErr  = "bulk write to marketplace.links: connection reset by peer (demo)"
)

// sim is a mock status: start, catch-up with a lag of more than a day, a slow tail of catch-up
// (from second 30 the lag goes from 2 min to 0 in 60 s), a steady stream from second 90, a retry at
// seconds 100–110. The values are functions of the time since the start, without randomness.
type sim struct {
	mu       sync.Mutex
	st       replicator.Status
	lastWarn time.Time // the last periodic WARN; zero means there was none
}

func newSim(start time.Time) *sim {
	return &sim{st: replicator.Status{
		DB: "marketplace", DstDB: "marketplace_v2", Started: start,
		Lag: -1, State: replicator.StateStarting,
	}}
}

func (s *sim) status() replicator.Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st
}

func (s *sim) stopped() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.st.State = replicator.StateStopped
}

// step moves the scenario to now (the step is 200 ms) and returns the WARN texts. It does not log
// by itself: the panel log sends a line to the bubbletea event loop and waits for it, and the loop
// on a tick waits for s.mu in status, so a write under s.mu would be a deadlock.
func (s *sim) step(now time.Time) (warns []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	up := now.Sub(s.st.Started)
	switch {
	case up < 2*time.Second:
		return nil // "starting": the stream is not open yet
	case up >= 100*time.Second && up < 110*time.Second:
		if s.st.State != replicator.StateRetry {
			s.st.State, s.st.Retry, s.st.LastErr = replicator.StateRetry, 1, retryErr
			warns = append(warns, retryWarn)
		}
		return warns
	}
	s.st.State, s.st.Retry, s.st.LastErr = replicator.StateRunning, 0, ""

	// catch-up: a lag of 28 h melts away by second 30, the tail goes from 2 min to 0 by second 90
	// (the bar, the estimate and the exit below 10 s), then a steady stream with a lag of 0–1.5 s.
	// The tail is longer than the estimate window (30 s): from second 60 only its points are in the
	// window and the estimate makes sense; the rate in the tail is close to the stream, because by
	// the retry the tail is still in the window of the graphs, and the dip is visible on it
	sec := int(up / time.Second)
	catchUp, tail := 28*time.Hour-up*3360, (90*time.Second-up)*2
	var lag time.Duration
	var rate float64
	switch {
	case catchUp > tail:
		lag, rate = catchUp, 12000
	case tail > 0:
		lag, rate = tail, 30
	default:
		lag, rate = time.Duration(sec%16)*100*time.Millisecond, 5+float64(sec%21)
	}
	// operations per step of 200 ms; n is the same for the bytes of traffic: from float, not
	// uint64(ops), because the range analysis of gosec crashes on such a conversion ("not an Int")
	perStep := rate / 5
	ops, n := int(perStep)+1, uint64(perStep)+1
	s.st.Applied += int64(ops)
	s.st.Rate = rate
	s.st.Lag, s.st.AppliedAt = lag, now.Add(-lag)

	ins, del := ops*6/10, ops*3/10
	s.st.LastBatch = &replicator.BatchInfo{
		At:    now,
		Ops:   replicator.OpCounts{Ins: ins, Upd: ops - ins - del, Del: del},
		Colls: []string{"OrderEvents", "Counters", "OrderItems"},
	}
	s.st.Traffic = s.st.Traffic.Add(traffic.Info{SrcIn: n * 510, SrcOut: 60, DstIn: n * 22, DstOut: n * 170})
	s.st.Machine = &statefile.Machine{
		At: now.Truncate(time.Minute), Processes: 3, Active: 2,
		Traffic: s.st.Traffic.Add(traffic.Info{SrcIn: 12 << 30, SrcOut: 300 << 20, DstIn: 200 << 20, DstOut: 11 << 30}),
	}
	if up > 20*time.Second && s.st.LastDDL == nil {
		s.st.LastDDL = &replicator.DDLInfo{At: now, Op: "createIndexes", NS: "marketplace.OrderItems", Details: "slug_1"}
	}
	if up > 10*time.Second && now.Sub(s.lastWarn) >= 25*time.Second {
		s.lastWarn = now
		warns = append(warns, collWarn)
	}
	return warns
}
