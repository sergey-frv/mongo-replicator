package replicator

import (
	"context"
	"math"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"

	"github.com/sergey-frv/mongo-replicator/internal/statefile"
	"github.com/sergey-frv/mongo-replicator/internal/traffic"
)

// defaultMachineEvery is the interval of the traffic summary for the machine.
const defaultMachineEvery = 60 * time.Second

// logMachine writes a traffic summary from the state files of the machine (Config.StateDir) every
// machineEvery; the first one right after the start.
func (r *Replicator) logMachine(ctx context.Context) {
	if r.cfg.StateDir == "" || time.Since(r.lastMachine) < r.machineEvery || ctx.Err() != nil {
		return
	}
	r.lastMachine = time.Now()
	mt, err := statefile.Summary(r.cfg.StateDir, r.lastMachine, statefile.DefaultActiveFor)
	if err != nil {
		log.Warn().Err(err).Msg("traffic summary for this machine is not available")
		return
	}
	r.update(func(s *Status) { s.Machine = &mt })
	log.Info().Int("processes", mt.Processes).Int("active", mt.Active).
		Uint64("src_in", mt.Traffic.SrcIn).Uint64("src_out", mt.Traffic.SrcOut).
		Uint64("dst_in", mt.Traffic.DstIn).Uint64("dst_out", mt.Traffic.DstOut).
		Msg("traffic on this machine")
}

// trafficFields adds to a log entry the counters since the start of the process and the average
// rate (bytes/s) over the interval elapsed (not zero) since the previous snapshot.
func trafficFields(e *zerolog.Event, cur, prev traffic.Info, elapsed time.Duration) *zerolog.Event {
	bps := func(cur, prev uint64) uint64 { return uint64(float64(cur-prev) / elapsed.Seconds()) }
	return e.Uint64("src_in", cur.SrcIn).Uint64("src_out", cur.SrcOut).
		Uint64("dst_in", cur.DstIn).Uint64("dst_out", cur.DstOut).
		Uint64("src_in_bps", bps(cur.SrcIn, prev.SrcIn)).Uint64("src_out_bps", bps(cur.SrcOut, prev.SrcOut)).
		Uint64("dst_in_bps", bps(cur.DstIn, prev.DstIn)).Uint64("dst_out_bps", bps(cur.DstOut, prev.DstOut))
}

// logProgress writes the progress and the lag every 10 s: the applied position against the current time of
// the source. Both values are the time of the source cluster, the replicator's clock is not involved.
func (r *Replicator) logProgress(ctx context.Context) {
	elapsed := time.Since(r.lastLog)
	if elapsed < 10*time.Second || ctx.Err() != nil {
		return
	}
	n, prevN := r.applied.Load(), r.lastN
	tr, prevTr := r.cfg.Traffic.Snapshot(), r.lastTraffic
	r.lastLog, r.lastN, r.lastTraffic = time.Now(), n, tr
	rate := math.Round(float64(n-prevN)/elapsed.Seconds()*10) / 10
	e := log.Info().Int64("applied", n).Float64("rate", rate)
	if r.cfg.Traffic != nil {
		e = trafficFields(e, tr, prevTr, elapsed)
	}
	var appliedAt time.Time
	lag := time.Duration(-1)
	// nothing saved yet: the lag is unknown, no ping is needed
	if !r.appliedTS.IsZero() {
		appliedAt = time.Unix(int64(r.appliedTS.T), 0).UTC()
		e = e.Time("applied_at", appliedAt)
		if now, err := r.srcTime(ctx); err != nil {
			log.Debug().Err(err).Msg("source ping failed: lag is unknown")
		} else {
			lag = lagOf(now, r.appliedTS)
			e = e.Str("lag", lag.String()).Int64("lag_sec", int64(lag/time.Second))
		}
	}
	r.update(func(s *Status) { s.Rate, s.AppliedAt, s.Lag = rate, appliedAt, lag })
	e.Msg("progress")
}
