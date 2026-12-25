package replicator

import (
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/sergey-frv/mongo-replicator/internal/statefile"
	"github.com/sergey-frv/mongo-replicator/internal/traffic"
)

// defaultStateEvery is the interval at which the writer writes the state file.
const defaultStateEvery = 10 * time.Second

// startState loads the accumulated traffic from the state file, writes the file at once and starts
// the writer. Once, as long as the lease stays ours: the lease does not let in a second process for
// the same database. But if between repeated Runs the lease was taken by another process on this
// machine (ours expired during the pause), that process added its traffic to the file; the repeated
// acquisition calls retakeState, and the load is repeated.
// The writer is not tied to Run and also writes during the pauses between retries, as long as the
// lease is not stale (checkLease): traffic grows then too. With a stale lease another process on
// this machine can take the database, and a write would overwrite its file; skipping the write
// loses nothing: the next write after a new acquisition contains everything accumulated. The same
// goes for the load with the first write: if the lease is stale (the process stood still after the
// acquisition), the file is not touched, and the load happens on the next call.
func (r *Replicator) startState() {
	if r.cfg.StateFile == "" || r.stateLoaded || r.checkLease() != nil {
		return
	}
	r.stateLoaded = true
	base, ok := r.loadStateBase()
	if !ok {
		return
	}
	r.stateBase = base
	r.writeStateFile()
	stop, done := make(chan struct{}), make(chan struct{})
	r.stateStop, r.stateDone = stop, done
	go func() {
		defer close(done)
		t := time.NewTicker(r.stateEvery)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				if r.checkLease() == nil {
					r.writeStateFile()
				}
			}
		}
	}()
}

// loadStateBase reads the accumulated traffic from the state file. A corrupt file, or a file of
// another pair of databases or another cluster, is moved aside, and counting starts from zero.
// false means that the file was not read or not moved aside: it must not be written to, otherwise
// the history would be overwritten.
func (r *Replicator) loadStateBase() (traffic.Info, bool) {
	path := r.cfg.StateFile
	s, err := statefile.Load(path)
	var reason, msg string
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return traffic.Info{}, true
	case errors.Is(err, statefile.ErrCorrupt):
		reason, msg = "corrupt", "state file is corrupt"
	case err != nil:
		log.Warn().Err(err).Str("file", path).Msg("state file not read: traffic is not written to it")
		return traffic.Info{}, false
	case s.DB != r.cfg.DB || s.DstDB != r.cfg.DstDB || s.Cluster != r.cfg.Cluster:
		reason, msg = "mismatch", fmt.Sprintf("state file belongs to %q → %q (%s)", s.DB, s.DstDB, s.Cluster)
	default:
		return s.Traffic, true
	}
	to, mvErr := statefile.MoveAside(path, reason)
	if mvErr != nil {
		log.Warn().Err(mvErr).Str("file", path).Msg(msg + ", but not moved aside: traffic is not written to it")
		return traffic.Info{}, false
	}
	log.Warn().Err(err).Str("file", path).Str("moved_to", to).Msg(msg + ": moved aside, traffic is counted from zero")
	return traffic.Info{}, true
}

// writeStateFile writes the accumulated traffic to the state file: the base plus the traffic of the
// process after stateFrom, that is, since the start of the process or, after retakeState, since the
// last successful write. An error is a WARN: the file is only for observation, replication
// continues.
func (r *Replicator) writeStateFile() {
	snap := r.cfg.Traffic.Snapshot()
	s := statefile.State{
		DB: r.cfg.DB, DstDB: r.cfg.DstDB, Cluster: r.cfg.Cluster, Owner: r.owner,
		StartedAt: r.Status().Started.UTC(), UpdatedAt: time.Now().UTC(),
		Traffic: r.stateBase.Add(snap.Sub(r.stateFrom)),
	}
	if err := statefile.Write(r.cfg.StateFile, s); err != nil {
		log.Warn().Err(err).Msg("state file not written")
		return
	}
	r.stateSaved = snap
}

// retakeState handles a lease that was not ours before the acquisition: another process on this
// machine could have owned the database and added its traffic to the file on top of ours. The
// writer is stopped, and the next startState will load the file again and add to it only the
// traffic of the process after the last successful write: that write is already part of the file
// that the other process loaded.
func (r *Replicator) retakeState() {
	if !r.stateLoaded {
		return
	}
	r.stopState()
	r.stateLoaded = false
	r.stateFrom = r.stateSaved
}

// stopState stops the writer of the state file; true means that it was running.
func (r *Replicator) stopState() bool {
	if r.stateStop == nil {
		return false
	}
	close(r.stateStop)
	<-r.stateDone
	r.stateStop = nil
	return true
}
