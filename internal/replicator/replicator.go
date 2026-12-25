// Package replicator is one-way MongoDB replication through change streams.
//
// Purpose: migration and continuous replication of a single database between clusters (including
// clusters of the same version, for example 8.0 → 8.0) when oplog replay, mongorestore and
// mongosync are not applicable.
//
// Guarantees: at-least-once + idempotent operations (replace-upsert and delete by _id). After a
// failure the stream continues from the last saved resume token; events applied again give the same
// final state.
package replicator

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/sergey-frv/mongo-replicator/internal/traffic"
)

// SystemDBs are the system databases, which are not replicated.
var SystemDBs = []string{"admin", "config", "local"}

// Config holds the replication parameters.
type Config struct {
	StartTS    uint32            // unix seconds, the start when there is no checkpoint
	BatchSize  int               // maximum number of operations in one write batch
	DB         string            // source database
	DstDB      string            // target database; New: empty means same as DB
	ApplyDrops []string          // source namespaces (<DB>.<collection>) whose drop is allowed
	Traffic    *traffic.Counters // byte counters of the clients (their dialers); nil: traffic is not counted
	StateFile  string            // state file of the process on the machine (statefile.Path); empty: not written
	StateDir   string            // directory of state files for the summary of the machine; empty: no summary
	Cluster    string            // key of the target cluster (statefile.Path): compared with the state file
}

// Replicator carries changes from src over to dst.
type Replicator struct {
	src, dst *mongo.Client
	cfg      Config

	// allowed drops: a collection is crossed out right after its drop is applied.
	// If the checkpoint after the drop was not saved, a repeated Run gets this drop again, but the collection
	// is no longer on the target, so the drop is skipped by the "not on the target" branch
	applyDrops map[string]bool

	pending batch
	saved   bson.Raw // last token written to the checkpoint
	applied atomic.Int64
	lastTS  bson.Timestamp // clusterTime of the last event read

	appliedTS bson.Timestamp // time of the last saved token: everything before it is on the target

	// the progress log survives restarts of Run: the lag is visible during retries too
	lastLog     time.Time
	lastN       int64
	lastTraffic traffic.Info

	owner      string        // owner of the target database lease (newOwner): one per instance, also for repeated Runs
	leaseTTL   time.Duration // lease term
	leaseRenew time.Duration // renewal interval
	// when the last successful acquisition or renewal was sent; nil: the lease is not acquired. time.Time
	// with a monotonic reading: a change of the host clock does not shift the expiry check
	leaseOK atomic.Pointer[time.Time]

	// state file (Config.StateFile): read once, and again after the lease was not ours
	// (retakeState); written by the writer goroutine from the load until Release
	stateLoaded bool          // the load was done; a repeated Run does not repeat it while the lease stays ours
	stateBase   traffic.Info  // accumulated by previous processes
	stateFrom   traffic.Info  // counter snapshot from which the traffic of the process is added to stateBase
	stateSaved  traffic.Info  // counter snapshot in the last successful write of the file
	stateEvery  time.Duration // write interval
	stateStop   chan struct{} // stops the writer; nil: the writer is not running
	stateDone   chan struct{} // closed when the writer has exited

	machineEvery time.Duration // interval of the traffic summary for the machine
	lastMachine  time.Time     // time of the last summary

	mu sync.Mutex // st: Status reads it from another goroutine
	st Status     // without Applied and Traffic: Status takes them from the counters

	ddlHook func() // tests: called at the start of applyDDL
}

// New creates a replicator. dst must be connected with w:majority, so that the checkpoint does not
// get ahead of the data on failover.
func New(src, dst *mongo.Client, cfg Config) *Replicator {
	if cfg.DstDB == "" {
		cfg.DstDB = cfg.DB
	}
	applyDrops := make(map[string]bool, len(cfg.ApplyDrops))
	for _, ns := range cfg.ApplyDrops {
		applyDrops[ns] = true
	}
	return &Replicator{
		src: src, dst: dst, cfg: cfg, applyDrops: applyDrops,
		lastLog: time.Now(), lastTraffic: cfg.Traffic.Snapshot(),
		owner: newOwner(), leaseTTL: defaultLeaseTTL, leaseRenew: defaultLeaseRenew,
		stateEvery: defaultStateEvery, machineEvery: defaultMachineEvery,
		st: Status{DB: cfg.DB, DstDB: cfg.DstDB, Started: time.Now(), Lag: -1, State: StateStarting},
	}
}

// Applied returns the number of DML operations applied on the target.
func (r *Replicator) Applied() int64 { return r.applied.Load() }

// Run acquires the lease of the target database, opens the stream and works until an error or until
// the context is canceled. The lease is renewed in its own goroutine; a lost lease stops Run.
// On return the lease is not released (a repeated Run will pick it up): Release releases it.
// The unsaved tail of the previous run is dropped: it will be read again from the checkpoint.
func (r *Replicator) Run(ctx context.Context) (retErr error) {
	if r.cfg.DB == "" {
		return errors.New("source database is not set")
	}
	// "stopped": on a temporary error main will change it to "retry" at once (SetRetry)
	defer func() { r.stopped(ctx, retErr) }()
	r.pending = batch{}
	// on an error too: if Run fails time after time, the lag in the log still grows
	defer r.logProgress(ctx)

	acquired := time.Now()
	ours, err := r.acquireLease(ctx)
	if err != nil {
		return err
	}
	if !ours {
		r.retakeState()
	}
	r.leaseOK.Store(&acquired)
	runCtx, cancel := context.WithCancelCause(ctx)
	renewed := make(chan struct{})
	go func() {
		defer close(renewed)
		r.renewLease(runCtx, cancel)
	}()
	// on a panic too: the renewal goroutine does not outlive Run
	defer func() {
		cancel(nil)
		<-renewed
	}()

	err = r.stream(runCtx)
	// Run was canceled by the lease, not by the caller: the cause matters more than the error of
	// the canceled operation
	if cause := context.Cause(runCtx); cause != nil && ctx.Err() == nil {
		return cause
	}
	return err
}
