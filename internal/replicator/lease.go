package replicator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Lease of the target database: the checkpoint document holds the owner (owner) and the expiry time
// (lease_until, by the clock of the target server). A second process for the same target database
// does not start while the lease is alive; a crashed process loses it after leaseTTL.
const (
	defaultLeaseTTL   = 60 * time.Second
	defaultLeaseRenew = 10 * time.Second
)

// ErrLeaseHeld means that another process replicates the target database: its lease has not expired yet.
var ErrLeaseHeld = errors.New("target database lease is held")

// ErrLeaseLost means that another process took the lease, or the checkpoint document was deleted:
// to continue writing could mean two processes writing at once.
var ErrLeaseLost = errors.New("target database lease is lost")

// errLeaseExpiring means that renewal has been failing for longer than 2/3 of the TTL: writing
// stops before another process can take the lease. Temporary: a repeated Run will acquire it again.
var errLeaseExpiring = errors.New("lease is not being renewed and expires soon")

// newOwner is the lease owner, one per Replicator instance: hostname:pid:<8 hex>.
// The random part tells apart containers with the same hostname and PID 1.
func newOwner() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	var b [4]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read does not return an error
	return fmt.Sprintf("%s:%d:%s", host, os.Getpid(), hex.EncodeToString(b[:]))
}

func leaseHeldErr(dst, owner string, until time.Time) error {
	return fmt.Errorf("%w: database %s is already replicated by %s, lease until %s",
		ErrLeaseHeld, dst, owner, until.UTC().Format(time.RFC3339))
}

// leaseExpiring reports whether more than 2/3 of the TTL has passed since the last successful renewal.
func leaseExpiring(lastOK, now time.Time, ttl time.Duration) bool {
	return leaseElapsed(lastOK, now) > ttl*2/3
}

// leaseElapsed is the time since the last successful renewal: the larger of the monotonic and the
// wall-clock time. The Linux monotonic clock stands still while the host sleeps or the VM is
// paused, but the lease on the target keeps expiring during that time; the wall clock falls behind
// when the clock is set back. Setting it forward causes an unnecessary self-stop, which is a
// temporary error, not two processes writing at once.
func leaseElapsed(lastOK, now time.Time) time.Duration {
	return max(now.Sub(lastOK), now.Round(0).Sub(lastOK.Round(0)))
}

// leaseUntil is the expression for the lease expiry time: server time + TTL. The clocks of
// processes on different hosts may differ, so the expiry time and its check use only $$NOW.
func (r *Replicator) leaseUntil() bson.M {
	return bson.M{"$add": bson.A{"$$NOW", r.leaseTTL.Milliseconds()}}
}

// acquireLease acquires the lease of the target database: a free one (without an owner), our own or
// an expired one. The server does not accept $expr in the filter of an upsert, so this takes two
// steps: an update of the existing document, then an upsert for a missing one. If another process
// holds a live lease, the upsert inserts a document with the same _id and gets E11000.
// ours means that before the acquisition the owner in the document was this process: nobody else
// has owned the database since its previous acquisition (for a released lease, an expired lease of
// another process and a new lease it is false).
func (r *Replicator) acquireLease(ctx context.Context) (ours bool, _ error) {
	update := mongo.Pipeline{{{Key: "$set", Value: bson.M{"owner": r.owner, "lease_until": r.leaseUntil()}}}}
	existing := bson.M{"_id": ckptID, "$or": bson.A{
		bson.M{"owner": bson.M{"$exists": false}},
		bson.M{"owner": r.owner},
		bson.M{"$expr": bson.M{"$lt": bson.A{"$lease_until", "$$NOW"}}},
	}}
	free := bson.M{"_id": ckptID, "owner": bson.M{"$exists": false}}
	for retried := false; ; retried = true {
		var prev struct {
			Owner string `bson:"owner"`
		}
		// findAndModify returns the document before the change: the previous owner comes in the
		// same request
		err := r.ckpt().FindOneAndUpdate(ctx, existing, update,
			options.FindOneAndUpdate().SetProjection(bson.M{"owner": 1})).Decode(&prev)
		if err == nil {
			return prev.Owner == r.owner, nil
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return false, fmt.Errorf("acquire lease: %w", err)
		}
		_, err = r.ckpt().UpdateOne(ctx, free, update, options.UpdateOne().SetUpsert(true))
		if err == nil {
			return false, nil
		}
		if !mongo.IsDuplicateKeyError(err) {
			return false, fmt.Errorf("acquire lease: %w", err)
		}
		var cur struct {
			Owner      string    `bson:"owner"`
			LeaseUntil time.Time `bson:"lease_until"`
		}
		findErr := r.ckpt().FindOne(ctx, bson.M{"_id": ckptID}).Decode(&cur)
		switch {
		case findErr != nil && !errors.Is(findErr, mongo.ErrNoDocuments):
			return false, fmt.Errorf("acquire lease: read owner: %w", findErr)
		case cur.Owner != "":
			return false, leaseHeldErr(r.cfg.DstDB, cur.Owner, cur.LeaseUntil)
		case retried:
			return false, fmt.Errorf("acquire lease: %w", err)
		}
		// the owner released the lease between the requests: one more attempt
	}
}

// checkLease returns errLeaseExpiring if the lease is not acquired or more than 2/3 of the TTL has
// passed since the last successful renewal. It is also called before every write to the target
// (BulkWrite of a collection, DDL): a process that stood still for longer than the lease term
// (SIGSTOP, VM migration) must not manage, while the renewal goroutine has not noticed the loss
// yet, to write over the process that took the lease. The check is on the client side: a stop
// between the check and sending the operation is a residual risk (README), only a check on the
// server can close it.
func (r *Replicator) checkLease() error {
	p := r.leaseOK.Load()
	if p == nil {
		return fmt.Errorf("%w: lease is not acquired", errLeaseExpiring)
	}
	lastOK, now := *p, time.Now()
	if leaseExpiring(lastOK, now, r.leaseTTL) {
		return fmt.Errorf("%w: last renewed %s ago", errLeaseExpiring,
			leaseElapsed(lastOK, now).Round(time.Second))
	}
	return nil
}

// renewLease renews the lease every leaseRenew while ctx is alive. It runs in its own goroutine:
// renewal does not wait for long operations of Run (createIndexes on a large collection). If the
// lease was taken, it cancels Run with ErrLeaseLost; if renewal has been failing for longer than
// 2/3 of the TTL, with errLeaseExpiring. Successful renewals are recorded in leaseOK.
func (r *Replicator) renewLease(ctx context.Context, cancel context.CancelCauseFunc) {
	t := time.NewTicker(r.leaseRenew)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		sent := time.Now()
		err := r.renewOnce(ctx)
		switch {
		case err == nil:
			r.leaseOK.Store(&sent)
		case ctx.Err() != nil:
			return
		case errors.Is(err, ErrLeaseLost):
			cancel(err)
			return
		default:
			log.Warn().Err(err).Msg("lease renewal failed, retrying")
			if expErr := r.checkLease(); expErr != nil {
				cancel(expErr)
				return
			}
		}
	}
}

// renewOnce is a single renewal. The request is limited by the renewal interval, so that a hung
// network does not delay the expiry check.
func (r *Replicator) renewOnce(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, r.leaseRenew)
	defer cancel()
	res, err := r.ckpt().UpdateOne(ctx,
		bson.M{"_id": ckptID, "owner": r.owner},
		mongo.Pipeline{{{Key: "$set", Value: bson.M{"lease_until": r.leaseUntil()}}}})
	if err != nil {
		return err
	}
	if res.MatchedCount == 0 {
		return r.leaseLostErr()
	}
	return nil
}

func (r *Replicator) leaseLostErr() error {
	return fmt.Errorf("%w: this process no longer holds the lease of database %s (we are %s)", ErrLeaseLost, r.cfg.DstDB, r.owner)
}

// Release releases the lease and stops the writer of the state file. A document without a position
// (the start failed: no --start-ts, wrong --dst-db) is deleted, so as not to leave it on the
// target. The last write of the file happens only if a renewal has confirmed the lease, and before
// the lease is released: otherwise the database is replicated by another process, possibly from the
// same machine and into the same file, and a lease released before the write would let the
// successor read the file without the last counters. Call it after Run returns; a repeated call and
// a call without an acquired lease are harmless.
func (r *Replicator) Release(ctx context.Context) error {
	if r.stopState() && r.renewOnce(ctx) == nil {
		r.writeStateFile()
	}
	res, err := r.ckpt().DeleteOne(ctx,
		bson.M{"_id": ckptID, "owner": r.owner, "token": bson.M{"$exists": false}})
	if err != nil {
		return fmt.Errorf("release lease: %w", err)
	}
	if res.DeletedCount > 0 {
		return nil
	}
	if _, err := r.ckpt().UpdateOne(ctx,
		bson.M{"_id": ckptID, "owner": r.owner},
		bson.M{"$unset": bson.M{"owner": "", "lease_until": ""}}); err != nil {
		return fmt.Errorf("release lease: %w", err)
	}
	return nil
}
