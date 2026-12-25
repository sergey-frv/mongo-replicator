package replicator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

// The checkpoint is stored on the target, in the reserved collection of the target database itself:
// it advances only after the data has been written successfully, permissions on a single database
// are enough on the target, and the checkpoint is deleted together with the data. There is one
// document in the collection (its _id is ckptID).
const (
	ckptColl = "_replicator_checkpoint"
	ckptID   = "checkpoint"
)

// CheckpointColl is the reserved collection of the checkpoint in the target database: it is not
// part of the database schema, verification skips it.
const CheckpointColl = ckptColl

// ckpt reads the checkpoint only from the primary and does not inherit the read preference from the
// target URI: a stale token from a lagging secondary would repeat a rename with dropTarget over the
// already applied state and would destroy the target collection.
func (r *Replicator) ckpt() *mongo.Collection { return ckptOn(r.dst, r.cfg.DstDB) }

// ckptOn is the reserved collection of the checkpoint of the target database dstDB, read from the primary.
func ckptOn(dst *mongo.Client, dstDB string) *mongo.Collection {
	return dst.Database(dstDB).Collection(ckptColl,
		options.Collection().SetReadPreference(readpref.Primary()))
}

// checkpoint is the saved position; an empty Token means there is no checkpoint (the document may
// have been created by acquiring the lease, without a position).
type checkpoint struct {
	Token       bson.Raw       `bson:"token"`
	DB          string         `bson:"db"`     // source database the token was saved for
	DstDB       string         `bson:"dst_db"` // target database the events were applied to
	ClusterTime bson.Timestamp `bson:"clusterTime"`
}

// dbs is the pair of databases the checkpoint was saved for.
func (c checkpoint) dbs() dbPair { return dbPair{src: c.DB, dst: c.DstDB} }

func (r *Replicator) loadCheckpoint(ctx context.Context) (checkpoint, error) {
	return readCheckpoint(ctx, r.ckpt())
}

// readCheckpoint reads the checkpoint document; no document means an empty checkpoint.
func readCheckpoint(ctx context.Context, coll *mongo.Collection) (checkpoint, error) {
	var c checkpoint
	err := coll.FindOne(ctx, bson.M{"_id": ckptID}).Decode(&c)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return checkpoint{}, nil
	}
	return c, err
}

// AppliedPosition is the time of the applied position in the checkpoint of the database pair
// srcDB → dstDB on the target dst (read from the primary). Everything written on the source
// strictly before ts is applied on the target; events with a time equal to ts may be applied only
// in part: the token is also saved in the middle of a group of events with the same clusterTime (a
// transaction, a batch delete). So a comparison with the position must be strict: event t is
// applied if t < ts. ok=false means that there is no document or it has no position (the document
// was created by acquiring the lease). A checkpoint of another pair of databases gives
// ErrDBMismatch.
func AppliedPosition(ctx context.Context, dst *mongo.Client, srcDB, dstDB string) (ts bson.Timestamp, ok bool, err error) {
	c, err := readCheckpoint(ctx, ckptOn(dst, dstDB))
	if err != nil {
		return bson.Timestamp{}, false, fmt.Errorf("read checkpoint: %w", err)
	}
	if c.Token == nil {
		return bson.Timestamp{}, false, nil
	}
	if err := checkDBs(c.dbs(), dbPair{src: srcDB, dst: dstDB}); err != nil {
		return bson.Timestamp{}, false, err
	}
	ts = c.appliedAt()
	return ts, !ts.IsZero(), nil
}

// appliedAt is the time of the applied position: from the token, or, if the token cannot be parsed,
// clusterTime, which was recorded from the last event at the time of saving.
func (c checkpoint) appliedAt() bson.Timestamp {
	if ts, err := TokenTime(c.Token); err == nil {
		return ts
	}
	return c.ClusterTime
}

func (r *Replicator) saveToken(ctx context.Context, token bson.Raw) error {
	if len(token) == 0 || bytes.Equal(token, r.saved) {
		return nil // nothing to save: the stream has not advanced
	}
	// clusterTime is the time of the applied position: everything before the token is already on the target
	ts, tsErr := TokenTime(token)
	if tsErr != nil {
		log.Debug().Err(tsErr).Msg("token time not parsed, clusterTime is taken from the last event")
		ts = r.lastTS
		// there have been no events since the restart yet: do not move the position back and do not
		// reset it to zero
		if ts.Before(r.appliedTS) {
			ts = r.appliedTS
		}
	}
	// no upsert: the document was created by acquiring the lease; owner is not overwritten
	res, err := r.ckpt().UpdateOne(ctx,
		bson.M{"_id": ckptID, "owner": r.owner},
		bson.M{"$set": bson.M{
			"token":       token,
			"clusterTime": ts,
			"updatedAt":   time.Now().UTC(),
			"db":          r.cfg.DB,
			"dst_db":      r.cfg.DstDB,
		}})
	if err != nil {
		return err
	}
	if res.MatchedCount == 0 {
		return r.leaseLostErr()
	}
	r.saved = token
	r.appliedTS = ts
	return nil
}

// dbPair is the source database and the target database.
type dbPair struct{ src, dst string }

// checkDBs compares the pair of databases in the checkpoint with the requested one.
func checkDBs(saved, want dbPair) error {
	if saved != want {
		return fmt.Errorf("%w: checkpoint has %q → %q, requested %q → %q",
			ErrDBMismatch, saved.src, saved.dst, want.src, want.dst)
	}
	return nil
}
