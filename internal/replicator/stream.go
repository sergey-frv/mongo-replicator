package replicator

import (
	"context"
	"fmt"
	"time"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// streamPipeline filters out the events of the reserved collection ckptColl (the source has it if
// the source was the target during a reverse replication) and removes updateDescription from the
// events: the replicator needs only fullDocument, and with both of them an event of a large
// document exceeds 16 MB (BSONObjectTooLarge). rename always passes: a rename to the reserved name
// or from it is stopped by applyDDL. Events without ns.coll (dropDatabase, invalidate) are let
// through by $ne.
var streamPipeline = mongo.Pipeline{
	{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
		bson.D{{Key: "ns.coll", Value: bson.D{{Key: "$ne", Value: ckptColl}}}},
		bson.D{{Key: "operationType", Value: "rename"}},
	}}}}},
	{{Key: "$unset", Value: "updateDescription"}},
}

// stream reads the stream from the checkpoint (or StartTS) and applies the events on the target.
func (r *Replicator) stream(ctx context.Context) error {
	opts := options.ChangeStream().
		SetFullDocument(options.UpdateLookup).
		SetShowExpandedEvents(true).
		SetBatchSize(int32(r.cfg.BatchSize)). //nolint:gosec // main limits BatchSize to the range of int32
		SetMaxAwaitTime(time.Second)

	ck, err := r.loadCheckpoint(ctx)
	switch {
	case err != nil:
		return fmt.Errorf("read checkpoint: %w", err)
	case ck.Token != nil:
		if dbErr := checkDBs(ck.dbs(), dbPair{src: r.cfg.DB, dst: r.cfg.DstDB}); dbErr != nil {
			return dbErr
		}
		opts.SetResumeAfter(ck.Token)
		if r.appliedTS.IsZero() {
			// after a restart the lag is known at once, even before the first save
			r.appliedTS = ck.appliedAt()
		}
		log.Info().Msg("resuming from the checkpoint")
	case r.cfg.StartTS > 0:
		opts.SetStartAtOperationTime(&bson.Timestamp{T: r.cfg.StartTS})
		log.Info().Time("from", time.Unix(int64(r.cfg.StartTS), 0).UTC()).Msg("no checkpoint, starting from start-ts")
	default:
		return ErrNoStartPoint
	}
	// after the check of the database pair: with a wrong --db the state file is not touched
	r.startState()

	// A database-level stream requires permissions only on that database.
	log.Info().Str("db", r.cfg.DB).Msg("opening a database-level change stream")
	cs, err := r.src.Database(r.cfg.DB).Watch(ctx, streamPipeline, opts)
	if err != nil {
		return fmt.Errorf("open change stream: %w", err)
	}
	defer cs.Close(context.Background()) //nolint:errcheck // the stream is closed on exit, the error does not matter
	r.streamOpened()

	var lastToken bson.Raw
	commit := func() error {
		// also when idle: an empty flush does not check the lease, but the checkpoint advances
		if err := r.checkLease(); err != nil {
			return err
		}
		if err := r.flush(ctx); err != nil {
			return err
		}
		if err := r.saveToken(ctx, lastToken); err != nil {
			return fmt.Errorf("save checkpoint: %w", err)
		}
		return nil
	}

	for {
		if cs.TryNext(ctx) {
			var ev event
			if err := cs.Decode(&ev); err != nil {
				return fmt.Errorf("decode event: %w", err)
			}
			r.lastTS = ev.ClusterTime
			if err := checkNS(r.cfg, &ev); err != nil {
				return err
			}

			switch ev.OperationType {
			case "insert", "replace", "update", "delete":
				if m, ok := toModel(&ev); ok {
					r.pending.add(ev.NS, ev.OperationType, m)
				}
				lastToken = ev.ID
				// A batch is written by size or when the server response has been read to the end: with a
				// steady flow more frequent than maxAwaitTime there are no empty getMores, and without the
				// second condition the target would lag behind by up to BatchSize events.
				if r.pending.n >= r.cfg.BatchSize || cs.RemainingBatchLength() == 0 {
					if err := commit(); err != nil {
						return err
					}
				}
			case "invalidate":
				// In a database-level stream invalidate follows dropDatabase, and the replicator has
				// already stopped on dropDatabase (or on the drop of collections before it): this
				// branch is for some other source of invalidate. Its token is not saved: the server
				// rejects resumeAfter with it (260).
				if err := commit(); err != nil {
					return err
				}
				return ErrStreamInvalidated
			default:
				// DDL: first everything accumulated, then the schema change itself, and the
				// checkpoint right away: repeating rename/drop after a restart is dangerous.
				if err := commit(); err != nil {
					return err
				}
				if err := r.applyDDL(ctx, &ev); err != nil {
					return err
				}
				// the permission is one-time: cross it out at once, before the checkpoint (see
				// applyDrops)
				if ev.OperationType == "drop" {
					delete(r.applyDrops, ev.NS.String())
				}
				lastToken = ev.ID
				if err := r.saveToken(ctx, lastToken); err != nil {
					return fmt.Errorf("save checkpoint: %w", err)
				}
			}
		} else {
			if err := cs.Err(); err != nil {
				return fmt.Errorf("change stream: %w", err)
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// The batch from the server has been read to the end. The stream token advances on "empty"
			// getMores too, so the checkpoint does not become stale even when there are no events.
			if t := cs.ResumeToken(); t != nil {
				lastToken = t
			}
			if err := commit(); err != nil {
				return err
			}
		}

		r.logProgress(ctx)
		r.logMachine(ctx)
	}
}

// checkNS checks that the event belongs to the source database. invalidate has no ns.
func checkNS(cfg Config, ev *event) error {
	if ev.OperationType == "invalidate" {
		return nil
	}
	if ev.NS.DB != cfg.DB {
		return fmt.Errorf("%w: %s %s, stream of database %q", ErrForeignNamespace, ev.OperationType, ev.NS, cfg.DB)
	}
	if ev.To != nil && ev.To.DB != cfg.DB {
		return fmt.Errorf("%w: %s %s → %s, stream of database %q", ErrForeignNamespace, ev.OperationType, ev.NS, ev.To, cfg.DB)
	}
	return nil
}
