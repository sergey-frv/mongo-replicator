package replicator

import (
	"context"
	"fmt"
	"regexp"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// tempCollRe matches the names that MongoDB itself generates: tmp.agg_out.<UUID> ($out, mapReduce),
// tmpXXXXX.renameCollection (a move between databases), tmpXXXXX.convertToCapped.<coll>.
// The patterns are exact, not prefixes: a user collection tmp.agg_out.archive does not fall under
// the exception.
// tmp.mr.* is not needed: on sources 6.0+ mapReduce runs through aggregation.
var tempCollRe = regexp.MustCompile(`^(tmp\.agg_out\.[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$|` +
	`tmp[A-Za-z0-9]{5}\.(renameCollection|convertToCapped\.(?s:.+))$)`)

// isTempColl reports whether the collection is a temporary collection of MongoDB itself: its drop
// (for example, after a failed $out) is applied without permission. Not the whole "tmp" prefix:
// tmp.backup is a user collection.
func isTempColl(name string) bool {
	return tempCollRe.MatchString(name)
}

// dropAllowed decides whether to apply the drop of a collection: true for a temporary collection,
// one allowed by --apply-drop, or a view on the target (for example, from the full load; it holds
// no data); false if the collection is not on the target (view, time series): there is nothing to
// lose; otherwise it returns *DropError.
func (r *Replicator) dropAllowed(ctx context.Context, db *mongo.Database, ev *event) (bool, error) {
	if isTempColl(ev.NS.Coll) || r.applyDrops[ev.NS.String()] {
		return true, nil
	}
	specs, err := db.ListCollectionSpecifications(ctx, bson.M{"name": ev.NS.Coll})
	if err != nil {
		return false, fmt.Errorf("drop %s: check collection on the target: %w", r.nsName(ev.NS), err)
	}
	if len(specs) == 0 {
		log.Warn().Str("ns", ev.NS.String()).
			Msgf("drop %s: no such collection on the target (view/time series or already dropped)", r.nsName(ev.NS))
		return false, nil
	}
	if specs[0].Type == "view" {
		return true, nil
	}
	return false, &DropError{NS: ev.NS.String()}
}

// applyDDL carries over schema changes. "Already exists" / "already gone" errors are ignored: they
// mean a repeated apply after a restart.
func (r *Replicator) applyDDL(ctx context.Context, ev *event) error {
	if r.ddlHook != nil {
		r.ddlHook()
	}
	// before the lease check: the error is permanent, such a rename is never sent to the target
	if ev.OperationType == "rename" && (ev.NS.Coll == ckptColl || ev.To != nil && ev.To.Coll == ckptColl) {
		return fmt.Errorf("rename %s → %v: %w", ev.NS, ev.To, ErrReservedCollection)
	}
	// drop and rename with dropTarget are irreversible: after a pause between commit and the DDL
	// the lease could have passed to another process. drop and dropIndexes go to the target several
	// times and check the lease again before each mutation as well
	if err := r.checkLease(); err != nil {
		return err
	}
	db := r.dst.Database(r.cfg.DstDB)
	var err error

	switch ev.OperationType {
	case "drop":
		apply, allowErr := r.dropAllowed(ctx, db, ev)
		if allowErr != nil {
			return allowErr
		}
		if !apply {
			r.noteDDL(ev, "not on the target, skipped")
			return nil
		}
		// dropAllowed went to the target: check again before the irreversible drop
		if leaseErr := r.checkLease(); leaseErr != nil {
			return leaseErr
		}
		err = db.Collection(ev.NS.Coll).Drop(ctx)

	case "dropDatabase":
		// never allowed: data remains on the target, a new full load is needed
		return &DropError{NS: ev.NS.DB, Database: true}

	case "rename":
		if ev.To == nil {
			return fmt.Errorf("rename %s: event has no to field", ev.NS)
		}
		err = runCommand(ctx, r.dst.Database("admin"), bson.D{
			{Key: "renameCollection", Value: r.dstNS(ev.NS).String()},
			{Key: "to", Value: r.dstNS(*ev.To).String()},
			{Key: "dropTarget", Value: true},
		})

	case "create":
		// Options (view, capped, validator, collation, timeseries) are not carried over: some of
		// them differ between versions. Create an ordinary collection and warn if there were
		// non-default options on the source.
		if _, lookupErr := ev.OpDesc.LookupErr("viewOn"); lookupErr == nil {
			log.Warn().Str("ns", ev.NS.String()).Str("desc", ev.OpDesc.String()).
				Msg("view is not created automatically")
			r.noteDDL(ev, "view, skipped")
			return nil
		}
		if elems, _ := ev.OpDesc.Elements(); len(elems) > 1 { // besides idIndex
			log.Warn().Str("ns", ev.NS.String()).Str("desc", ev.OpDesc.String()).
				Msg("collection created without the source options, check it manually")
		}
		err = db.CreateCollection(ctx, ev.NS.Coll)

	case "createIndexes":
		err = runCommand(ctx, db, bson.D{
			{Key: "createIndexes", Value: ev.NS.Coll},
			{Key: "indexes", Value: ev.OpDesc.Lookup("indexes")},
		})

	case "dropIndexes":
		specs, valuesErr := ev.OpDesc.Lookup("indexes").Array().Values()
		if valuesErr != nil {
			return fmt.Errorf("dropIndexes %s: %w", r.nsName(ev.NS), valuesErr)
		}
		for _, spec := range specs {
			if leaseErr := r.checkLease(); leaseErr != nil {
				return leaseErr
			}
			name := spec.Document().Lookup("name").StringValue()
			err = runCommand(ctx, db, bson.D{
				{Key: "dropIndexes", Value: ev.NS.Coll},
				{Key: "index", Value: name},
			})
			if err != nil && !hasCode(err, codeNamespaceNotFound, codeIndexNotFound) {
				break
			}
		}

	default:
		// modify (collMod), shardCollection, refineCollectionShardKey and so on
		log.Warn().Str("op", ev.OperationType).Str("ns", ev.NS.String()).Str("desc", ev.OpDesc.String()).
			Msg("event is not supported and was skipped")
		r.noteDDL(ev, "not supported, skipped")
		return nil
	}

	if hasCode(err, codeNamespaceNotFound, codeIndexNotFound, codeNamespaceExists) {
		r.noteDDL(ev, ddlDetails(ev))
		return nil
	}
	if err != nil {
		return fmt.Errorf("%s %s: %w", ev.OperationType, r.nsName(ev.NS), err)
	}
	r.noteDDL(ev, ddlDetails(ev))
	l := log.Info().Str("op", ev.OperationType).Str("ns", ev.NS.String())
	if ev.To != nil {
		l = l.Str("to", ev.To.String())
	}
	if r.cfg.DstDB != r.cfg.DB {
		l = l.Str("dst", r.dstNS(ev.NS).String())
	}
	if ev.OperationType == "drop" && r.applyDrops[ev.NS.String()] {
		l.Msg("drop applied because of --apply-drop")
		return nil
	}
	l.Msg("DDL applied")
	return nil
}

// runCommand runs a DDL command with w:majority. RunCommand does not use the write concern of the
// client, and without it the DDL may be rolled back on failover, while the checkpoint that follows
// it (w:majority) survives.
func runCommand(ctx context.Context, db *mongo.Database, cmd bson.D) error {
	cmd = append(cmd, bson.E{Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}})
	return db.RunCommand(ctx, cmd).Err()
}
