package replicator

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// batch accumulates operations by collection. The order within a collection is preserved, between
// collections it does not matter.
type batch struct {
	order  []namespace
	ops    map[namespace][]mongo.WriteModel
	n      int
	counts OpCounts // by event kind: the models of insert/update/replace are the same (replace-upsert)
}

// add adds the operation of an event op (insert, update, replace, delete).
func (b *batch) add(ns namespace, op string, m mongo.WriteModel) {
	if b.ops == nil {
		b.ops = make(map[namespace][]mongo.WriteModel)
	}
	if _, seen := b.ops[ns]; !seen {
		b.order = append(b.order, ns)
	}
	b.ops[ns] = append(b.ops[ns], m)
	b.n++
	switch op {
	case "insert":
		b.counts.Ins++
	case "update":
		b.counts.Upd++
	case "replace":
		b.counts.Rep++
	case "delete":
		b.counts.Del++
	}
}

// flush applies the accumulated operations on the target.
func (r *Replicator) flush(ctx context.Context) error {
	for _, ns := range r.pending.order {
		// before each collection: writing a batch that spans many collections takes long
		if err := r.checkLease(); err != nil {
			return err
		}
		_, err := r.dst.Database(r.cfg.DstDB).Collection(ns.Coll).
			BulkWrite(ctx, r.pending.ops[ns], options.BulkWrite().SetOrdered(true))
		if err != nil {
			return fmt.Errorf("bulk write to %s: %w", r.nsName(ns), err)
		}
	}
	r.applied.Add(int64(r.pending.n))
	if bi := batchInfo(&r.pending, time.Now()); bi != nil {
		r.update(func(s *Status) { s.LastBatch = bi })
	}
	r.pending = batch{}
	return nil
}

// dstNS is the target namespace for a source collection.
func (r *Replicator) dstNS(ns namespace) namespace {
	return namespace{DB: r.cfg.DstDB, Coll: ns.Coll}
}

// nsName is the source ns for errors; if the target database is different, with the target ns.
func (r *Replicator) nsName(ns namespace) string {
	if r.cfg.DstDB == r.cfg.DB {
		return ns.String()
	}
	return ns.String() + " (on the target " + r.dstNS(ns).String() + ")"
}
