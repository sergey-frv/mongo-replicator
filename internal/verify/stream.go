package verify

import (
	"context"
	"fmt"
	"time"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
)

// streamPipeline is the verification stream: the events of the reserved checkpoint collection are
// filtered out, as in the replicator (rename always passes), and only the key, the time and the
// namespaces remain of an event: the verification does not need the documents, so there is no
// updateLookup either.
var streamPipeline = mongo.Pipeline{
	{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
		bson.D{{Key: "ns.coll", Value: bson.D{{Key: "$ne", Value: replicator.CheckpointColl}}}},
		bson.D{{Key: "operationType", Value: "rename"}},
	}}}}},
	{{Key: "$project", Value: bson.D{
		{Key: "operationType", Value: 1},
		{Key: "ns", Value: 1},
		{Key: "documentKey._id", Value: 1},
		{Key: "clusterTime", Value: 1},
		{Key: "to", Value: 1},
	}}},
}

type namespace struct {
	DB   string `bson:"db"`
	Coll string `bson:"coll"`
}

func (n namespace) String() string { return n.DB + "." + n.Coll }

// streamEvent holds the fields of a verification stream event (streamPipeline).
type streamEvent struct {
	OperationType string         `bson:"operationType"`
	ClusterTime   bson.Timestamp `bson:"clusterTime"`
	NS            namespace      `bson:"ns"`
	To            *namespace     `bson:"to"` // only for rename
	DocumentKey   struct {
		ID bson.RawValue `bson:"_id"`
	} `bson:"documentKey"`
}

// streamMsg is an event or an advance of the stream (token is the token after it), or a stream error.
type streamMsg struct {
	ev    *streamEvent
	token bson.Raw
	err   error
}

// openStream opens the stream of the source database from the primary: from the token, from the
// time since, or, if there is neither, from the current moment.
func (v *Verifier) openStream(ctx context.Context, token bson.Raw, since uint32) (*mongo.ChangeStream, error) {
	opts := options.ChangeStream().SetShowExpandedEvents(true).SetMaxAwaitTime(time.Second)
	switch {
	case token != nil:
		opts.SetResumeAfter(token)
	case since > 0:
		opts.SetStartAtOperationTime(&bson.Timestamp{T: since})
	}
	db := v.src.Database(v.cfg.DB, options.Database().SetReadPreference(readpref.Primary()))
	cs, err := db.Watch(ctx, streamPipeline, opts)
	if err != nil {
		return nil, v.streamErr(err)
	}
	return cs, nil
}

// streamErr returns the stream error; falling out of the oplog window is ErrHistoryLost.
func (v *Verifier) streamErr(err error) error {
	if replicator.IsHistoryLost(err) {
		pos := v.files.position
		if pos == "" {
			pos = "the position file"
		}
		return fmt.Errorf("%w: delete %s and start with a later --since: %w", ErrHistoryLost, pos, err)
	}
	return fmt.Errorf("verification stream: %w", err)
}

// readStream reads the stream and sends events and token advances to out until ctx is canceled; a
// stream error is the last message. The caller closes the stream.
func readStream(ctx context.Context, cs *mongo.ChangeStream, out chan<- streamMsg) {
	for {
		var m streamMsg
		if cs.TryNext(ctx) {
			m.ev = &streamEvent{}
			if err := cs.Decode(m.ev); err != nil {
				m = streamMsg{err: fmt.Errorf("decode event: %w", err)}
			}
		} else if err := cs.Err(); err != nil {
			m.err = err
		} else if ctx.Err() != nil {
			return
		}
		if m.err == nil {
			m.token = cs.ResumeToken()
		}
		select {
		case out <- m:
		case <-ctx.Done():
			return
		}
		if m.err != nil {
			return
		}
	}
}

// onStream takes a stream message into account: the event in the queue, the token and the time in
// the position and in the mark of the stream (after the event: the checks whose wait for the mark
// has ended see it in the queue).
func (v *Verifier) onStream(m streamMsg) error {
	if m.err != nil {
		return v.streamErr(m.err)
	}
	t := bson.Timestamp{}
	if m.ev != nil {
		v.onEvent(m.ev)
		t = m.ev.ClusterTime
		if m.ev.OperationType == "invalidate" {
			return nil // the stream cannot be continued from the token of invalidate (260)
		}
	}
	if m.token == nil {
		return nil
	}
	v.token = m.token
	if tt, err := replicator.TokenTime(m.token); err == nil {
		t = tt
	}
	if t.After(v.streamTime) {
		v.streamTime = t
		v.stream.set(t)
	}
	return nil
}

// onEvent puts the key of a DML event into the queue and takes DDL into account.
func (v *Verifier) onEvent(ev *streamEvent) {
	ns := ev.NS.String()
	switch ev.OperationType {
	case "insert", "update", "replace", "delete":
		id := ev.DocumentKey.ID
		switch {
		case v.cfg.IDs != "":
			if v.q.has(ns, id) {
				v.q.add(ns, id, ev.ClusterTime)
			}
		case !sampled(id, v.cfg.Sample):
			v.counts.SampledOut++ // events, not keys: the keys are not remembered
		default:
			v.q.add(ns, id, ev.ClusterTime)
		}
	case "create":
		v.created[ev.NS.Coll] = true
	case "drop":
		v.dropColl(ns)
	case "rename":
		if ev.To == nil || ev.To.DB != v.cfg.DB {
			v.dropColl(ns) // to another database: the collection is no longer here
			return
		}
		v.q.rename(ns, ev.To.String(), ev.ClusterTime)
		if v.created[ev.NS.Coll] {
			delete(v.created, ev.NS.Coll)
			v.created[ev.To.Coll] = true
		}
	case "dropDatabase", "invalidate":
		if !v.ended {
			log.Info().Str("op", ev.OperationType).Msg("verification stream ended: waiting until the queued keys are checked")
		}
		v.ended = true
		// there will be no more events: the checks do not wait for the stream
		v.stream.set(maxTS)
	}
}

// dropColl handles a dropped collection: its waiting keys are unverified.
func (v *Verifier) dropColl(ns string) {
	for _, it := range v.q.drop(ns) {
		v.addUnverified(it.ns, it.id, reasonDrop, nil, nil)
	}
}
