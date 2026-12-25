package verify

import (
	"bytes"
	"cmp"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	// queueLimit is the soft limit of keys in the queue: when it is reached, the stream is read only
	// while a check waits for its time (see loop), otherwise not until the queue shrinks.
	queueLimit = 100_000
	// maxBatch is the limit of _id values in one $in batch.
	maxBatch = 500
	// maxTries is the number of hot verdicts in a row after which the key is unverified.
	maxTries = 5
)

// Reasons why a key is unverified.
const (
	reasonDrop = "drop" // the collection was dropped
	reasonHot  = "hot"  // the source was changing during each of the maxTries checks
	// reasonStopped: --ids was stopped (by a signal or an error) before the key was checked
	reasonStopped = "stopped"
)

// key is the key of the queue: the namespace and the exact raw _id (type and bytes of the value).
// If the collation of the collection is not simple, different strings can match by $in, so the key
// is the bytes, not the value.
type key struct {
	ns string
	id string
}

func keyOf(ns string, id bson.RawValue) key {
	return key{ns: ns, id: idKey(id)}
}

// idKey is the exact raw _id: the type and the bytes of the value.
func idKey(id bson.RawValue) string {
	return string(append([]byte{byte(id.Type)}, id.Value...))
}

// item is a key in the queue or being checked.
type item struct {
	ns    string
	id    bson.RawValue
	first bson.Timestamp // the earliest unchecked event; readiness is determined by it
	last  bson.Timestamp // the latest event before the start of the check
	tries int            // hot verdicts in a row

	busy    bool             // being checked
	events  []bson.Timestamp // events that arrived during the check
	movedAt bson.Timestamp   // time of a rename of the collection during the check; zero means there was none
	dropped bool             // the collection was dropped during the check
}

// note takes into account an event of a key waiting in the queue.
func (it *item) note(t bson.Timestamp) {
	if t.Before(it.first) {
		it.first = t
	}
	if t.After(it.last) {
		it.last = t
	}
}

// compareItems is the order in which keys are given out for checking: by first, then by collection
// and _id (like idKey: the type, then the bytes of the value, without allocating memory), so that
// the order does not depend on the map iteration.
func compareItems(a, b *item) int {
	return cmp.Or(
		a.first.Compare(b.first),
		cmp.Compare(a.ns, b.ns),
		cmp.Compare(a.id.Type, b.id.Type),
		bytes.Compare(a.id.Value, b.id.Value),
	)
}

// batch is a batch of ready keys of one collection.
type batch struct {
	ns    string
	items []*item
}

// queue holds the keys changed after the start of the verification and not checked yet. It is not
// safe for concurrent use: one goroutine owns it.
type queue struct {
	size  int // limit of a batch
	limit int // limit of keys
	items map[key]*item
	// floor is the lower bound of first of the waiting keys: next with a position not later than it
	// does not go through the queue (the loop calls next on every stream event)
	floor bson.Timestamp
}

// newQueue returns a queue with batches of up to min(maxBatch, rate): a batch always fits into the
// capacity of the limiter.
func newQueue(rate int) *queue {
	return &queue{size: min(maxBatch, rate), limit: queueLimit, items: map[key]*item{}}
}

// len is the number of keys in the queue and being checked.
func (q *queue) len() int { return len(q.items) }

// has reports whether the key is in the queue or being checked.
func (q *queue) has(ns string, id bson.RawValue) bool {
	_, ok := q.items[keyOf(ns, id)]
	return ok
}

// anyBefore reports whether there is a key (in the queue or being checked) with first strictly
// earlier than t.
func (q *queue) anyBefore(t bson.Timestamp) bool {
	for _, it := range q.items {
		if it.first.Before(t) {
			return true
		}
	}
	return false
}

// full reports whether the limit is reached: the stream is then read only while a check waits for its
// time (see loop), otherwise not until the queue shrinks.
func (q *queue) full() bool { return len(q.items) >= q.limit }

// add takes into account an event of the key with the time t. A key being checked accumulates
// events separately: from them the verdict decides whether the source changed in the window, and
// done decides whether to return the key to the queue.
func (q *queue) add(ns string, id bson.RawValue, t bson.Timestamp) {
	k := keyOf(ns, id)
	switch it := q.items[k]; {
	case it == nil:
		q.items[k] = &item{ns: ns, id: id, first: t, last: t}
		q.lower(t)
	case it.busy:
		it.events = append(it.events, t)
	default:
		it.note(t)
		q.lower(t)
	}
}

// lower takes into account a waiting key with first = t in the lower bound floor.
func (q *queue) lower(t bson.Timestamp) {
	if t.Before(q.floor) {
		q.floor = t
	}
}

// next returns a batch of ready keys: first is strictly earlier than pos (the checkpoint position:
// everything strictly before it is applied; events with the time pos may be applied only in part).
// The collection of the batch is the one with the earliest ready key; the keys are ordered by
// compareItems, at most size of them. The keys of the batch become keys being checked. false means
// that there are no ready keys.
func (q *queue) next(pos bson.Timestamp) (batch, bool) {
	if !q.floor.Before(pos) {
		return batch{}, false
	}
	var ready []*item
	for _, it := range q.items {
		if !it.busy && it.first.Before(pos) {
			ready = append(ready, it)
		}
	}
	if len(ready) == 0 {
		q.floor = pos // all waiting keys are not earlier than pos
		return batch{}, false
	}
	oldest := slices.MinFunc(ready, compareItems)
	ready = slices.DeleteFunc(ready, func(it *item) bool { return it.ns != oldest.ns })
	slices.SortFunc(ready, compareItems)
	ready = ready[:min(len(ready), q.size)]
	for _, it := range ready {
		it.busy = true
	}
	return batch{ns: oldest.ns, items: ready}, true
}

// eventIn reports whether a key being checked had an event in (t1, t2]: among those that arrived
// during the check, or in the interval [first, last] before it. The time of the events before the
// check is usually not later than T1, because the stream returns only majority writes and T1 is the
// time of a later majority read, but the interval is taken into account as a whole: the separate
// events in it are not stored.
func (q *queue) eventIn(it *item, t1, t2 bson.Timestamp) bool {
	if !it.first.After(t2) && it.last.After(t1) {
		return true
	}
	return slices.ContainsFunc(it.events, func(t bson.Timestamp) bool {
		return t.After(t1) && !t.After(t2)
	})
}

// done finishes the check of a key with the verdict r, T1 = t1. The key returns to the queue if an
// event of it later than T1 is known (first is the earliest such event), if the verdict is hot (the
// attempt is counted), or if the collection was renamed during the check (its documents are now
// under the new name). It returns the reason if the key became unverified, otherwise "".
func (q *queue) done(it *item, r result, t1 bson.Timestamp) string {
	k := keyOf(it.ns, it.id)
	if q.items[k] == it {
		delete(q.items, k)
	}
	if it.dropped {
		return reasonDrop
	}
	tries := 0
	if r == hot {
		tries = it.tries + 1
		if tries >= maxTries {
			return reasonHot
		}
	}
	first, ok := it.firstAfter(t1)
	switch {
	case ok:
	case !it.movedAt.IsZero():
		first, ok = it.movedAt, true
	case r == hot:
		// the source was changing, but no event later than T1 has arrived: retry at once, the
		// checkpoint is already past T1
		first, ok = t1, true
	}
	if ok {
		q.requeue(k, &item{ns: it.ns, id: it.id, first: first, last: it.lastEvent(first), tries: tries})
	}
	return ""
}

// back returns a key being checked to the queue without a verdict (a read error): the attempt is
// not counted, the events of the check are merged into the key. It returns reasonDrop if the
// collection was dropped during the check, otherwise "".
func (q *queue) back(it *item) string {
	k := keyOf(it.ns, it.id)
	if q.items[k] == it {
		delete(q.items, k)
	}
	if it.dropped {
		return reasonDrop
	}
	q.requeue(k, it.waiting())
	return ""
}

// waiting returns a copy of the key as one waiting in the queue: the events that arrived during the
// check are taken into account in first and last.
func (it *item) waiting() *item {
	w := &item{ns: it.ns, id: it.id, first: it.first, last: it.last, tries: it.tries}
	for _, e := range it.events {
		w.note(e)
	}
	return w
}

// snapshot returns the keys in the queue and being checked as waiting ones (waiting), ordered by
// compareItems: for the position file.
func (q *queue) snapshot() []*item {
	out := make([]*item, 0, len(q.items))
	for _, it := range q.items {
		out = append(out, it.waiting())
	}
	slices.SortFunc(out, compareItems)
	return out
}

// firstAfter returns the earliest known event of the key later than t.
func (it *item) firstAfter(t bson.Timestamp) (bson.Timestamp, bool) {
	var first bson.Timestamp
	ok := false
	for _, e := range append([]bson.Timestamp{it.first, it.last}, it.events...) {
		if e.After(t) && (!ok || e.Before(first)) {
			first, ok = e, true
		}
	}
	return first, ok
}

// lastEvent returns the latest known event of the key, not earlier than floor.
func (it *item) lastEvent(floor bson.Timestamp) bson.Timestamp {
	last := floor
	for _, e := range append([]bson.Timestamp{it.last}, it.events...) {
		if e.After(last) {
			last = e
		}
	}
	return last
}

// requeue puts a waiting key under k, merging it with the one already there.
func (q *queue) requeue(k key, it *item) {
	have := q.items[k]
	switch {
	case have == nil:
		q.items[k] = it
		q.lower(it.first)
	case have.busy:
		have.events = append(have.events, it.first, it.last)
	default:
		have.note(it.first)
		have.note(it.last)
		have.tries = max(have.tries, it.tries)
		q.lower(it.first)
	}
}

// rename moves the keys of the from collection to the to collection: after the rename the documents
// live in to on both sides. A key being checked gets the rename with the time t as an event and
// after the verdict returns to the queue under the new name. If there is already a key under the
// new name, they are merged; if both are being checked, the renamed one is no longer tracked, and
// its done will merge the result with the remaining one.
func (q *queue) rename(from, to string, t bson.Timestamp) {
	var moved []*item
	for k, it := range q.items {
		if it.ns == from {
			delete(q.items, k)
			moved = append(moved, it)
		}
	}
	for _, it := range moved {
		it.ns = to
		if it.busy {
			it.events = append(it.events, t)
			it.movedAt = t
		}
		k := keyOf(to, it.id)
		have := q.items[k]
		switch {
		case have == nil:
			q.items[k] = it
		case !it.busy:
			if have.busy {
				// that one is checking the document that the to collection had before the rename:
				// after the verdict it will return to the queue with the time of the rename,
				// otherwise the document of the from collection would remain unchecked
				have.events = append(have.events, t)
				have.movedAt = t
			}
			q.requeue(k, it)
		case !have.busy:
			it.events = append(it.events, have.first, have.last)
			q.items[k] = it
		}
	}
}

// drop removes the keys of a dropped collection and returns those that were waiting in the queue:
// they are unverified with the reason reasonDrop. The keys being checked are no longer tracked (new
// events of the same key in the recreated collection will enter the queue anew), their done will
// return reasonDrop.
func (q *queue) drop(ns string) []*item {
	var gone []*item
	for k, it := range q.items {
		if it.ns != ns {
			continue
		}
		delete(q.items, k)
		if it.busy {
			it.dropped = true
			continue
		}
		gone = append(gone, it)
	}
	slices.SortFunc(gone, compareItems)
	return gone
}
