package verify

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// itemView is a key of a batch in a form for comparison: an int32 _id and the times in seconds.
type itemView struct {
	id          int32
	first, last uint32
	tries       int
}

// batchView is a batch in a form for comparison.
type batchView struct {
	ns  string
	ids []int32
}

func at(sec uint32) bson.Timestamp { return bson.Timestamp{T: sec} }

// addAll takes into account the events of a key with an int32 _id at the moments secs.
func addAll(t *testing.T, q *queue, ns string, id int32, secs ...uint32) {
	t.Helper()
	for _, s := range secs {
		q.add(ns, rawID(t, id), at(s))
	}
}

// takeNext takes the next batch, there must be one.
func takeNext(t *testing.T, q *queue, pos uint32) batch {
	t.Helper()
	b, ok := q.next(at(pos))
	require.True(t, ok, "no ready batch at position %d", pos)
	return b
}

func viewsOf(b batch) []itemView {
	vs := make([]itemView, 0, len(b.items))
	for _, it := range b.items {
		vs = append(vs, itemView{id: it.id.Int32(), first: it.first.T, last: it.last.T, tries: it.tries})
	}
	return vs
}

func batchViewOf(b batch) batchView {
	v := batchView{ns: b.ns}
	for _, it := range b.items {
		v.ids = append(v.ids, it.id.Int32())
	}
	return v
}

// failHot takes the only ready key n times and finishes the check with a hot verdict at T1 = t1; it
// returns the reasons from done.
func failHot(t *testing.T, q *queue, n int, t1 uint32) []string {
	t.Helper()
	reasons := make([]string, 0, n)
	for range n {
		b := takeNext(t, q, t1+1)
		reasons = append(reasons, q.done(b.items[0], hot, at(t1)))
	}
	return reasons
}

func TestNewQueueBatchSize(t *testing.T) {
	tests := []struct {
		name string
		rate int
		want int
	}{
		{name: "rate below 500", rate: 200, want: 200},
		{name: "rate above 500", rate: 1000, want: 500},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			q := newQueue(tc.rate)

			assert.Equal(t, tc.want, q.size)
		})
	}
}

func TestQueueDedup(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 20, 10, 30)

	b := takeNext(t, q, 100)

	assert.Equal(t, 1, q.len())
	assert.Equal(t, []itemView{{id: 1, first: 10, last: 30}}, viewsOf(b))
}

func TestQueueReadyByFirst(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10, 20, 30, 40)

	b := takeNext(t, q, 11)

	assert.Equal(t, []itemView{{id: 1, first: 10, last: 40}}, viewsOf(b), "frequent events do not delay readiness")
}

func TestQueueNotReadyAtPosition(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)

	_, ok := q.next(at(10))

	assert.False(t, ok, "position equal to first: events with this time may be applied only in part")
}

func TestQueueBatchesByCollection(t *testing.T) {
	q := newQueue(2)
	addAll(t, q, "db.b", 1, 5)
	addAll(t, q, "db.a", 1, 10)
	addAll(t, q, "db.a", 2, 12)
	addAll(t, q, "db.a", 3, 11)
	addAll(t, q, "db.b", 2, 20)
	addAll(t, q, "db.c", 1, 200)

	b1 := takeNext(t, q, 100)
	b2 := takeNext(t, q, 100)
	b3 := takeNext(t, q, 100)
	_, more := q.next(at(100))

	assert.Equal(t,
		[]batchView{
			{ns: "db.b", ids: []int32{1, 2}},
			{ns: "db.a", ids: []int32{1, 3}},
			{ns: "db.a", ids: []int32{2}},
		},
		[]batchView{batchViewOf(b1), batchViewOf(b2), batchViewOf(b3)})
	assert.False(t, more, "db.c is not ready yet")
	assert.Equal(t, 6, q.len(), "keys being checked stay in the queue")
}

func TestQueueLimit(t *testing.T) {
	q := newQueue(500)
	q.limit = 2
	addAll(t, q, "db.a", 1, 10, 20)
	fullAfterOne := q.full()

	addAll(t, q, "db.a", 2, 10)

	assert.False(t, fullAfterOne, "one key with a limit of 2")
	assert.True(t, q.full())
}

func TestQueueEventDuringCheckRequeued(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)
	b := takeNext(t, q, 100)
	addAll(t, q, "db.a", 1, 50, 30, 45)

	reason := q.done(b.items[0], matched, at(40))

	assert.Empty(t, reason)
	assert.Equal(t, []itemView{{id: 1, first: 45, last: 50}}, viewsOf(takeNext(t, q, 100)),
		"first is the earliest event after T1=40")
}

func TestQueueEventBeforeT1Settles(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)
	b := takeNext(t, q, 100)
	addAll(t, q, "db.a", 1, 30)

	reason := q.done(b.items[0], defect, at(40))

	assert.Empty(t, reason)
	assert.Equal(t, 0, q.len(), "the event before T1=40 is covered by the S1 read")
}

func TestQueueEventIn(t *testing.T) {
	tests := []struct {
		name           string
		before, during []uint32
		want           bool
	}{
		{name: "no events", before: []uint32{5}, want: false},
		{name: "equal to T1", before: []uint32{5}, during: []uint32{10}, want: false},
		{name: "inside the window", before: []uint32{5}, during: []uint32{15}, want: true},
		{name: "equal to T2", before: []uint32{5}, during: []uint32{20}, want: true},
		{name: "after T2", before: []uint32{5}, during: []uint32{25}, want: false},
		{name: "interval before the check overlaps the window", before: []uint32{5, 15}, want: true},
		{name: "interval before the check is after the window", before: []uint32{25, 30}, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			q := newQueue(500)
			addAll(t, q, "db.a", 1, tc.before...)
			b := takeNext(t, q, 100)
			addAll(t, q, "db.a", 1, tc.during...)

			got := q.eventIn(b.items[0], at(10), at(20))

			assert.Equal(t, tc.want, got)
		})
	}
}

func TestQueueRename(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)
	addAll(t, q, "db.a", 2, 11)
	addAll(t, q, "db.b", 2, 5)

	q.rename("db.a", "db.b", at(20))

	b := takeNext(t, q, 100)
	assert.Equal(t, "db.b", b.ns)
	assert.Equal(t, []itemView{{id: 2, first: 5, last: 11}, {id: 1, first: 10, last: 10}}, viewsOf(b))
	assert.Equal(t, 2, q.len(), "keys with the same name merged")
}

func TestQueueRenameDuringCheck(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)
	b := takeNext(t, q, 100)
	q.rename("db.a", "db.b", at(30))

	reason := q.done(b.items[0], matched, at(40))

	assert.Empty(t, reason)
	next := takeNext(t, q, 100)
	assert.Equal(t, "db.b", next.ns)
	assert.Equal(t, []itemView{{id: 1, first: 30, last: 30}}, viewsOf(next),
		"checked under the old name: repeated under the new one after rename")
}

func TestQueueDrop(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)
	addAll(t, q, "db.a", 2, 20)
	addAll(t, q, "db.b", 1, 15)
	busy := takeNext(t, q, 11)

	gone := q.drop("db.a")
	reason := q.done(busy.items[0], matched, at(40))

	assert.Equal(t, batchView{ns: "db.a", ids: []int32{2}}, batchViewOf(batch{ns: "db.a", items: gone}),
		"waiting keys become unverified")
	assert.Equal(t, reasonDrop, reason, "key being checked")
	assert.Equal(t, 1, q.len(), "the db.b key is left")
}

func TestQueueDropThenRecreate(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)
	busy := takeNext(t, q, 100)
	q.drop("db.a")
	addAll(t, q, "db.a", 1, 50)

	reason := q.done(busy.items[0], matched, at(40))

	assert.Equal(t, reasonDrop, reason)
	assert.Equal(t, []itemView{{id: 1, first: 50, last: 50}}, viewsOf(takeNext(t, q, 100)),
		"the key of the recreated collection is queued again")
}

func TestQueueHotRetryFromEvent(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)
	b := takeNext(t, q, 100)
	addAll(t, q, "db.a", 1, 45)

	reason := q.done(b.items[0], hot, at(40))

	assert.Empty(t, reason)
	assert.Equal(t, []itemView{{id: 1, first: 45, last: 45, tries: 1}}, viewsOf(takeNext(t, q, 100)))
}

func TestQueueHotGivesUp(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)

	reasons := failHot(t, q, 5, 40)

	assert.Equal(t, []string{"", "", "", "", reasonHot}, reasons)
	assert.Equal(t, 0, q.len())
}

func TestQueueHas(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)
	takeNext(t, q, 100)
	addAll(t, q, "db.a", 2, 20)

	assert.True(t, q.has("db.a", rawID(t, int32(1))), "key being checked")
	assert.True(t, q.has("db.a", rawID(t, int32(2))), "waiting key")
	assert.False(t, q.has("db.b", rawID(t, int32(1))), "same _id of another collection")
}

func TestQueueAnyBefore(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)
	takeNext(t, q, 100)
	addAll(t, q, "db.a", 2, 20)

	assert.True(t, q.anyBefore(at(11)), "key being checked with first=10")
	assert.False(t, q.anyBefore(at(10)), "first=10 is not before 10")
}

// A read error: the key returns without an attempt, the events of the check are taken into account.
func TestQueueBack(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)
	b := takeNext(t, q, 100)
	b.items[0].tries = 2
	addAll(t, q, "db.a", 1, 50, 30)

	reason := q.back(b.items[0])

	assert.Empty(t, reason)
	assert.Equal(t, []itemView{{id: 1, first: 10, last: 50, tries: 2}}, viewsOf(takeNext(t, q, 100)))
}

func TestQueueBackDropped(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)
	b := takeNext(t, q, 100)
	q.drop("db.a")

	reason := q.back(b.items[0])

	assert.Equal(t, reasonDrop, reason)
	assert.Equal(t, 0, q.len())
}

// A snapshot for the position file: the keys being checked are saved as waiting, with the events of
// the check.
func TestQueueSnapshot(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)
	takeNext(t, q, 100)
	addAll(t, q, "db.a", 1, 40)
	addAll(t, q, "db.a", 2, 5, 20)

	got := q.snapshot()

	assert.Equal(t, []itemView{{id: 2, first: 5, last: 20}, {id: 1, first: 10, last: 40}},
		viewsOf(batch{items: got}))
	assert.False(t, got[1].busy, "a key being checked is waiting in the snapshot")
}

// Without ready keys next remembers the position and does not go through the queue until a key earlier than
// it appears: a new key, one that returned from a check, and an advance of the position.
func TestQueueNextFloor(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 20)
	_, readyBefore := q.next(at(10))

	addAll(t, q, "db.a", 2, 5)

	assert.False(t, readyBefore, "key with first=20 at position 10")
	assert.Equal(t, batchView{ns: "db.a", ids: []int32{2}}, batchViewOf(takeNext(t, q, 10)), "new key before the position")
	assert.Equal(t, batchView{ns: "db.a", ids: []int32{1}}, batchViewOf(takeNext(t, q, 21)), "the position moved")
}

func TestQueueNextFloorRequeue(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 20)
	b := takeNext(t, q, 30)
	addAll(t, q, "db.a", 1, 25)
	_, readyDuringCheck := q.next(at(30))

	reason := q.done(b.items[0], matched, at(22))

	assert.False(t, readyDuringCheck, "key being checked")
	assert.Empty(t, reason)
	assert.Equal(t, []itemView{{id: 1, first: 25, last: 25}}, viewsOf(takeNext(t, q, 30)),
		"returned to the queue with the event after T1=22")
}

// A renamed key being checked lands on a waiting one under the new name: the waiting one is
// absorbed, the key will return to the queue with the time of the rename.
func TestQueueRenameBusyOntoWaiting(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)
	b := takeNext(t, q, 100)
	addAll(t, q, "db.b", 1, 5)
	q.rename("db.a", "db.b", at(30))

	reason := q.done(b.items[0], matched, at(40))

	assert.Empty(t, reason)
	next := takeNext(t, q, 100)
	assert.Equal(t, "db.b", next.ns)
	assert.Equal(t, []itemView{{id: 1, first: 30, last: 30}}, viewsOf(next))
	assert.Equal(t, 1, q.len())
}

// A waiting key is renamed onto a key being checked: that one was checking the document from before
// the rename and will return to the queue with the time of the rename, although the events of the
// waiting one are before T1.
func TestQueueRenameWaitingOntoBusy(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.b", 1, 2)
	addAll(t, q, "db.a", 1, 3)
	b := takeNext(t, q, 10)
	q.rename("db.a", "db.b", at(30))

	reason := q.done(b.items[0], matched, at(12))

	assert.Empty(t, reason)
	next := takeNext(t, q, 100)
	assert.Equal(t, "db.b", next.ns)
	assert.Equal(t, []itemView{{id: 1, first: 30, last: 30}}, viewsOf(next), "the document from db.a was not checked under db.b")
	assert.Equal(t, 1, q.len())
}

// Both keys are being checked: the renamed one is no longer tracked, its done is merged with the
// remaining one, and that one will return to the queue if its T1 is earlier than the rename.
func TestQueueRenameBothBusy(t *testing.T) {
	q := newQueue(500)
	addAll(t, q, "db.a", 1, 10)
	moved := takeNext(t, q, 100)
	addAll(t, q, "db.b", 1, 5)
	stayed := takeNext(t, q, 100)
	q.rename("db.a", "db.b", at(30))

	movedReason := q.done(moved.items[0], matched, at(40))
	stayedReason := q.done(stayed.items[0], matched, at(20))

	assert.Empty(t, movedReason)
	assert.Empty(t, stayedReason)
	next := takeNext(t, q, 100)
	assert.Equal(t, "db.b", next.ns)
	assert.Equal(t, []itemView{{id: 1, first: 30, last: 30}}, viewsOf(next), "rename is later than T1=20 of the remaining key")
	assert.Equal(t, 1, q.len())
}
