//go:build integration

package verify

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
)

// runTimeout is how long to wait for Run to return: checking a key takes a poll of the checkpoint
// once a second and a wait for the stream.
const runTimeout = 60 * time.Second

// itConfig is a verification of the pair of databases with the same name db, starting from since.
func itConfig(db string, since bson.Timestamp) Config {
	return Config{DB: db, DstDB: db, Since: since.T, Rate: 200, Sample: 1, SrcURI: srcURI, DstURI: dstURI}
}

// verifyRun is Run in a goroutine; cleanup cancels it and waits for it to return.
type verifyRun struct {
	t      *testing.T
	v      *Verifier
	cancel context.CancelFunc
	done   chan struct{}
	rep    Report
	err    error
}

func startVerify(t *testing.T, cfg Config) *verifyRun {
	t.Helper()
	return startVerifier(t, New(srcClient, dstClient, cfg))
}

// startVerifier is startVerify for an already created verification: its fields are changed before
// the start, otherwise there is a race with Run.
func startVerifier(t *testing.T, v *Verifier) *verifyRun {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	vr := &verifyRun{t: t, v: v, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(vr.done)
		vr.rep, vr.err = vr.v.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-vr.done:
		case <-time.After(runTimeout):
			assert.Fail(t, "Run did not return after cancellation")
		}
	})
	return vr
}

// wait waits until Run returns.
func (vr *verifyRun) wait() (Report, error) {
	vr.t.Helper()
	select {
	case <-vr.done:
	case <-time.After(runTimeout):
		require.FailNow(vr.t, "Run did not return")
	}
	return vr.rep, vr.err
}

// stop cancels Run and waits until it returns.
func (vr *verifyRun) stop() (Report, error) {
	vr.t.Helper()
	vr.cancel()
	return vr.wait()
}

// until waits for a snapshot of the loop for which cond is true. A return of Run ends the wait and
// fails the test.
func (vr *verifyRun) until(cond func(status) bool, msg string) {
	vr.t.Helper()
	v, done := vr.v, vr.done
	exited := false
	require.Eventually(vr.t, func() bool {
		select {
		case <-done:
			exited = true // end the wait: Run will not change the snapshot anymore
			return true
		default:
		}
		return cond(v.status())
	}, runTimeout, 50*time.Millisecond, msg)
	require.False(vr.t, exited, "Run returned too early (%s): %v", msg, vr.err)
}

// pulse writes a no-op to the source oplog every 100 ms and calls fn with its time (nil means no
// call), until the end of the test: the verification stream advances without waiting for the no-op
// that the server writes once in 10 s.
func pulse(t *testing.T, fn func(context.Context, bson.Timestamp) error) {
	t.Helper()
	name := t.Name()
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
			}
			ts, err := appendSrcNote(name)
			if !assert.NoError(t, err, "no-op in the source oplog") {
				return
			}
			if fn != nil {
				ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
				err = fn(ctx, ts)
				cancel()
				if !assert.NoError(t, err) {
					return
				}
			}
		}
	}()
	t.Cleanup(func() {
		close(stop)
		<-done
	})
}

// tickSrc: the source time advances every 100 ms.
func tickSrc(t *testing.T) {
	t.Helper()
	pulse(t, nil)
}

// followCkpt: the checkpoint of db follows the source time every 100 ms: a "replicator" without a
// lag, the test prepares the target data itself.
func followCkpt(t *testing.T, db string) {
	t.Helper()
	pulse(t, func(ctx context.Context, ts bson.Timestamp) error { return setCkpt(ctx, db, ts) })
}

// doc is a document of the collection items.
func doc(id any, v string) bson.D { return bson.D{{Key: "_id", Value: id}, {Key: "v", Value: v}} }

// insert inserts documents into db.items.
func insert(ctx context.Context, t *testing.T, c *mongo.Client, db string, docs ...any) {
	t.Helper()
	_, err := c.Database(db).Collection("items").InsertMany(ctx, docs)
	require.NoError(t, err)
}

// setV changes the field v of the document id in db.items.
func setV(ctx context.Context, t *testing.T, c *mongo.Client, db string, id any, v string) {
	t.Helper()
	_, err := c.Database(db).Collection("items").UpdateOne(ctx, bson.M{"_id": id}, bson.M{"$set": bson.M{"v": v}})
	require.NoError(t, err)
}

// srcAt performs a write to db.items of the source and returns its time.
func srcAt(ctx context.Context, t *testing.T, db string, write func(context.Context, *mongo.Collection) error) bson.Timestamp {
	t.Helper()
	sess, err := srcClient.StartSession()
	require.NoError(t, err)
	defer sess.EndSession(ctx)
	require.NoError(t, write(mongo.NewSessionContext(ctx, sess), srcClient.Database(db).Collection("items")))
	return *sess.OperationTime()
}

// Documents changed after --since and copied to the target match; --until-caught-up finishes the
// verification.
func TestIntegrationVerifyMatch(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	since := srcNow(t)
	insert(ctx, t, srcClient, db, doc(1, "a"), doc(2, "a"), doc(3, "a"))
	setV(ctx, t, srcClient, db, 2, "b")
	insert(ctx, t, dstClient, db, doc(1, "a"), doc(2, "b"), doc(3, "a"))
	followCkpt(t, db)
	cfg := itConfig(db, since)
	cfg.UntilCaughtUp = true

	rep, err := startVerify(t, cfg).wait()

	require.NoError(t, err)
	assert.Equal(t, counts{Checked: 3, Matched: 3}, rep.counts)
	assert.True(t, rep.Clean(), "no defects")
}

// A document corrupted on the target and one missing there are defects; the report has both
// documents and the differing fields.
func TestIntegrationVerifyCorrupt(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	since := srcNow(t)
	insert(ctx, t, srcClient, db, doc(1, "a"), doc(2, "a"))
	insert(ctx, t, dstClient, db, doc(1, "b"))
	followCkpt(t, db)
	cfg := itConfig(db, since)
	cfg.UntilCaughtUp = true
	cfg.StateDir = t.TempDir()

	rep, err := startVerify(t, cfg).wait()

	require.NoError(t, err)
	assert.Equal(t, counts{Checked: 2, Defects: 2}, rep.counts)
	got, err := readReport(rep.DefectsFile)
	require.NoError(t, err)
	src1, dst1 := `{"_id":{"$numberInt":"1"},"v":"a"}`, `{"_id":{"$numberInt":"1"},"v":"b"}`
	src2 := `{"_id":{"$numberInt":"2"},"v":"a"}`
	assert.Equal(t, report{
		{NS: db + ".items", ID: json.RawMessage(`{"$numberInt":"1"}`), Reason: "differs: v", Src: &src1, Dst: &dst1},
		{NS: db + ".items", ID: json.RawMessage(`{"$numberInt":"2"}`), Reason: "missing on the target", Src: &src2},
	}, got)
}

// A document was inserted and deleted on the source but remained on the target: it is extra.
func TestIntegrationVerifyExtraOnTarget(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	since := srcNow(t)
	insert(ctx, t, srcClient, db, doc(1, "a"))
	_, err := srcClient.Database(db).Collection("items").DeleteOne(ctx, bson.M{"_id": 1})
	require.NoError(t, err)
	insert(ctx, t, dstClient, db, doc(1, "a"))
	followCkpt(t, db)
	cfg := itConfig(db, since)
	cfg.UntilCaughtUp = true
	cfg.StateDir = t.TempDir()

	rep, err := startVerify(t, cfg).wait()

	require.NoError(t, err)
	assert.Equal(t, counts{Checked: 1, Defects: 1}, rep.counts)
	got, err := readReport(rep.DefectsFile)
	require.NoError(t, err)
	dst := `{"_id":{"$numberInt":"1"},"v":"a"}`
	assert.Equal(t, report{{NS: db + ".items", ID: json.RawMessage(`{"$numberInt":"1"}`), Reason: "extra on the target", Dst: &dst}}, got)
}

// A document was on both sides before --since and was deleted on the source after it, but the
// deletion was not applied on the target.
func TestIntegrationVerifyDeleteMissed(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	insert(ctx, t, srcClient, db, doc(1, "a"), doc(2, "a"))
	insert(ctx, t, dstClient, db, doc(1, "a"), doc(2, "a"))
	since := srcNow(t)
	_, err := srcClient.Database(db).Collection("items").DeleteOne(ctx, bson.M{"_id": 1})
	require.NoError(t, err)
	followCkpt(t, db)
	cfg := itConfig(db, since)
	cfg.UntilCaughtUp = true

	rep, err := startVerify(t, cfg).wait()

	require.NoError(t, err)
	assert.Equal(t, counts{Checked: 1, Defects: 1}, rep.counts, "only the document deleted after --since is checked")
}

// A key with a time equal to the checkpoint position is not checked: events with this time may be
// applied only in part. With a position strictly greater, it is checked.
func TestIntegrationVerifyWaitsCheckpoint(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	since := srcNow(t)
	t0 := srcAt(ctx, t, db, func(ctx context.Context, c *mongo.Collection) error {
		_, err := c.InsertOne(ctx, doc(1, "a"))
		return err
	})
	insert(ctx, t, dstClient, db, doc(1, "a"))
	writeCkpt(t, db, t0)
	tickSrc(t)
	vr := startVerify(t, itConfig(db, since))
	vr.until(func(s status) bool { return s.queue == 1 }, "the key is in the queue")

	v := vr.v
	assert.Never(t, func() bool { return v.status().inflight > 0 }, 2*time.Second, 50*time.Millisecond,
		"the key was taken for a check at a checkpoint position equal to its time")
	assert.Equal(t, status{queue: 1}, v.status())

	followCkpt(t, db)
	vr.until(func(s status) bool { return s.Matched == 1 }, "the key is checked after the checkpoint moved")
	rep, err := vr.stop()
	require.NoError(t, err)
	assert.Equal(t, counts{Checked: 1, Matched: 1}, rep.counts)
}

// --sample 0.5: of the _id values 1..10, 4 and 8 get into the sample (sha256 of _id), the other
// events are discarded.
func TestIntegrationVerifySample(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	since := srcNow(t)
	docs := []any{
		doc(int32(1), "a"), doc(int32(2), "a"), doc(int32(3), "a"), doc(int32(4), "a"), doc(int32(5), "a"),
		doc(int32(6), "a"), doc(int32(7), "a"), doc(int32(8), "a"), doc(int32(9), "a"), doc(int32(10), "a"),
	}
	insert(ctx, t, srcClient, db, docs...)
	insert(ctx, t, dstClient, db, docs...)
	followCkpt(t, db)
	cfg := itConfig(db, since)
	cfg.UntilCaughtUp = true
	cfg.Sample = 0.5

	rep, err := startVerify(t, cfg).wait()

	require.NoError(t, err)
	assert.Equal(t, counts{Checked: 2, Matched: 2, SampledOut: 8}, rep.counts)
}

// --ids rechecks the keys from a report file without a position file and --since; its reports do
// not overwrite the reports of the main verification.
func TestIntegrationVerifyIDs(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	insert(ctx, t, srcClient, db, doc(1, "a"), doc(2, "a"), doc(3, "a"))
	insert(ctx, t, dstClient, db, doc(1, "a"), doc(2, "b"), doc(3, "b"))
	ids := filepath.Join(t.TempDir(), "defects.json")
	var r report
	require.NoError(t, r.add(db+".items", rawID(t, 1), "differs: v", nil, nil))
	require.NoError(t, r.add(db+".items", rawID(t, 2), "differs: v", nil, nil))
	require.NoError(t, writeReport(ids, r))
	followCkpt(t, db)
	// live writes during the recheck: the events of a key that is not in the file do not enter the
	// queue (otherwise _id 3 would be one more defect)
	pulse(t, func(ctx context.Context, ts bson.Timestamp) error {
		_, err := srcClient.Database(db).Collection("items").
			UpdateOne(ctx, bson.M{"_id": 3}, bson.M{"$set": bson.M{"n": ts.T}})
		return err
	})
	cfg := itConfig(db, bson.Timestamp{})
	cfg.IDs = ids
	cfg.StateDir = t.TempDir()

	rep, err := startVerify(t, cfg).wait()

	require.NoError(t, err)
	assert.Equal(t, counts{Checked: 2, Matched: 1, Defects: 1}, rep.counts)
	files, _, err := positionPaths(cfg.StateDir, db, dstURI)
	require.NoError(t, err)
	assert.Regexp(t, `\.ids\.defects\.json$`, rep.DefectsFile)
	assert.FileExists(t, rep.DefectsFile)
	assert.NoFileExists(t, files.defects, "report of the main verification")
	assert.NoFileExists(t, files.position, "the position file")
}

// --ids stopped before the key was checked (the checkpoint stands still): an error, not a result, and the key
// is in the unverified report, otherwise it would be lost: --ids has no position file.
func TestIntegrationVerifyIDsStopped(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	insert(ctx, t, srcClient, db, doc(1, "a"))
	insert(ctx, t, dstClient, db, doc(1, "a"))
	ids := filepath.Join(t.TempDir(), "defects.json")
	var r report
	require.NoError(t, r.add(db+".items", rawID(t, 1), "differs: v", nil, nil))
	require.NoError(t, writeReport(ids, r))
	writeCkpt(t, db, srcNow(t))
	cfg := itConfig(db, bson.Timestamp{})
	cfg.IDs = ids
	cfg.StateDir = t.TempDir()
	vr := startVerify(t, cfg)
	vr.until(func(s status) bool { return s.ckptWaiting == 1 }, "S1 is read, the check waits for the checkpoint")

	rep, err := vr.stop()

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, counts{Unverified: 1}, rep.counts)
	got, err := readReport(rep.UnverifiedFile)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, reportEntry{NS: db + ".items", ID: json.RawMessage(`{"$numberInt":"1"}`), Reason: "stopped"}, got[0])
}

// The soft limit of the queue: when the queue is full, the stream is still read as long as a check
// waits for its time, otherwise the key being checked would wait for the stream forever.
func TestIntegrationVerifyQueueFull(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	since := srcNow(t)
	insert(ctx, t, srcClient, db, doc(1, "a"), doc(2, "a"))
	insert(ctx, t, dstClient, db, doc(1, "a"), doc(2, "a"))
	followCkpt(t, db)
	cfg := itConfig(db, since)
	cfg.UntilCaughtUp = true
	v := New(srcClient, dstClient, cfg)
	v.q.limit = 1

	rep, err := startVerifier(t, v).wait()

	require.NoError(t, err)
	assert.Equal(t, counts{Checked: 2, Matched: 2}, rep.counts)
}

// ABA: a document is changed and changed back between S1 and S2, and the target has the
// intermediate state (updateLookup of the replicator): not a defect, the key is checked again.
func TestIntegrationVerifyABA(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	since := srcNow(t)
	insert(ctx, t, srcClient, db, doc(1, "A"))
	insert(ctx, t, dstClient, db, doc(1, "A"))
	writeCkpt(t, db, srcNow(t))
	tickSrc(t)
	vr := startVerify(t, itConfig(db, since))
	vr.until(func(s status) bool { return s.ckptWaiting == 1 }, "S1 is read, the check waits for the checkpoint")

	setV(ctx, t, srcClient, db, 1, "B")
	e2 := srcAt(ctx, t, db, func(ctx context.Context, c *mongo.Collection) error {
		_, err := c.UpdateOne(ctx, bson.M{"_id": 1}, bson.M{"$set": bson.M{"v": "A"}})
		return err
	})
	setV(ctx, t, dstClient, db, 1, "B")
	writeCkpt(t, db, e2) // everything strictly before the second change is applied: B on the target
	vr.until(func(s status) bool { return s.Checked == 1 }, "first verdict")
	setV(ctx, t, dstClient, db, 1, "A")
	followCkpt(t, db)
	vr.until(func(s status) bool { return s.Matched == 1 }, "repeated check")

	rep, err := vr.stop()
	require.NoError(t, err)
	assert.Equal(t, counts{Checked: 2, Matched: 1}, rep.counts, "a hot verdict and a match, no defect")
}

// A transaction: events of two documents with the same clusterTime. A checkpoint position equal to
// it does not mean that both are applied (the token is also saved in the middle of a group): the
// keys wait for a position strictly greater.
func TestIntegrationVerifyTransaction(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	since := srcNow(t)
	tx := srcAt(ctx, t, db, func(ctx context.Context, c *mongo.Collection) error {
		_, err := mongo.SessionFromContext(ctx).WithTransaction(ctx, func(ctx context.Context) (any, error) {
			return c.InsertMany(ctx, []any{doc(1, "a"), doc(2, "a")})
		})
		return err
	})
	insert(ctx, t, dstClient, db, doc(1, "a"), doc(2, "a"))
	writeCkpt(t, db, tx)
	tickSrc(t)
	vr := startVerify(t, itConfig(db, since))
	vr.until(func(s status) bool { return s.queue == 2 }, "both keys are in the queue")

	v := vr.v
	assert.Never(t, func() bool { return v.status().inflight > 0 }, 2*time.Second, 50*time.Millisecond,
		"the keys were taken for a check at a checkpoint position equal to the transaction time")
	assert.Equal(t, status{queue: 2}, v.status())

	followCkpt(t, db)
	vr.until(func(s status) bool { return s.Matched == 2 }, "the keys are checked after the checkpoint moved")
	rep, err := vr.stop()
	require.NoError(t, err)
	assert.Equal(t, counts{Checked: 2, Matched: 2}, rep.counts)
}

// There is no checkpoint on the target yet (the replicator is not running): the verification waits
// for it instead of failing, and checks the keys when it appears.
func TestIntegrationVerifyNoCheckpoint(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	since := srcNow(t)
	insert(ctx, t, srcClient, db, doc(1, "a"))
	insert(ctx, t, dstClient, db, doc(1, "a"))
	tickSrc(t)
	vr := startVerify(t, itConfig(db, since))
	vr.until(func(s status) bool { return s.queue == 1 }, "the key is in the queue")

	v := vr.v
	assert.Never(t, func() bool { return v.status().inflight > 0 }, 2*time.Second, 50*time.Millisecond,
		"the key was taken for a check without a checkpoint")
	assert.Equal(t, status{queue: 1}, v.status())

	followCkpt(t, db)
	vr.until(func(s status) bool { return s.Matched == 1 }, "the key is checked after the checkpoint appeared")
	rep, err := vr.stop()
	require.NoError(t, err)
	assert.Equal(t, counts{Checked: 1, Matched: 1}, rep.counts)
}

// The checkpoint on the target was written by a replicator of another pair of databases: the
// verification stops instead of checking against a position that is not its own.
func TestIntegrationVerifyOtherPair(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	since := srcNow(t)
	_, err := dstClient.Database(db).Collection(replicator.CheckpointColl).InsertOne(ctx, bson.M{
		"_id": "checkpoint", "token": bson.M{"_data": "00"}, "clusterTime": since, "db": "other", "dst_db": db,
	})
	require.NoError(t, err)

	_, err = startVerify(t, itConfig(db, since)).wait()

	assert.ErrorIs(t, err, replicator.ErrDBMismatch)
}

// The position file is held by another verification process: a refusal before the stream is opened.
func TestIntegrationVerifyLocked(t *testing.T) {
	db := prepare(t)
	cfg := itConfig(db, srcNow(t))
	cfg.StateDir = t.TempDir()
	files, _, err := positionPaths(cfg.StateDir, db, dstURI)
	require.NoError(t, err)
	unlock, err := lock(files.lock)
	require.NoError(t, err)
	defer unlock()

	_, err = startVerify(t, cfg).wait()

	assert.ErrorIs(t, err, ErrLocked)
}

// rename in the window: the key moves to the new name and is checked there: a document corrupted on
// the target in the renamed collection is a defect.
func TestIntegrationVerifyRename(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	since := srcNow(t)
	insert(ctx, t, srcClient, db, doc("k", "a"))
	require.NoError(t, srcClient.Database("admin").RunCommand(ctx, bson.D{
		{Key: "renameCollection", Value: db + ".items"}, {Key: "to", Value: db + ".moved"},
	}).Err())
	_, err := dstClient.Database(db).Collection("moved").InsertOne(ctx, doc("k", "b"))
	require.NoError(t, err)
	followCkpt(t, db)
	cfg := itConfig(db, since)
	cfg.UntilCaughtUp = true
	cfg.StateDir = t.TempDir()

	rep, err := startVerify(t, cfg).wait()

	require.NoError(t, err)
	assert.Equal(t, int64(1), rep.Defects, "defects after rename")
	got, err := readReport(rep.DefectsFile)
	require.NoError(t, err)
	src, dst := `{"_id":"k","v":"a"}`, `{"_id":"k","v":"b"}`
	assert.Equal(t, report{{NS: db + ".moved", ID: json.RawMessage(`"k"`), Reason: "differs: v", Src: &src, Dst: &dst}}, got)
}

// drop in the window: the waiting keys of the dropped collection are unverified with the reason
// drop, not a defect.
func TestIntegrationVerifyDrop(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	since := srcNow(t)
	insert(ctx, t, srcClient, db, doc("k", "a"))
	require.NoError(t, srcClient.Database(db).Collection("items").Drop(ctx))
	writeCkpt(t, db, since) // the key is not ready: it is waiting in the queue when the drop arrives
	tickSrc(t)
	cfg := itConfig(db, since)
	cfg.StateDir = t.TempDir()
	vr := startVerify(t, cfg)
	vr.until(func(s status) bool { return s.Unverified == 1 }, "the key of the dropped collection is unverified")

	rep, err := vr.stop()

	require.NoError(t, err)
	assert.Equal(t, counts{Unverified: 1}, rep.counts)
	assert.Zero(t, rep.Queue, "keys in the queue at exit")
	got, err := readReport(rep.UnverifiedFile)
	require.NoError(t, err)
	assert.Equal(t, report{{NS: db + ".items", ID: json.RawMessage(`"k"`), Reason: reasonDrop}}, got)
}

// A stopped verification resumes from the position file: the keys from the queue are checked once
// each, an event between the runs is read from the saved token, --since is not needed.
func TestIntegrationVerifyResume(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	since := srcNow(t)
	insert(ctx, t, srcClient, db, doc(1, "a"), doc(2, "a"), doc(3, "a"))
	insert(ctx, t, dstClient, db, doc(1, "a"), doc(2, "a"), doc(3, "a"))
	writeCkpt(t, db, since) // the keys are not ready: the queue does not become empty
	tickSrc(t)
	cfg := itConfig(db, since)
	cfg.StateDir = t.TempDir()
	first := startVerify(t, cfg)
	first.until(func(s status) bool { return s.queue == 3 }, "three keys are in the queue")
	rep, err := first.stop()
	require.NoError(t, err)
	require.Equal(t, 3, rep.Queue, "keys in the queue at stop")
	insert(ctx, t, srcClient, db, doc(4, "a"))
	insert(ctx, t, dstClient, db, doc(4, "a"))
	writeCkpt(t, db, srcNow(t)) // before start: else the stream restored from the position has already "caught up" with the old checkpoint
	followCkpt(t, db)
	cfg.Since = 0
	cfg.UntilCaughtUp = true

	rep, err = startVerify(t, cfg).wait()

	require.NoError(t, err)
	assert.Equal(t, counts{Checked: 4, Matched: 4}, rep.counts)
	assert.Equal(t, 0, rep.Queue, "keys in the queue at exit")
}

// startReplicator starts a real replicator of the pair of databases with the same name db from
// since; cleanup cancels it, waits for it to return and releases the lease.
func startReplicator(t *testing.T, db string, since bson.Timestamp) {
	t.Helper()
	r := replicator.New(srcClient, dstClient, replicator.Config{StartTS: since.T, BatchSize: 100, DB: db, DstDB: db})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(waitTimeout):
			assert.Fail(t, "the replicator did not stop")
		}
		rctx, rcancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer rcancel()
		assert.NoError(t, r.Release(rctx))
	})
}

// waitApplied waits until the checkpoint position of db becomes strictly later than ts.
func waitApplied(t *testing.T, db string, ts bson.Timestamp) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		pos, ok, err := replicator.AppliedPosition(ctx, dstClient, db, db)
		if !assert.NoError(c, err) || !assert.True(c, ok, "checkpoint position exists") {
			return
		}
		assert.True(c, pos.After(ts), "position %v is not after %v", pos, ts)
	}, waitTimeout, 100*time.Millisecond, "the replicator applied the write")
}

// startWriter updates the documents of db.items with _id 0..49 in a circle (upsert) until stop is
// called (and until the end of the test).
func startWriter(t *testing.T, db string) (stop func()) {
	t.Helper()
	coll := srcClient.Database(db).Collection("items")
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(10 * time.Millisecond) // load rate: ~100 writes per second
		defer tick.Stop()
		for n := 0; ; n++ {
			select {
			case <-quit:
				return
			case <-tick.C:
			}
			ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
			_, err := coll.UpdateOne(ctx, bson.M{"_id": n % 50}, bson.M{"$set": bson.M{"n": n}}, options.UpdateOne().SetUpsert(true))
			cancel()
			if !assert.NoError(t, err, "write of the writer") {
				return
			}
		}
	}()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			close(quit)
			<-done
		})
	}
	t.Cleanup(stop)
	return stop
}

// End to end: a real replicator under live writes, a verification until it catches up, without
// defects; then a document corrupted on the target is a defect on resuming.
func TestIntegrationVerifyReplicator(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), runTimeout)
	defer cancel()
	since := srcNow(t)
	startReplicator(t, db, since)
	stopWriter := startWriter(t, db)
	tickSrc(t)
	cfg := itConfig(db, since)
	cfg.UntilCaughtUp = true
	cfg.StateDir = t.TempDir()

	rep, err := startVerify(t, cfg).wait()

	require.NoError(t, err)
	assert.Positive(t, rep.Checked, "keys checked during live writes")
	assert.Zero(t, rep.Defects, "defects during live writes")

	stopWriter()
	tk := srcAt(ctx, t, db, func(ctx context.Context, c *mongo.Collection) error {
		_, insErr := c.InsertOne(ctx, doc("k", "a"))
		return insErr
	})
	// strictly past tk: a position equal to tk does not mean that k is applied, and
	// --until-caught-up would not wait for it
	waitApplied(t, db, tk)
	setV(ctx, t, dstClient, db, "k", "b")

	rep, err = startVerify(t, cfg).wait()

	require.NoError(t, err)
	assert.Equal(t, int64(1), rep.Defects, "defects after document k was corrupted")
	got, err := readReport(rep.DefectsFile)
	require.NoError(t, err)
	src, dst := `{"_id":"k","v":"a"}`, `{"_id":"k","v":"b"}`
	assert.Equal(t, report{{NS: db + ".items", ID: json.RawMessage(`"k"`), Reason: "differs: v", Src: &src, Dst: &dst}}, got)
}
