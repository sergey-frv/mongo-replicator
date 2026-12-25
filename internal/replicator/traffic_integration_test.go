//go:build integration

package replicator

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/sergey-frv/mongo-replicator/internal/statefile"
	"github.com/sergey-frv/mongo-replicator/internal/traffic"
)

// newTrafficIT is newIT with its own clients that count traffic (the shared ones from TestMain have
// no dialer); the clients are closed in the cleanup of the test.
func newTrafficIT(t *testing.T, cfg Config) *Replicator {
	t.Helper()
	tr := &traffic.Counters{}
	src, err := connectIT(options.Client().ApplyURI(srcURI).SetDialer(tr.SrcDialer()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = src.Disconnect(context.Background()) })
	dst, err := connectIT(options.Client().ApplyURI(dstURI).
		SetWriteConcern(writeconcern.Majority()).SetDialer(tr.DstDialer()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = dst.Disconnect(context.Background()) })

	cfg.Traffic = tr
	r := New(src, dst, cfg)
	r.leaseTTL, r.leaseRenew, r.stateEvery = itLeaseTTL, itLeaseRenew, itStateEvery
	return r
}

// Traffic is counted through the dialers of the clients: the source stream returns fullDocument of
// every insert, and the write to the target sends the same document, so both counters are not less
// than the total size of the documents. The estimate is correct without compressors in the URI:
// with compression the bytes on the network may be fewer than bsonsize.
func TestIntegrationTraffic(t *testing.T) {
	db := prepare(t)
	r := newTrafficIT(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})
	rn := startOn(t, r)

	size := insertPadded(t, db, 20)
	rn.waitSame(db)
	got := r.cfg.Traffic.Snapshot()

	assert.GreaterOrEqual(t, got.SrcIn, size, "the stream delivered all documents")
	assert.GreaterOrEqual(t, got.DstOut, size, "the writes sent all documents")
	assert.Positive(t, got.SrcOut)
	assert.Positive(t, got.DstIn)
}

// itActiveFor is the activity window of a state file in the summaries of the tests: shorter than
// statefile.DefaultActiveFor, so that a stopped process quickly becomes inactive.
const itActiveFor = time.Second

func readStateFile(t *testing.T, path string) statefile.State {
	t.Helper()
	s, err := statefile.Load(path)
	require.NoError(t, err)
	return s
}

// The traffic of the process is in the state file on the machine, not in the checkpoint document.
// The writer is started with an interval of an hour: the file has only the first write (before the
// inserts) and the last one, from Release.
func TestIntegrationStateFile(t *testing.T) {
	db := prepare(t)
	r := newTrafficIT(t, withState(Config{StartTS: srcNow(t), BatchSize: 1000, DB: db}, t.TempDir()))
	r.stateEvery = time.Hour
	rn := startOn(t, r)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	size := insertPadded(t, db, 20)
	rn.waitSame(db)
	rn.waitQuiet()
	rn.stop()
	s := readStateFile(t, r.cfg.StateFile)
	now := r.cfg.Traffic.Snapshot()
	raw, err := ckptOf(db).FindOne(ctx, bson.M{"_id": ckptID}).Raw()

	require.NoError(t, err)
	assert.Equal(t, db, s.DB)
	assert.Equal(t, db, s.DstDB)
	assert.Equal(t, r.cfg.Cluster, s.Cluster)
	assert.Equal(t, r.owner, s.Owner)
	assert.GreaterOrEqual(t, s.Traffic.SrcIn, size, "the last write is in Release")
	assert.GreaterOrEqual(t, s.Traffic.DstOut, size, "the last write is in Release")
	assert.LessOrEqual(t, s.Traffic.SrcIn, now.SrcIn, "the file has no more than was counted")
	assert.LessOrEqual(t, s.Traffic.DstOut, now.DstOut)
	_, err = raw.LookupErr("traffic")
	assert.Error(t, err, "no traffic in the checkpoint")
}

// During the pause before a retry (Run returned a temporary error) the writer keeps updating the
// file: the process still owns the database and is active in the summary.
func TestIntegrationStateFileRetryPause(t *testing.T) {
	db := prepare(t)
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	// a unique index only on the target: it will not accept a second document with the same code
	_, err := dstClient.Database(db).Collection("c").Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "code", Value: 1}},
		Options: options.Index().SetName("c_code_u").SetUnique(true),
	})
	require.NoError(t, err)
	startTS := srcNow(t)
	c := srcClient.Database(db).Collection("c")
	for _, id := range []int32{1, 2} {
		_, err = c.InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "code", Value: "x"}})
		require.NoError(t, err)
	}

	r := newIT(dstClient, withState(Config{StartTS: startTS, BatchSize: 1, DB: db}, dir))
	// there is no repeated Run in the test: the lease acquired by Run must stay fresh for the whole
	// pause, as in main, where a retry every 5 s acquires it again with a TTL of 60 s
	r.leaseTTL = time.Minute

	runErr := r.Run(ctx)
	require.True(t, mongo.IsDuplicateKeyError(runErr), "%v", runErr)
	returned := time.Now()
	defer release(t, r)
	// duration of the pause before a retry: longer than the activity window, so that the freshness
	// of the file proves a write by the writer after Run returned, not a write before it
	time.Sleep(2 * itActiveFor)
	s := readStateFile(t, r.cfg.StateFile)
	mt, err := statefile.Summary(dir, time.Now(), itActiveFor)

	require.NoError(t, err)
	assert.True(t, s.UpdatedAt.After(returned), "file is updated after Run returned: %s", s.UpdatedAt)
	assert.Equal(t, 1, mt.Processes)
	assert.Equal(t, 1, mt.Active, "a process in a retry pause is active")
}

// The next process for the same database continues counting from the traffic accumulated in the file.
func TestIntegrationStateFileContinues(t *testing.T) {
	db := prepare(t)
	dir := t.TempDir()
	r1 := newTrafficIT(t, withState(Config{StartTS: srcNow(t), BatchSize: 1000, DB: db}, dir))
	rn1 := startOn(t, r1)
	insertPadded(t, db, 5)
	rn1.waitSame(db)
	rn1.waitQuiet()
	rn1.stop()
	first := readStateFile(t, r1.cfg.StateFile).Traffic
	require.Positive(t, first.SrcIn)
	r2 := newTrafficIT(t, withState(Config{BatchSize: 1000, DB: db}, dir))

	rn2 := startOn(t, r2)
	rn2.waitQuiet()
	rn2.stop()
	s := readStateFile(t, r2.cfg.StateFile)
	second := r2.cfg.Traffic.Snapshot()
	files, err := filepath.Glob(filepath.Join(dir, "*"))

	require.NoError(t, err)
	assert.Equal(t, r2.owner, s.Owner)
	assert.Greater(t, s.Traffic.SrcIn, first.SrcIn, "traffic of the second process is added to the previous value")
	assert.LessOrEqual(t, s.Traffic.SrcIn, first.SrcIn+second.SrcIn)
	assert.Greater(t, s.Traffic.DstOut, first.DstOut)
	assert.LessOrEqual(t, s.Traffic.DstOut, first.DstOut+second.DstOut)
	assert.Equal(t, []string{r2.cfg.StateFile}, files, "one file, nothing moved aside")
}

// The lease expired during the pause before a retry, and another process on this machine managed to
// take the database: it added its traffic to the shared file. A repeated Run of the same replicator
// acquires the lease again and reads the file again, so the traffic of the other process is not
// overwritten.
func TestIntegrationStateFileLeaseRetaken(t *testing.T) {
	db := prepare(t)
	r := newIT(dstClient, withState(Config{StartTS: srcNow(t), BatchSize: 1000, DB: db}, t.TempDir()))
	path := r.cfg.StateFile
	// the writer outlives Run: stop it also if the test fails before startOn (after Release it is a no-op)
	t.Cleanup(func() { r.stopState() })
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	runCtx, stopRun := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() { runDone <- r.Run(runCtx) }()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		s, err := statefile.Load(path)
		require.NoError(c, err)
		assert.Equal(c, r.owner, s.Owner)
	}, waitTimeout, pollEvery, "first write of the file after acquiring the lease")
	stopRun()
	require.ErrorIs(t, <-runDone, context.Canceled)
	// the writer outlives Run; without renewal the lease becomes stale, and it stops writing
	require.Eventually(t, func() bool { return r.checkLease() != nil }, waitTimeout, pollEvery,
		"the lease went stale without renewal")
	// another process acquired the expired lease, loaded the file, added its traffic and crashed
	other, err := statefile.Load(path)
	require.NoError(t, err)
	other.Owner = "other:1:00000000"
	other.Traffic = other.Traffic.Add(traffic.Info{SrcIn: 1_000_000})
	other.UpdatedAt = time.Now().UTC()
	require.NoError(t, statefile.Write(path, other))
	_, err = ckptOf(db).UpdateOne(ctx, bson.M{"_id": ckptID},
		bson.M{"$set": bson.M{"owner": other.Owner, "lease_until": time.Now().Add(-time.Minute)}})
	require.NoError(t, err)

	startOn(t, r)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		s, err := statefile.Load(path)
		require.NoError(c, err)
		assert.Equal(c, r.owner, s.Owner, "this process writes the file again")
		assert.GreaterOrEqual(c, s.Traffic.SrcIn, other.Traffic.SrcIn, "traffic of the other process is kept")
	}, waitTimeout, pollEvery)
}

// A wrong --db (ErrDBMismatch): the state file of the target database is untouched: neither written
// nor moved aside as a file of another pair of databases.
func TestIntegrationStateFileDBMismatch(t *testing.T) {
	cleanDBs(t, "it_mismatch_a", "it_mismatch_b")
	dir := t.TempDir()
	writeCkpt(t, dbPair{src: "it_mismatch_a", dst: "it_mismatch_a"})
	cfg := withState(Config{BatchSize: 1000, DB: "it_mismatch_b", DstDB: "it_mismatch_a"}, dir)
	require.NoError(t, statefile.Write(cfg.StateFile, statefile.State{DB: "it_mismatch_a", DstDB: "it_mismatch_a",
		Cluster: cfg.Cluster, Traffic: traffic.Info{SrcIn: 12345}}))
	before, err := os.ReadFile(cfg.StateFile)
	require.NoError(t, err)

	_, err = runErr(t, cfg)

	require.ErrorIs(t, err, ErrDBMismatch)
	after, err := os.ReadFile(cfg.StateFile)
	require.NoError(t, err)
	assert.Equal(t, string(before), string(after), "the state file is untouched")
	files, err := filepath.Glob(filepath.Join(dir, "*"))
	require.NoError(t, err)
	assert.Equal(t, []string{cfg.StateFile}, files, "nothing moved aside")
}

// Summary for the machine: the sum of the state files in the directory, active are the fresh files.
func TestIntegrationMachineTraffic(t *testing.T) {
	dbA := prepare(t)
	dbB := dbA + "_b"
	cleanDB(t, dbB)
	dir := t.TempDir()
	logs := captureLog(t)
	startTS := srcNow(t)

	rnA := startOn(t, newTrafficIT(t, withState(Config{StartTS: startTS, BatchSize: 1000, DB: dbA}, dir)))
	rnB := startOn(t, newTrafficIT(t, withState(Config{StartTS: startTS, BatchSize: 1000, DB: dbB}, dir)))
	insertPadded(t, dbA, 3)
	insertPadded(t, dbB, 3)
	rnA.waitSame(dbA)
	rnB.waitSame(dbB)
	rnA.waitQuiet()
	rnB.waitQuiet()
	mt, err := statefile.Summary(dir, time.Now(), itActiveFor)

	require.NoError(t, err)
	assert.Equal(t, 2, mt.Processes)
	assert.Equal(t, 2, mt.Active, "both processes are running")
	require.NotNil(t, rnA.r.Status().Machine, "the first summary comes right after the start")

	rnA.stop()
	rnB.stop()
	a := readStateFile(t, rnA.r.cfg.StateFile).Traffic
	b := readStateFile(t, rnB.r.cfg.StateFile).Traffic
	mt, err = statefile.Summary(dir, time.Now(), itActiveFor)

	require.NoError(t, err)
	assert.Equal(t, 2, mt.Processes)
	assert.Equal(t, traffic.Info{
		SrcIn: a.SrcIn + b.SrcIn, SrcOut: a.SrcOut + b.SrcOut,
		DstIn: a.DstIn + b.DstIn, DstOut: a.DstOut + b.DstOut,
	}, mt.Traffic)
	assert.Positive(t, mt.Traffic.SrcIn)
	require.Eventually(t, func() bool {
		mt, err := statefile.Summary(dir, time.Now(), itActiveFor)
		return err == nil && mt.Processes == 2 && mt.Active == 0
	}, waitTimeout, pollEvery, "files are no longer updated after Release")
	assert.Contains(t, logs.String(), "traffic on this machine")
}
