//go:build integration

package replicator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"

	toxiproxy "github.com/Shopify/toxiproxy/v2/client"
	"github.com/rs/zerolog"
	zlog "github.com/rs/zerolog/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/sergey-frv/mongo-replicator/internal/statefile"
)

const (
	waitTimeout = 30 * time.Second
	pollEvery   = 200 * time.Millisecond
	// longer than maxAwaitTime of the stream (1 s): in this time Run manages to do at least one
	// empty getMore and save the checkpoint
	quietInterval = 1600 * time.Millisecond
	// lease in the tests: waiting for expiry takes seconds, not a minute
	itLeaseTTL   = 2 * time.Second
	itLeaseRenew = 300 * time.Millisecond
	// writing of the state file: freshness in the summary is checked within seconds
	itStateEvery = 200 * time.Millisecond
)

var (
	srcClient, dstClient *mongo.Client
	srcURI, dstURI       string
	// network tests: Toxiproxy proxies and the cluster URIs through them; without IT_PROXY_API, nil
	srcProxy, dstProxy       *toxiproxy.Proxy
	srcProxyURI, dstProxyURI string
	// second of the last operation on the source made by the harness of the previous test (or by
	// prepare of the current one); srcNow waits until the time moves past it
	lastSrcSec uint32
)

func TestMain(m *testing.M) {
	// separate variables, not SRC_URI/DST_URI: the tests delete the checkpoint and the databases,
	// and a shell with a loaded .env must not point them at production clusters
	srcURI = os.Getenv("IT_SRC_URI")
	dstURI = os.Getenv("IT_DST_URI")
	if srcURI == "" || dstURI == "" {
		log.Fatal("IT_SRC_URI and IT_DST_URI are not set: run integration tests with make test-integration")
	}

	var err error
	if srcClient, err = connectIT(options.Client().ApplyURI(srcURI).SetAppName("cs-replicator")); err != nil {
		log.Fatalf("source: %v", err)
	}
	// as in main: w:majority on the target
	if dstClient, err = connectIT(options.Client().ApplyURI(dstURI).
		SetAppName("cs-replicator").
		SetWriteConcern(writeconcern.Majority())); err != nil {
		log.Fatalf("target: %v", err)
	}
	if api := os.Getenv("IT_PROXY_API"); api != "" {
		srcProxyURI, dstProxyURI = os.Getenv("IT_SRC_PROXY_URI"), os.Getenv("IT_DST_PROXY_URI")
		if srcProxyURI == "" || dstProxyURI == "" {
			log.Fatal("IT_PROXY_API is set without IT_SRC_PROXY_URI and IT_DST_PROXY_URI")
		}
		if srcProxy, dstProxy, err = populateProxies(api); err != nil {
			log.Fatalf("toxiproxy: %v", err)
		}
	}

	code := m.Run()
	_ = srcClient.Disconnect(context.Background())
	_ = dstClient.Disconnect(context.Background())
	os.Exit(code)
}

// populateProxies creates (or recreates, if they exist) the proxies src and dst. The image has no
// healthcheck: the API may not be listening yet, so repeat until it is ready.
func populateProxies(api string) (src, dst *toxiproxy.Proxy, err error) {
	cl := toxiproxy.NewClient(api)
	cfg := []toxiproxy.Proxy{
		{Name: "src", Listen: "0.0.0.0:27001", Upstream: "mongo-src:27017", Enabled: true},
		{Name: "dst", Listen: "0.0.0.0:27002", Upstream: "mongo-dst:27017", Enabled: true},
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, err = cl.Populate(cfg)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			return nil, nil, err
		}
		time.Sleep(200 * time.Millisecond) // retry until the Toxiproxy API is ready: called from TestMain, there is no t for Eventually
	}
	// the proxies from Populate are not marked as created: their Enable/Disable try to create the
	// proxy again (409), so take them through Proxy
	if src, err = cl.Proxy("src"); err != nil {
		return nil, nil, err
	}
	dst, err = cl.Proxy("dst")
	return src, dst, err
}

func connectIT(opts *options.ClientOptions) (*mongo.Client, error) {
	c, err := mongo.Connect(opts)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Ping(ctx, nil); err != nil {
		return nil, fmt.Errorf("ping: %w", err)
	}
	return c, nil
}

// snake turns a test name into a database name: TestIntegrationDML/sub → integration_dml_sub.
func snake(name string) string {
	rs := []rune(strings.TrimPrefix(name, "Test"))
	var sb strings.Builder
	for i, r := range rs {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			sb.WriteByte('_')
			continue
		}
		if unicode.IsUpper(r) && i > 0 {
			prev := rs[i-1]
			nextLower := i+1 < len(rs) && unicode.IsLower(rs[i+1])
			if unicode.IsLower(prev) || unicode.IsDigit(prev) || (unicode.IsUpper(prev) && nextLower) {
				sb.WriteByte('_')
			}
		}
		sb.WriteRune(unicode.ToLower(r))
	}
	return sb.String()
}

func TestSnake(t *testing.T) {
	cases := []struct{ name, in, want string }{
		{"abbreviation at the end", "TestIntegrationDML", "integration_dml"},
		{"abbreviation before a word", "TestIntegrationDDLRestart", "integration_ddl_restart"},
		{"subtest", "TestIntegrationStopOnCleanup/sub", "integration_stop_on_cleanup_sub"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := snake(c.in)

			assert.Equal(t, c.want, got, "database name for %s", c.in)
		})
	}
}

// srcOpTime writes a no-op to the source oplog and returns its time: otherwise, on an idle cluster,
// operationTime advances only once in 10 s.
func srcOpTime(t *testing.T) bson.Timestamp {
	t.Helper()
	ts, err := appendSrcNote(t.Name())
	require.NoError(t, err)
	return ts
}

// appendSrcNote is srcOpTime without t, for Eventually conditions: a no-op with the label name.
func appendSrcNote(name string) (bson.Timestamp, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	raw, err := srcClient.Database("admin").RunCommand(ctx, bson.D{
		{Key: "appendOplogNote", Value: 1},
		{Key: "data", Value: bson.D{{Key: "it", Value: name}}},
	}).Raw()
	if err != nil {
		return bson.Timestamp{}, err
	}
	ts, i := raw.Lookup("operationTime").Timestamp()
	return bson.Timestamp{T: ts, I: i}, nil
}

// srcNow returns StartTS for a test. StartTS is rounded to a second and startAtOperationTime is
// inclusive, so wait until the source time moves past the second of the last harness operation:
// otherwise the stream captures the tail of the previous test, including its cleanup dropDatabase.
func srcNow(t *testing.T) uint32 {
	t.Helper()
	name, last := t.Name(), lastSrcSec // the condition runs in its own goroutine: copy the global value before the call
	var ts uint32
	var noteErr error
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		op, err := appendSrcNote(name)
		if err != nil {
			noteErr = err // an unexpected error ends the wait and is checked after it
			return
		}
		ts = op.T
		assert.Greater(c, ts, last, "source time does not advance: %d", ts)
	}, 5*time.Second, 100*time.Millisecond, "source time did not pass the second of the last harness operation")
	require.NoError(t, noteErr, "no-op in the source oplog")
	return ts
}

func dropDB(t *testing.T, db string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, srcClient.Database(db).Drop(ctx))
	require.NoError(t, dstClient.Database(db).Drop(ctx))
	lastSrcSec = srcOpTime(t).T
}

// prepare gives a test a clean database on both clusters; the checkpoint is in the target database
// and goes away with it. Call it before start: cleanups run in reverse order, so the database is
// dropped only after the replicator has stopped.
func prepare(t *testing.T) (db string) {
	t.Helper()
	db = "it_" + snake(t.Name())
	cleanDB(t, db)
	return db
}

// cleanDB drops the database on both clusters (on the target, together with the checkpoint) now and
// in the cleanup of the test. Like prepare, call it before start.
func cleanDB(t *testing.T, db string) {
	t.Helper()
	dropDB(t, db) // leftovers of failed runs: the containers live between runs
	t.Cleanup(func() { dropDB(t, db) })
}

// cleanDBs is cleanDB for databases with fixed names (tests of a mismatched database pair): acquiring the
// lease creates the reserved collection on the target even in databases that have no position.
func cleanDBs(t *testing.T, dbs ...string) {
	t.Helper()
	for _, db := range dbs {
		cleanDB(t, db)
	}
}

// newIT is New with a short lease.
func newIT(dst *mongo.Client, cfg Config) *Replicator {
	r := New(srcClient, dst, cfg)
	r.leaseTTL, r.leaseRenew, r.stateEvery = itLeaseTTL, itLeaseRenew, itStateEvery
	return r
}

// release releases the lease, like the defer in main.
func release(t *testing.T, r *Replicator) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	assert.NoError(t, r.Release(ctx), "release lease")
}

// runner is a replicator started in a goroutine.
type runner struct {
	t        *testing.T
	r        *Replicator
	stop     func()
	done     chan struct{}
	err      error // read only after done is closed
	selfExit bool  // Run returned by itself (waitExit): stop does not wait for the cancellation
}

// start runs Run of a new replicator in a goroutine and registers the stop in t.Cleanup: a failed
// require will not leave the replicator working in the next tests.
func start(t *testing.T, cfg Config) *runner {
	t.Helper()
	return startOn(t, newIT(dstClient, cfg))
}

// startOn is like start, but for an already created replicator (a repeated Run, as in the retries of main).
func startOn(t *testing.T, r *Replicator) *runner {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	rn := &runner{t: t, r: r, done: make(chan struct{})}
	go func() {
		defer close(rn.done)
		rn.err = rn.r.Run(ctx)
	}()

	var once sync.Once
	rn.stop = func() {
		once.Do(func() {
			cancel()
			<-rn.done
			if !rn.selfExit {
				assert.ErrorIs(t, rn.err, context.Canceled, "Run must end only by context cancellation")
			}
			release(t, rn.r)
		})
	}
	t.Cleanup(rn.stop)
	return rn
}

// exited reports whether Run has returned and with what error.
func (rn *runner) exited() (bool, error) {
	select {
	case <-rn.done:
		return true, rn.err
	default:
		return false, nil
	}
}

// waitExit waits until Run returns by itself and returns its error.
func (rn *runner) waitExit() error {
	rn.t.Helper()
	select {
	case <-rn.done:
	case <-time.After(waitTimeout):
		require.FailNow(rn.t, fmt.Sprintf("Run did not return within %s", waitTimeout))
	}
	rn.selfExit = true
	return rn.err
}

// waitSame waits until the database with the same name matches on the clusters.
func (rn *runner) waitSame(db string) {
	rn.t.Helper()
	rn.waitSameDBs(db, db)
}

// waitSameDBs waits until the source database srcDB matches the target database dstDB; if Run has
// already returned, it fails at once.
func (rn *runner) waitSameDBs(srcDB, dstDB string) {
	rn.t.Helper()
	rn.waitUntil(func(c *assert.CollectT) error {
		ok, diff := sameDBs(srcDB, dstDB)
		assert.True(c, ok, "database %s → %s does not match: %s", srcDB, dstDB, diff)
		return nil
	}, "database %s → %s did not match within %s", srcDB, dstDB, waitTimeout)
}

// waitUntil waits until the checks of cond on c pass. An early exit of Run and an error returned by
// cond (return it before the checks on c) end the wait and are checked after it.
func (rn *runner) waitUntil(cond func(c *assert.CollectT) error, msg string, args ...any) {
	rn.t.Helper()
	var exited bool
	var exitErr, condErr error
	require.EventuallyWithT(rn.t, func(c *assert.CollectT) {
		if done, err := rn.exited(); done {
			exited, exitErr = true, err
			return
		}
		condErr = cond(c)
	}, waitTimeout, pollEvery, append([]any{msg}, args...)...)
	require.False(rn.t, exited, "Run returned too early: %v", exitErr)
	require.NoError(rn.t, condErr, append([]any{msg}, args...)...)
}

// waitQuiet waits until the checkpoint and Applied stop changing. It closes the race
// flush → saveToken: the data is already visible on the target, but the checkpoint is still old.
func (rn *runner) waitQuiet() {
	rn.t.Helper()
	deadline := time.Now().Add(waitTimeout)
	prevTok, prevN := rn.ckptToken(), rn.r.Applied()
	for {
		// stability window: the checkpoint and Applied must not change for the whole interval
		time.Sleep(quietInterval)
		done, err := rn.exited()
		require.False(rn.t, done, "Run returned too early: %v", err)
		tok, n := rn.ckptToken(), rn.r.Applied()
		if tok != nil && bytes.Equal(tok, prevTok) && n == prevN {
			return
		}
		require.False(rn.t, time.Now().After(deadline), "checkpoint did not settle within %s", waitTimeout)
		prevTok, prevN = tok, n
	}
}

func (rn *runner) ckptToken() bson.Raw {
	rn.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ck, err := rn.r.loadCheckpoint(ctx) // reads only dst: safe while Run is working
	require.NoError(rn.t, err)
	return ck.Token
}

// ckptPair is the pair of databases the checkpoint was saved for.
func (rn *runner) ckptPair() dbPair {
	rn.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ck, err := rn.r.loadCheckpoint(ctx)
	require.NoError(rn.t, err)
	return ck.dbs()
}

// ckptTime is clusterTime of the checkpoint: the time of the applied position.
func (rn *runner) ckptTime() bson.Timestamp {
	rn.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ck, err := rn.r.loadCheckpoint(ctx)
	require.NoError(rn.t, err)
	return ck.ClusterTime
}

// ckptOf is the reserved checkpoint collection of the target database dstDB.
func ckptOf(dstDB string) *mongo.Collection {
	return dstClient.Database(dstDB).Collection(ckptColl)
}

// same compares the database with the same name on the source and the target.
func same(db string) (ok bool, diff string) { return sameDBs(db, db) }

// sameDBs compares the source database srcDB with the target database dstDB: the lists of
// collections, the documents by _id byte for byte and the indexes by
// name/key/unique/partialFilterExpression/expireAfterSeconds.
func sameDBs(srcDB, dstDB string) (ok bool, diff string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	srcColls, err := collNames(ctx, srcClient, srcDB)
	if err != nil {
		return false, "source: " + err.Error()
	}
	dstColls, err := collNames(ctx, dstClient, dstDB)
	if err != nil {
		return false, "target: " + err.Error()
	}
	if !slices.Equal(srcColls, dstColls) {
		return false, fmt.Sprintf("collections: source %v, target %v", srcColls, dstColls)
	}

	for _, coll := range srcColls {
		if d := diffDocs(ctx, srcDB, dstDB, coll); d != "" {
			return false, d
		}
		if d := diffIndexes(ctx, srcDB, dstDB, coll); d != "" {
			return false, d
		}
	}
	return true, ""
}

// collNames lists the ordinary collections of a database: views, system.* and the reserved
// checkpoint collection are not replicated.
func collNames(ctx context.Context, c *mongo.Client, db string) ([]string, error) {
	names, err := c.Database(db).ListCollectionNames(ctx, bson.M{
		"type": "collection",
		"name": bson.M{"$not": bson.Regex{Pattern: `^system\.`}, "$ne": ckptColl},
	})
	slices.Sort(names)
	return names, err
}

// pairNS is the collection for comparison messages: the source ns and, if the target database is
// different, the target ns.
func pairNS(srcDB, dstDB, coll string) string {
	if dstDB == srcDB {
		return srcDB + "." + coll
	}
	return srcDB + "." + coll + " → " + dstDB + "." + coll
}

func diffDocs(ctx context.Context, srcDB, dstDB, coll string) string {
	ns := pairNS(srcDB, dstDB, coll)
	read := func(c *mongo.Client, db string) ([]bson.Raw, error) {
		cur, err := c.Database(db).Collection(coll).Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
		if err != nil {
			return nil, err
		}
		var docs []bson.Raw
		err = cur.All(ctx, &docs)
		return docs, err
	}
	srcDocs, err := read(srcClient, srcDB)
	if err != nil {
		return fmt.Sprintf("%s source: %v", ns, err)
	}
	dstDocs, err := read(dstClient, dstDB)
	if err != nil {
		return fmt.Sprintf("%s target: %v", ns, err)
	}
	for i := range max(len(srcDocs), len(dstDocs)) {
		switch {
		case i >= len(srcDocs):
			return fmt.Sprintf("%s: extra document on the target %s", ns, dstDocs[i])
		case i >= len(dstDocs):
			return fmt.Sprintf("%s: document missing on the target %s", ns, srcDocs[i])
		case !bytes.Equal(srcDocs[i], dstDocs[i]):
			return fmt.Sprintf("%s: documents differ\n source %s\n target %s", ns, srcDocs[i], dstDocs[i])
		}
	}
	return ""
}

func diffIndexes(ctx context.Context, srcDB, dstDB, coll string) string {
	ns := pairNS(srcDB, dstDB, coll)
	read := func(c *mongo.Client, db string) ([]string, error) {
		cur, err := c.Database(db).Collection(coll).Indexes().List(ctx)
		if err != nil {
			return nil, err
		}
		var specs []bson.Raw
		if err := cur.All(ctx, &specs); err != nil {
			return nil, err
		}
		out := make([]string, 0, len(specs))
		for _, s := range specs {
			out = append(out, indexSig(s))
		}
		slices.Sort(out)
		return out, nil
	}
	srcIdx, err := read(srcClient, srcDB)
	if err != nil {
		return fmt.Sprintf("%s source indexes: %v", ns, err)
	}
	dstIdx, err := read(dstClient, dstDB)
	if err != nil {
		return fmt.Sprintf("%s target indexes: %v", ns, err)
	}
	if !slices.Equal(srcIdx, dstIdx) {
		return fmt.Sprintf("%s: indexes differ\n source %v\n target %v", ns, srcIdx, dstIdx)
	}
	return ""
}

// indexSig holds the index specification fields that matter for the comparison. The version (v) and
// other internal fields may differ between the source and target versions and are not compared.
func indexSig(spec bson.Raw) string {
	unique, _ := spec.Lookup("unique").BooleanOK()
	ttl := "-"
	if v, err := spec.LookupErr("expireAfterSeconds"); err == nil {
		n, _ := v.AsInt64OK()
		ttl = fmt.Sprint(n)
	}
	pfe := "-"
	if v, err := spec.LookupErr("partialFilterExpression"); err == nil {
		pfe = v.String()
	}
	return fmt.Sprintf("name=%s key=%s unique=%t partial=%s ttl=%s",
		spec.Lookup("name").StringValue(), spec.Lookup("key"), unique, pfe, ttl)
}

// A check of the harness: a replicator started in a subtest is stopped by its cleanup, even if the
// test itself did not call stop.
func TestIntegrationStopOnCleanup(t *testing.T) {
	var rn *runner

	t.Run("sub", func(t *testing.T) {
		db := prepare(t)
		rn = start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})
	})

	require.NotNil(t, rn, "the subtest did not start the replicator")
	done, err := rn.exited()
	require.True(t, done, "the replicator keeps running after the subtest ended")
	assert.ErrorIs(t, err, context.Canceled, "Run must end by context cancellation")
}

// runErr runs Run of a new replicator synchronously and releases the lease, like main: an error
// from the target is expected, not a timeout.
func runErr(t *testing.T, cfg Config) (*Replicator, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	r := newIT(dstClient, cfg)
	err := r.Run(ctx)
	require.NoError(t, ctx.Err(), "Run must return the target error before the timeout")
	release(t, r)
	return r, err
}

// renameColl renames a collection on the source with dropTarget, like mongosh renameCollection(to, true).
func renameColl(ctx context.Context, t *testing.T, db, from, to string) {
	t.Helper()
	renameNS(ctx, t, db+"."+from, db+"."+to)
}

// renameNS is renameCollection by full namespaces, including between databases.
func renameNS(ctx context.Context, t *testing.T, from, to string) {
	t.Helper()
	require.NoError(t, srcClient.Database("admin").RunCommand(ctx, bson.D{
		{Key: "renameCollection", Value: from},
		{Key: "to", Value: to},
		{Key: "dropTarget", Value: true},
	}).Err())
}

func indexNames(ctx context.Context, t *testing.T, c *mongo.Client, db, coll string) []string {
	t.Helper()
	names, err := c.Database(db).Collection(coll).Indexes().ListSpecifications(ctx)
	require.NoError(t, err)
	out := make([]string, 0, len(names))
	for _, s := range names {
		out = append(out, s.Name)
	}
	slices.Sort(out)
	return out
}

func dbExists(ctx context.Context, t *testing.T, c *mongo.Client, db string) bool {
	t.Helper()
	names, err := c.ListDatabaseNames(ctx, bson.M{"name": db})
	require.NoError(t, err)
	return len(names) > 0
}

// writeCkpt writes to the target a checkpoint of the target database pair.dst with a stub token.
func writeCkpt(t *testing.T, pair dbPair) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	_, err := ckptOf(pair.dst).ReplaceOne(ctx,
		bson.M{"_id": ckptID},
		bson.M{"_id": ckptID, "token": bson.M{"_data": "00"}, "db": pair.src, "dst_db": pair.dst},
		options.Replace().SetUpsert(true))
	require.NoError(t, err)
}

// insertPadded inserts n documents of ~10 KB into db.items and returns their total bsonsize.
func insertPadded(t *testing.T, db string, n int) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	var size uint64
	for i := range n {
		doc := bson.D{{Key: "_id", Value: int32(i)}, {Key: "pad", Value: strings.Repeat("x", 10_000)}}
		raw, err := bson.Marshal(doc)
		require.NoError(t, err)
		size += uint64(len(raw))
		_, err = srcClient.Database(db).Collection("items").InsertOne(ctx, doc)
		require.NoError(t, err)
	}
	return size
}

// withState is cfg with a state file and a summary of the directory dir, as in main.
func withState(cfg Config, dir string) Config {
	dst := cfg.DstDB
	if dst == "" {
		dst = cfg.DB
	}
	cfg.StateDir = dir
	cfg.StateFile, cfg.Cluster = statefile.Path(dir, dst, dstURI)
	return cfg
}

// leaseState is the lease and the position from the checkpoint document.
type leaseState struct {
	Owner      string    `bson:"owner"`
	LeaseUntil time.Time `bson:"lease_until"`
	Token      bson.Raw  `bson:"token"`
}

// readLease reads the checkpoint document of the target database dstDB; false means that there is
// no document.
func readLease(t *testing.T, dstDB string) (leaseState, bool) {
	t.Helper()
	st, ok, err := findLease(dstDB)
	require.NoError(t, err)
	return st, ok
}

// findLease is readLease without t, for Eventually conditions.
func findLease(dstDB string) (leaseState, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var st leaseState
	err := ckptOf(dstDB).FindOne(ctx, bson.M{"_id": ckptID}).Decode(&st)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return leaseState{}, false, nil
	}
	if err != nil {
		return leaseState{}, false, err
	}
	return st, true, nil
}

// captureLog writes the package log to a buffer until the end of the test; read the buffer after
// the replicator has stopped.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := zlog.Logger
	zlog.Logger = zerolog.New(zerolog.SyncWriter(&buf)) // Run and the renewal goroutines write to it
	t.Cleanup(func() { zlog.Logger = prev })
	return &buf
}
