//go:build integration

package replicator

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	toxiproxy "github.com/Shopify/toxiproxy/v2/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/sergey-frv/mongo-replicator/internal/statefile"
	"github.com/sergey-frv/mongo-replicator/internal/traffic"
)

// netEnv holds the clients of a network test through the proxies src and dst.
type netEnv struct {
	t        *testing.T
	src, dst *mongo.Client
	traffic  *traffic.Counters
}

// netCase prepares a network test: clients through Toxiproxy with the dialers of traffic.Counters.
// Call it before start: the cleanup (the network is restored, the toxics are removed, the clients
// are closed) will run after the replicator has stopped. Without Toxiproxy the test is skipped.
func netCase(t *testing.T) *netEnv {
	t.Helper()
	if srcProxy == nil {
		t.Skip("IT_PROXY_API is not set: run network tests with make test-integration")
	}
	resetProxies(t) // leftovers of a failed test
	nc := &netEnv{t: t, traffic: &traffic.Counters{}}
	var err error
	nc.src, err = connectIT(options.Client().ApplyURI(srcProxyURI).
		SetAppName("cs-replicator").SetDialer(nc.traffic.SrcDialer()))
	require.NoError(t, err)
	nc.dst, err = connectIT(options.Client().ApplyURI(dstProxyURI).
		SetAppName("cs-replicator").SetWriteConcern(writeconcern.Majority()).
		SetDialer(nc.traffic.DstDialer()))
	require.NoError(t, err)
	t.Cleanup(func() {
		resetProxies(t)
		_ = nc.src.Disconnect(context.Background())
		_ = nc.dst.Disconnect(context.Background())
	})
	return nc
}

// resetProxies enables the proxies and removes all toxics.
func resetProxies(t *testing.T) {
	t.Helper()
	for _, p := range []*toxiproxy.Proxy{srcProxy, dstProxy} {
		require.NoError(t, p.Enable(), p.Name)
		toxics, err := p.Toxics()
		require.NoError(t, err, p.Name)
		for _, tx := range toxics {
			require.NoError(t, p.RemoveToxic(tx.Name), p.Name)
		}
	}
}

// newIT is a replicator on the clients through the proxies, with a short lease; the traffic is
// counted by nc.traffic.
func (nc *netEnv) newIT(cfg Config) *Replicator {
	cfg.Traffic = nc.traffic
	r := New(nc.src, nc.dst, cfg)
	r.leaseTTL, r.leaseRenew, r.stateEvery = itLeaseTTL, itLeaseRenew, itStateEvery
	return r
}

// Replication works through the proxies: DML reaches the target, the traffic goes through the
// dialers of the proxy clients.
func TestIntegrationNetProxy(t *testing.T) {
	db := prepare(t)
	nc := netCase(t)
	rn := startOn(t, nc.newIT(Config{StartTS: srcNow(t), BatchSize: 1000, DB: db}))

	size := insertPadded(t, db, 20)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	items := srcClient.Database(db).Collection("items")
	_, err := items.UpdateOne(ctx, bson.M{"_id": 1}, bson.D{{Key: "$set", Value: bson.D{{Key: "pad", Value: "y"}}}})
	require.NoError(t, err)
	_, err = items.DeleteOne(ctx, bson.M{"_id": 2})
	require.NoError(t, err)
	rn.waitSame(db)

	got := nc.traffic.Snapshot()
	assert.GreaterOrEqual(t, got.SrcIn, size, "the stream delivered all documents through the proxy")
	assert.GreaterOrEqual(t, got.DstOut, size, "the writes sent all documents through the proxy")
	assert.Positive(t, got.SrcOut, "requests to the source through the proxy")
	assert.Positive(t, got.DstIn, "responses of the target through the proxy")
}

// netPause is the pause before a retry in network tests (in main it is retryTimeout, 5 s).
const netPause = 200 * time.Millisecond

// retrier is a replicator in a goroutine that repeats Run after errors, like replicate in main.
// Network tests allow temporary errors of Run and wait for convergence across the outage.
type retrier struct {
	t    *testing.T
	r    *Replicator
	stop func()

	mu   sync.Mutex
	errs []error // errors of Run, except the cancellation by stop
}

// startRetry starts the retry loop and registers the stop (cancel, wait, Release) in t.Cleanup.
func startRetry(t *testing.T, r *Replicator) *retrier {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	rt := &retrier{t: t, r: r}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			err := r.Run(ctx)
			if ctx.Err() != nil {
				return
			}
			rt.mu.Lock()
			rt.errs = append(rt.errs, err)
			rt.mu.Unlock()
			r.SetRetry(err)
			select {
			case <-ctx.Done():
			case <-time.After(netPause):
			}
		}
	}()
	var once sync.Once
	rt.stop = func() {
		once.Do(func() {
			cancel()
			<-done
			release(t, r)
		})
	}
	t.Cleanup(rt.stop)
	return rt
}

// runErrs returns the errors of Run at the current moment.
func (rt *retrier) runErrs() []error {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return slices.Clone(rt.errs)
}

// waitErr waits for the n-th error of Run for no longer than timeout and returns it.
func (rt *retrier) waitErr(n int, timeout time.Duration) error {
	rt.t.Helper()
	var err error
	require.Eventually(rt.t, func() bool {
		errs := rt.runErrs()
		if len(errs) < n {
			return false
		}
		err = errs[n-1]
		return true
	}, timeout, 50*time.Millisecond, "Run did not return an error within %s", timeout)
	return err
}

// waitSame waits until the database with the same name matches on the clusters; errors of Run are allowed.
func (rt *retrier) waitSame(db string) {
	rt.t.Helper()
	require.EventuallyWithT(rt.t, func(c *assert.CollectT) {
		ok, diff := same(db)
		assert.True(c, ok, "database %s does not match: %s; Run errors: %v", db, diff, rt.runErrs())
	}, waitTimeout, pollEvery, "database %s did not match within %s", db, waitTimeout)
}

// srcWriter inserts on the source (directly, bypassing the proxy) documents with _id 0, 1, … into
// db.items until it is stopped, and remembers operationTime of each insert.
type srcWriter struct {
	stop func()
	mu   sync.Mutex
	at   []bson.Timestamp // at[i] is the insert time of the document with _id i
	err  error
}

func startWriter(t *testing.T, db string) *srcWriter {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	w := &srcWriter{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		c := srcClient.Database(db).Collection("items")
		for i := int32(0); ctx.Err() == nil; i++ {
			sess, err := srcClient.StartSession()
			if err == nil {
				_, err = c.InsertOne(mongo.NewSessionContext(ctx, sess), bson.D{{Key: "_id", Value: i}})
			}
			if err != nil {
				if ctx.Err() == nil {
					w.mu.Lock()
					w.err = err
					w.mu.Unlock()
				}
				if sess != nil {
					sess.EndSession(context.Background())
				}
				return
			}
			w.mu.Lock()
			w.at = append(w.at, *sess.OperationTime())
			w.mu.Unlock()
			sess.EndSession(context.Background())
			time.Sleep(20 * time.Millisecond) // load rate: an insert every 20 ms
		}
	}()
	var once sync.Once
	w.stop = func() {
		once.Do(func() {
			cancel()
			<-done
			assert.NoError(t, w.err, "write to the source")
		})
	}
	t.Cleanup(w.stop)
	return w
}

// times returns the insert times at the current moment.
func (w *srcWriter) times() []bson.Timestamp {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.at)
}

// waitApplied waits until at least n documents of db.items appear on the target.
func waitApplied(t *testing.T, db string, n int64) {
	t.Helper()
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		got, err := dstClient.Database(db).Collection("items").CountDocuments(ctx, bson.M{})
		return err == nil && got >= n
	}, waitTimeout, pollEvery, "the target did not get %d documents of %s.items within %s", n, db, waitTimeout)
}

// hang makes a proxy hang: a timeout toxic (timeout 0: the data is discarded, the connections are
// not closed) in both directions, otherwise requests reach the server without a response.
func hang(t *testing.T, p *toxiproxy.Proxy) {
	t.Helper()
	for _, stream := range []string{"upstream", "downstream"} {
		_, err := p.AddToxic("hang_"+stream, "timeout", stream, 1, toxiproxy.Attributes{"timeout": 0})
		require.NoError(t, err, p.Name)
	}
}

// The source is disconnected for longer than serverSelectionTimeoutMS: Run returns a temporary
// error and is repeated, or the driver reconnects the stream itself. After the recovery the target
// database matches the source, without losses and duplicates.
func TestIntegrationNetSrcDown(t *testing.T) {
	db := prepare(t)
	nc := netCase(t)
	rt := startRetry(t, nc.newIT(Config{StartTS: srcNow(t), BatchSize: 1000, DB: db}))
	w := startWriter(t, db)
	waitApplied(t, db, 5)

	require.NoError(t, srcProxy.Disable())
	time.Sleep(time.Second) // the outage reaches the replicator: the responses in flight have been read
	cut := nc.traffic.Snapshot().SrcIn
	assert.Never(t, func() bool { return nc.traffic.Snapshot().SrcIn != cut }, 3*time.Second, pollEvery,
		"the outage reached the replicator: nothing arrives from the source")
	assert.Equal(t, cut, nc.traffic.Snapshot().SrcIn, "the outage reached the replicator: nothing arrives from the source")
	require.NoError(t, srcProxy.Enable())
	time.Sleep(time.Second) // duration of writing after the recovery: the writer inserts for one more second
	w.stop()

	rt.waitSame(db)
	t.Logf("Run errors: %v", rt.runErrs())
}

// assertCkptBehind checks that the checkpoint has not got ahead of the data: all source documents
// with an insert time not later than clusterTime of the checkpoint are already on the target.
func assertCkptBehind(t *testing.T, db string, w *srcWriter) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var ck checkpoint
	err := ckptOf(db).FindOne(ctx, bson.M{"_id": ckptID}).Decode(&ck)
	require.NoError(t, err)
	at := w.times() // after reading the checkpoint: all inserts that it may cover
	var want []int32
	for i, ts := range at {
		if !ts.After(ck.ClusterTime) {
			want = append(want, int32(i)) //nolint:gosec // the number of inserts in the test is small
		}
	}
	got, err := dstClient.Database(db).Collection("items").CountDocuments(ctx, bson.M{"_id": bson.M{"$in": want}})
	require.NoError(t, err)
	assert.Equal(t, int64(len(want)), got, "checkpoint %v is ahead of the data on the target", ck.ClusterTime)
}

// The target is disconnected: writes on the source go on, Run is repeated; at no moment is the
// checkpoint newer than the data on the target, and after the recovery they converge.
func TestIntegrationNetDstDown(t *testing.T) {
	db := prepare(t)
	nc := netCase(t)
	rt := startRetry(t, nc.newIT(Config{StartTS: srcNow(t), BatchSize: 1000, DB: db}))
	w := startWriter(t, db)
	waitApplied(t, db, 5)

	// duration of the action: the outage lasts 4 s, the checkpoint is checked every 500 ms during
	// the outage and for 2 s after the recovery; it is read directly, bypassing the proxy
	require.NoError(t, dstProxy.Disable())
	for range 8 {
		time.Sleep(500 * time.Millisecond)
		assertCkptBehind(t, db, w)
	}
	require.NoError(t, dstProxy.Enable())
	for range 4 {
		time.Sleep(500 * time.Millisecond)
		assertCkptBehind(t, db, w)
	}
	w.stop()

	rt.waitSame(db)
	assertCkptBehind(t, db, w)
	assert.NotEmpty(t, rt.runErrs(), "without the target Run does not work longer than 2/3 of the lease term")
	t.Logf("Run errors: %v", rt.runErrs())
}

// The source hung (no data flows, the connections are not broken): Run returns an error when the driver
// interrupts the connections by the heartbeat timeouts; after the hang is removed, a retry and convergence.
// The wait is two heartbeat timeouts, 2 · (connectTimeoutMS + heartbeatFrequencyMS) from IT_SRC_PROXY_URI ≈ 5
// s, plus the server selection when the stream is reopened.
func TestIntegrationNetSrcHang(t *testing.T) {
	db := prepare(t)
	nc := netCase(t)
	rt := startRetry(t, nc.newIT(Config{StartTS: srcNow(t), BatchSize: 1000, DB: db}))
	w := startWriter(t, db)
	waitApplied(t, db, 5)

	before := len(rt.runErrs())
	hung := time.Now()
	hang(t, srcProxy)
	err := rt.waitErr(before+1, 15*time.Second)
	t.Logf("Run returned an error after %s: %v", time.Since(hung).Round(100*time.Millisecond), err)
	resetProxies(t)
	w.stop()

	rt.waitSame(db)
}

// The target hung for longer than 2/3 of the lease term: the process stops working
// (errLeaseExpiring) before the lease on the target expires; another process acquires the database
// only after that, and the first one gets ErrLeaseHeld after the network recovers.
func TestIntegrationNetDstHangLease(t *testing.T) {
	db := prepare(t)
	nc := netCase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*waitTimeout)
	defer cancel()

	cfg := Config{StartTS: srcNow(t), BatchSize: 1000, DB: db}
	r1 := nc.newIT(cfg)
	var (
		r1Err  error
		exitAt time.Time
	)
	r1Done := make(chan struct{})
	go func() {
		defer close(r1Done)
		r1Err = r1.Run(ctx)
		exitAt = time.Now()
	}()
	t.Cleanup(func() {
		cancel()
		<-r1Done
		release(t, r1)
	})
	_, err := srcClient.Database(db).Collection("items").InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
	require.NoError(t, err)
	waitApplied(t, db, 1)

	// the second process, connected directly to the target, tries to acquire the database while the
	// first one works
	r2 := newIT(dstClient, Config{BatchSize: 1000, DB: db})
	hang(t, dstProxy)
	// r1Until is the last expiry time of the first process's lease on the target: after the hang
	// the renewals do not reach the server, and the expiry time stops moving
	var r1Until, acquiredAt time.Time
	var unexpected error
	r1Owner := r1.owner // the condition runs in its own goroutine: copy the shared value before the call
	require.Eventually(t, func() bool {
		// an unexpected error ends the wait and is checked after it
		st, ok, err := findLease(db)
		if err != nil {
			unexpected = err
			return true
		}
		if ok && st.Owner == r1Owner {
			r1Until = st.LeaseUntil
		}
		_, err = r2.acquireLease(ctx)
		if err == nil {
			acquiredAt = time.Now()
			return true
		}
		if !errors.Is(err, ErrLeaseHeld) {
			unexpected = err
			return true
		}
		return false
	}, waitTimeout, 20*time.Millisecond, "the second process did not acquire the lease within %s", waitTimeout)
	require.NoError(t, unexpected, "the second process acquiring the lease: only ErrLeaseHeld was expected")
	rn2 := startOn(t, r2) // renews the acquired lease

	select {
	case <-r1Done:
	case <-time.After(waitTimeout):
		require.FailNow(t, "the first process did not stop")
	}

	require.ErrorIs(t, r1Err, errLeaseExpiring)
	assert.True(t, exitAt.Before(r1Until), "the first stopped at %s, lease until %s",
		exitAt.Format(time.StampMilli), r1Until.Format(time.StampMilli))
	assert.True(t, exitAt.Before(acquiredAt), "the first stopped at %s, the second acquired at %s",
		exitAt.Format(time.StampMilli), acquiredAt.Format(time.StampMilli))

	resetProxies(t)
	st, _ := readLease(t, db)
	assert.Equal(t, r2.owner, st.Owner, "the second process has the lease")

	// after the hang the connections of the first process do not recover at once
	require.Eventually(t, func() bool {
		rctx, rcancel := context.WithTimeout(ctx, 5*time.Second)
		defer rcancel()
		return errors.Is(r1.Run(rctx), ErrLeaseHeld)
	}, waitTimeout, netPause, "the first process gets ErrLeaseHeld")
	rn2.waitSame(db)
}

// After an outage and a recovery of the network the traffic counters grow, and the state file is
// updated again.
func TestIntegrationNetTraffic(t *testing.T) {
	db := prepare(t)
	nc := netCase(t)
	cfg := withState(Config{StartTS: srcNow(t), BatchSize: 1000, DB: db}, t.TempDir())
	rt := startRetry(t, nc.newIT(cfg))
	w := startWriter(t, db)
	waitApplied(t, db, 5)

	require.NoError(t, srcProxy.Disable())
	require.NoError(t, dstProxy.Disable())
	time.Sleep(3 * time.Second) // duration of the outage: both sides are unavailable for 3 s
	require.NoError(t, srcProxy.Enable())
	require.NoError(t, dstProxy.Enable())
	restored, before := time.Now(), nc.traffic.Snapshot()
	time.Sleep(time.Second) // duration of writing after the recovery: the writer inserts for one more second
	w.stop()
	rt.waitSame(db)

	after := nc.traffic.Snapshot()
	assert.Greater(t, after.SrcIn, before.SrcIn, "receiving from the source after recovery")
	assert.Greater(t, after.SrcOut, before.SrcOut, "sending to the source after recovery")
	assert.Greater(t, after.DstIn, before.DstIn, "receiving from the target after recovery")
	assert.Greater(t, after.DstOut, before.DstOut, "sending to the target after recovery")
	require.Eventually(t, func() bool {
		s, err := statefile.Load(cfg.StateFile)
		return err == nil && s.UpdatedAt.After(restored) && s.Traffic.DstOut > before.DstOut
	}, waitTimeout, pollEvery, "the state file is updated after recovery")
	t.Logf("Run errors: %v", rt.runErrs())
}
