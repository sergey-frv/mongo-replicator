//go:build integration

package main

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	mongoopts "go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
)

// runVerifyTimeout is how long to wait for runVerify to return: checking a key means polling the
// checkpoint once per second and waiting for the verification stream.
const runVerifyTimeout = 60 * time.Second

// A schema without differences and no changed keys: code 0.
func TestIntegrationRunVerifyClean(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), runVerifyTimeout)
	defer cancel()
	src, dst, db, since := prepareVerify(ctx, t)
	followCkpt(t, src, dst, db)

	code := waitRunVerify(t, verifyOpts(t, db, since))

	assert.Equal(t, 0, code)
}

// A corrupted document on the target is a defect, code 1.
func TestIntegrationRunVerifyDefect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), runVerifyTimeout)
	defer cancel()
	src, dst, db, since := prepareVerify(ctx, t)
	_, err := src.Database(db).Collection("items").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "v", Value: "a"}})
	require.NoError(t, err)
	_, err = dst.Database(db).Collection("items").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "v", Value: "corrupt"}})
	require.NoError(t, err)
	followCkpt(t, src, dst, db)

	code := waitRunVerify(t, verifyOpts(t, db, since))

	assert.Equal(t, 1, code)
}

// itURIs are the URIs of the compose clusters. Separate variables, not SRC_URI/DST_URI: the tests
// delete databases, and a shell with a loaded .env must not point them at production clusters.
func itURIs(t *testing.T) (srcURI, dstURI string) {
	t.Helper()
	srcURI, dstURI = os.Getenv("IT_SRC_URI"), os.Getenv("IT_DST_URI")
	require.NotEmpty(t, srcURI, "IT_SRC_URI is not set: run integration tests with make test-integration")
	require.NotEmpty(t, dstURI, "IT_DST_URI is not set: run integration tests with make test-integration")
	return srcURI, dstURI
}

// verifyOpts are the options of a verification of the pair of databases with the same name db from
// since until it catches up with the checkpoint; the position and report files are in the temporary
// directory of the test.
func verifyOpts(t *testing.T, db string, since uint32) verifyOptions {
	t.Helper()
	srcURI, dstURI := itURIs(t)
	return verifyOptions{
		commonOptions: commonOptions{Src: srcURI, Dst: dstURI, DB: db, DstDB: db, StateDir: t.TempDir()},
		Since:         since, Rate: 200, Sample: 1, UntilCaughtUp: true,
	}
}

// waitRunVerify starts runVerify in a goroutine and waits for its exit code.
func waitRunVerify(t *testing.T, opts verifyOptions) int {
	t.Helper()
	done := make(chan int, 1)
	go func() {
		done <- runVerify(opts, mongoopts.Client().ApplyURI(opts.Src), mongoopts.Client().ApplyURI(opts.Dst))
	}()
	select {
	case code := <-done:
		return code
	case <-time.After(runVerifyTimeout):
		require.FailNow(t, "runVerify did not return")
		return 0
	}
}

// prepareVerify connects to the clusters and gives the test a clean database with the same name on
// both (dropped in cleanup) and the start of the verification, a second of the source after the
// database drop: otherwise the verification stream would see dropDatabase of the leftovers and end.
func prepareVerify(ctx context.Context, t *testing.T) (src, dst *mongo.Client, db string, since uint32) {
	t.Helper()
	srcURI, dstURI := itURIs(t)
	src, dst = itClient(ctx, t, srcURI), itClient(ctx, t, dstURI)
	db = "it_" + snake(t.Name())
	dropBoth := func(ctx context.Context) error {
		if err := src.Database(db).Drop(ctx); err != nil {
			return err
		}
		return dst.Database(db).Drop(ctx)
	}
	require.NoError(t, dropBoth(ctx), "leftovers of failed runs: containers stay alive between runs")
	t.Cleanup(func() { assert.NoError(t, dropBoth(context.Background())) })

	name := t.Name()
	dropped, err := appendNote(ctx, src, name)
	require.NoError(t, err, "no-op in the source oplog")
	var now bson.Timestamp
	var noteErr error
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ts, err := appendNote(ctx, src, name)
		if err != nil {
			noteErr = err // an unexpected error ends the wait and is checked after it
			return
		}
		now = ts
		assert.Greater(c, ts.T, dropped.T, "source time does not advance: %d", ts.T)
	}, 5*time.Second, 100*time.Millisecond, "source time did not pass the second of the database drop")
	require.NoError(t, noteErr, "no-op in the source oplog")
	return src, dst, db, now.T
}

// itClient connects to uri; the client is disconnected in cleanup.
func itClient(ctx context.Context, t *testing.T, uri string) *mongo.Client {
	t.Helper()
	c, err := connect(ctx, mongoopts.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Disconnect(context.Background()) })
	return c
}

// followCkpt writes a no-op to the source oplog every 100 ms and sets the checkpoint of db to it,
// until the end of the test: a "replicator" without lag (the test prepares the target data itself),
// and the verification stream advances without waiting for the no-op of the server once in 10 s.
func followCkpt(t *testing.T, src, dst *mongo.Client, db string) {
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
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			ts, err := appendNote(ctx, src, name)
			if err == nil {
				// the token is a stub that TokenTime cannot parse: the position is clusterTime
				_, err = dst.Database(db).Collection(replicator.CheckpointColl).ReplaceOne(ctx,
					bson.M{"_id": "checkpoint"},
					bson.M{"_id": "checkpoint", "token": bson.M{"_data": "00"}, "clusterTime": ts, "db": db, "dst_db": db},
					mongoopts.Replace().SetUpsert(true))
			}
			cancel()
			if !assert.NoError(t, err, "checkpoint follows the source time") {
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(stop)
		<-done
	})
}

// appendNote writes a no-op with the label name to the source oplog and returns its time; without
// t, for Eventually conditions and goroutines.
func appendNote(ctx context.Context, src *mongo.Client, name string) (bson.Timestamp, error) {
	raw, err := src.Database("admin").RunCommand(ctx, bson.D{
		{Key: "appendOplogNote", Value: 1},
		{Key: "data", Value: bson.D{{Key: "it", Value: name}}},
	}).Raw()
	if err != nil {
		return bson.Timestamp{}, err
	}
	ts, i := raw.Lookup("operationTime").Timestamp()
	return bson.Timestamp{T: ts, I: i}, nil
}

// snake turns a test name into a database name:
// TestIntegrationRunVerifyClean → integration_run_verify_clean.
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
