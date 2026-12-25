//go:build integration

package verify

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
)

const waitTimeout = 30 * time.Second

var (
	srcClient, dstClient *mongo.Client
	srcURI, dstURI       string
	// second of the last operation on the source made by the harness of the previous test (or by
	// prepare of the current one); srcNow waits until the time moves past it
	lastSrcSec uint32
)

func TestMain(m *testing.M) {
	// separate variables, not SRC_URI/DST_URI: the tests delete databases, and a shell with a
	// loaded .env must not point them at production clusters
	srcURI = os.Getenv("IT_SRC_URI")
	dstURI = os.Getenv("IT_DST_URI")
	if srcURI == "" || dstURI == "" {
		log.Fatal("IT_SRC_URI and IT_DST_URI are not set: run integration tests with make test-integration")
	}

	var err error
	if srcClient, err = connectIT(options.Client().ApplyURI(srcURI).SetAppName("mongo-replicator-verify")); err != nil {
		log.Fatalf("source: %v", err)
	}
	if dstClient, err = connectIT(options.Client().ApplyURI(dstURI).
		SetAppName("mongo-replicator-verify").
		SetWriteConcern(writeconcern.Majority())); err != nil {
		log.Fatalf("target: %v", err)
	}

	code := m.Run()
	_ = srcClient.Disconnect(context.Background())
	_ = dstClient.Disconnect(context.Background())
	os.Exit(code)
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

// snake turns a test name into a database name: TestIntegrationSchema/sub → integration_schema_sub.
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

// appendSrcNote writes a no-op with the label name to the source oplog and returns its time;
// without t, for Eventually conditions. Otherwise, on an idle cluster, operationTime advances only
// once in 10 s.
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

// srcNow is the current source time, already past the second of the last harness operation: --since
// is rounded to a second, and otherwise a verification from it would capture the tail of the
// previous test, including its cleanup dropDatabase.
func srcNow(t *testing.T) bson.Timestamp {
	t.Helper()
	name, last := t.Name(), lastSrcSec // the condition runs in its own goroutine: copy the global value before the call
	var ts bson.Timestamp
	var noteErr error
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		op, err := appendSrcNote(name)
		if err != nil {
			noteErr = err // an unexpected error ends the wait and is checked after it
			return
		}
		ts = op
		assert.Greater(c, ts.T, last, "source time does not advance: %d", ts.T)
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
	ts, err := appendSrcNote(t.Name())
	require.NoError(t, err, "no-op in the source oplog")
	lastSrcSec = ts.T
}

// prepare gives a test a clean database with the same name on both clusters (on the target,
// together with the checkpoint) and drops it in cleanup.
func prepare(t *testing.T) (db string) {
	t.Helper()
	db = "it_" + snake(t.Name())
	dropDB(t, db) // leftovers of failed runs: the containers live between runs
	t.Cleanup(func() { dropDB(t, db) })
	return db
}

// writeCkpt writes to the target a checkpoint of the pair of databases with the same name db and
// the position at: the token is a stub that TokenTime cannot parse, so the position is taken from
// clusterTime.
func writeCkpt(t *testing.T, db string, at bson.Timestamp) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	require.NoError(t, setCkpt(ctx, db, at))
}

// setCkpt is writeCkpt without t: for goroutines and Eventually conditions.
func setCkpt(ctx context.Context, db string, at bson.Timestamp) error {
	_, err := dstClient.Database(db).Collection(replicator.CheckpointColl).ReplaceOne(ctx,
		bson.M{"_id": "checkpoint"},
		bson.M{"_id": "checkpoint", "token": bson.M{"_data": "00"}, "clusterTime": at, "db": db, "dst_db": db},
		options.Replace().SetUpsert(true))
	return err
}

// A check of the harness: writeCkpt writes the position that AppliedPosition reads.
func TestIntegrationWriteCkpt(t *testing.T) {
	db := prepare(t)
	at := srcNow(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	writeCkpt(t, db, at)

	got, ok, err := replicator.AppliedPosition(ctx, dstClient, db, db)
	require.NoError(t, err)
	assert.True(t, ok, "checkpoint position exists")
	assert.Equal(t, at, got)
}
