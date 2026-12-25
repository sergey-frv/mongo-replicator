//go:build integration

package replicator

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// insertAt inserts a document on the source and returns operationTime of the write.
func insertAt(ctx context.Context, t *testing.T, c *mongo.Collection, id any) bson.Timestamp {
	t.Helper()
	sess, err := srcClient.StartSession()
	require.NoError(t, err)
	defer sess.EndSession(ctx)
	_, err = c.InsertOne(mongo.NewSessionContext(ctx, sess), bson.D{{Key: "_id", Value: id}})
	require.NoError(t, err)
	return *sess.OperationTime()
}

// The applied position (clusterTime of the checkpoint) is the time of the token, not of the last
// event: with writes only to other databases it advances by the post-batch token.
func TestIntegrationLagPosition(t *testing.T) {
	db := prepare(t)
	other := db + "_other"
	cleanDB(t, other)
	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	own := insertAt(ctx, t, srcClient.Database(db).Collection("items"), int32(1))
	rn.waitSame(db)
	rn.waitQuiet()

	assert.False(t, rn.ckptTime().Before(own), "checkpoint %v is behind the write %v", rn.ckptTime(), own)

	// a new context: the previous one could have been used up by waitSame and waitQuiet
	ctx, cancel = context.WithTimeout(context.Background(), 2*waitTimeout)
	defer cancel()

	// source time for the lag: ping with permissions on a single database
	now, err := rn.r.srcTime(ctx)

	require.NoError(t, err)
	assert.False(t, now.Before(own), "source time %v is behind the write %v", now, own)

	n := rn.r.Applied()
	foreign := insertAt(ctx, t, srcClient.Database(other).Collection("c"), int32(1))
	rn.waitUntil(func(c *assert.CollectT) error {
		ck, err := rn.r.loadCheckpoint(ctx) // reads only dst: safe while Run is working
		if err != nil {
			return err
		}
		assert.False(c, ck.ClusterTime.Before(foreign), "applied position %v", ck.ClusterTime)
		return nil
	}, "applied position did not reach the write to the other database %v", foreign)

	assert.Equal(t, n, rn.r.Applied(), "event of another database was applied")
}

// With a steady flow more frequent than maxAwaitTime (1 s) there are no empty getMores: a batch
// must be written when the server response has been read to the end, not wait for BatchSize events.
func TestIntegrationSteadyTrafficBoundedLag(t *testing.T) {
	db := prepare(t)
	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})

	ctx, cancel := context.WithTimeout(context.Background(), 2*waitTimeout)
	defer cancel()

	items := srcClient.Database(db).Collection("items")
	stop, done := make(chan struct{}), make(chan struct{})
	var writeErr error
	go func() {
		defer close(done)
		for i := int32(0); ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := items.InsertOne(ctx, bson.D{{Key: "_id", Value: i}}); err != nil {
				writeErr = err
				return
			}
			time.Sleep(200 * time.Millisecond) // load rate: an insert every 200 ms, more often than maxAwaitTime
		}
	}()
	stopWrites := func() {
		select {
		case <-stop:
		default:
			close(stop)
		}
		<-done
	}
	defer stopWrites()

	// writes come every 200 ms and do not stop: the target has to catch up on the move
	dstItems := dstClient.Database(db).Collection("items")
	require.Eventually(t, func() bool {
		n, err := dstItems.CountDocuments(ctx, bson.D{})
		return err == nil && n >= 5
	}, 5*time.Second, pollEvery, "the target got no batch while the stream was continuous")

	stopWrites()
	require.NoError(t, writeErr, "write to the source")
	rn.waitSame(db)
}

// An update of a large document: fullDocument (~9 MB) + updateDescription (~8 MB) would exceed 16
// MB; the stream removes updateDescription, and the event passes.
func TestIntegrationLargeUpdateEvent(t *testing.T) {
	db := prepare(t)
	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})

	ctx, cancel := context.WithTimeout(context.Background(), 2*waitTimeout)
	defer cancel()

	big := srcClient.Database(db).Collection("big")
	_, err := big.InsertOne(ctx, bson.D{
		{Key: "_id", Value: int32(1)},
		{Key: "a", Value: strings.Repeat("a", 1<<20)},
		{Key: "b", Value: strings.Repeat("b", 8<<20)},
	})
	require.NoError(t, err)

	_, err = big.UpdateOne(ctx, bson.M{"_id": int32(1)},
		bson.D{{Key: "$set", Value: bson.D{{Key: "b", Value: strings.Repeat("c", 8<<20)}}}})
	require.NoError(t, err)

	rn.waitSame(db)
}
