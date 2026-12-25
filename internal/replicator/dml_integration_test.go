//go:build integration

package replicator

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestIntegrationDML(t *testing.T) {
	db := prepare(t)
	// a small batch: some events go to the target because the batch is full, not because the stream is idle
	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 3, DB: db})

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	orders := srcClient.Database(db).Collection("orders")
	users := srcClient.Database(db).Collection("users")

	price, err := bson.ParseDecimal128("12345.6789")
	require.NoError(t, err)
	created := bson.NewDateTimeFromTime(time.Date(2026, 10, 13, 12, 30, 15, 123e6, time.UTC))

	// fields in "non-alphabetical" order, mixed types: the target must get the same bytes
	_, err = orders.InsertMany(ctx, []any{
		bson.D{
			{Key: "_id", Value: int32(1)},
			{Key: "z", Value: "last-first"},
			{Key: "price", Value: price},
			{Key: "created", Value: created},
			{Key: "qty", Value: int64(5)},
			{Key: "nested", Value: bson.D{
				{Key: "b", Value: int32(2)},
				{Key: "a", Value: bson.A{int32(1), "x", bson.D{{Key: "c", Value: true}}, 2.5}},
			}},
			{Key: "tags", Value: bson.A{"new", "hot"}},
		},
		bson.D{{Key: "_id", Value: int32(2)}, {Key: "b", Value: "replace me"}, {Key: "a", Value: int32(1)}},
		bson.D{{Key: "_id", Value: int32(3)}, {Key: "doomed", Value: true}},
		bson.D{{Key: "_id", Value: int32(4)}, {Key: "counter", Value: int32(0)}, {Key: "nested", Value: bson.D{}}},
	})
	require.NoError(t, err)

	_, err = orders.UpdateOne(ctx, bson.M{"_id": 1}, bson.D{
		{Key: "$set", Value: bson.D{{Key: "nested.b", Value: "two"}, {Key: "status", Value: "paid"}}},
		{Key: "$unset", Value: bson.D{{Key: "tags", Value: ""}}},
		{Key: "$inc", Value: bson.D{{Key: "qty", Value: int64(-2)}}},
	})
	require.NoError(t, err)
	_, err = orders.UpdateMany(ctx, bson.M{"_id": bson.M{"$in": bson.A{1, 4}}}, bson.D{
		{Key: "$inc", Value: bson.D{{Key: "counter", Value: int32(3)}}},
		{Key: "$set", Value: bson.D{{Key: "nested.deep.flag", Value: false}}},
	})
	require.NoError(t, err)
	_, err = orders.ReplaceOne(ctx, bson.M{"_id": 2}, bson.D{
		{Key: "y", Value: bson.A{created, price}},
		{Key: "x", Value: bson.D{{Key: "k", Value: bson.Null{}}}},
	})
	require.NoError(t, err)
	_, err = orders.DeleteOne(ctx, bson.M{"_id": 3})
	require.NoError(t, err)

	ids := []bson.ObjectID{bson.NewObjectID(), bson.NewObjectID(), bson.NewObjectID()}
	for i, id := range ids {
		_, err = users.InsertOne(ctx, bson.D{
			{Key: "_id", Value: id},
			{Key: "name", Value: fmt.Sprintf("user-%d", i)},
			{Key: "balance", Value: price},
			{Key: "seen", Value: bson.A{created}},
		})
		require.NoError(t, err)
	}
	_, err = users.UpdateOne(ctx, bson.M{"_id": ids[0]}, bson.D{{Key: "$push", Value: bson.D{{Key: "seen", Value: created}}}})
	require.NoError(t, err)
	_, err = users.DeleteOne(ctx, bson.M{"_id": ids[1]})
	require.NoError(t, err)
	_, err = users.UpdateOne(ctx, bson.M{"_id": ids[2]}, bson.D{{Key: "$unset", Value: bson.D{{Key: "balance", Value: ""}}}})
	require.NoError(t, err)

	rn.waitSame(db)
	// Applied grows after BulkWrite, so check it once the stream has settled
	rn.waitQuiet()

	// the target is not empty: the match is not because both sides are empty
	n, err := dstClient.Database(db).Collection("orders").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 3, n, "orders documents on the target")
	n, err = dstClient.Database(db).Collection("users").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 2, n, "users documents on the target")
	assert.NotNil(t, rn.ckptToken(), "checkpoint is saved")
	// 4 insert + 3 update (UpdateOne + UpdateMany on 2) + replace + delete; 3 insert + 2 update + delete
	assert.EqualValues(t, 15, rn.r.Applied())
}

func TestIntegrationTransaction(t *testing.T) {
	db := prepare(t)
	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	// the collections in advance: there must be no implicit create inside the transaction
	require.NoError(t, srcClient.Database(db).CreateCollection(ctx, "accounts"))
	require.NoError(t, srcClient.Database(db).CreateCollection(ctx, "ledger"))
	accounts := srcClient.Database(db).Collection("accounts")
	ledger := srcClient.Database(db).Collection("ledger")

	_, err := accounts.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "alice"}, {Key: "balance", Value: int64(100)}},
		bson.D{{Key: "_id", Value: "bob"}, {Key: "balance", Value: int64(50)}},
	})
	require.NoError(t, err)
	_, err = ledger.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}, {Key: "status", Value: "open"}})
	require.NoError(t, err)

	sess, err := srcClient.StartSession()
	require.NoError(t, err)
	defer sess.EndSession(context.Background())
	_, err = sess.WithTransaction(ctx, func(sc context.Context) (any, error) {
		ops := []func() error{
			func() error {
				_, e := accounts.InsertOne(sc, bson.D{{Key: "_id", Value: "carol"}, {Key: "balance", Value: int64(30)}})
				return e
			},
			func() error {
				_, e := accounts.UpdateOne(sc, bson.M{"_id": "alice"}, bson.D{{Key: "$inc", Value: bson.D{{Key: "balance", Value: int64(-30)}}}})
				return e
			},
			func() error { _, e := accounts.DeleteOne(sc, bson.M{"_id": "bob"}); return e },
			func() error {
				_, e := ledger.UpdateOne(sc, bson.M{"_id": 1}, bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "closed"}}}})
				return e
			},
			func() error {
				_, e := ledger.InsertOne(sc, bson.D{{Key: "_id", Value: int32(2)}, {Key: "from", Value: "alice"}, {Key: "to", Value: "carol"}})
				return e
			},
		}
		for _, op := range ops {
			if e := op(); e != nil {
				return nil, e
			}
		}
		return nil, nil
	})
	require.NoError(t, err)

	rn.waitSame(db)
	rn.waitQuiet()

	n, err := dstClient.Database(db).Collection("accounts").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 2, n, "accounts documents on the target")
	n, err = dstClient.Database(db).Collection("ledger").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 2, n, "ledger documents on the target")
	// 3 insert before the transaction + insert, update, delete, update, insert in the transaction
	assert.EqualValues(t, 8, rn.r.Applied())
}

func TestIntegrationResume(t *testing.T) {
	db := prepare(t)
	startTS := srcNow(t)
	rn := start(t, Config{StartTS: startTS, BatchSize: 1000, DB: db})

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	items := srcClient.Database(db).Collection("items")

	for i := range 3 {
		_, err := items.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(i)}, {Key: "v", Value: int32(0)}})
		require.NoError(t, err)
	}
	rn.waitSame(db)
	rn.waitQuiet()
	rn.stop()
	// while the replicator is stopped: only insert/update without a later delete, otherwise the
	// update comes with an empty fullDocument and does not get into Applied
	const n = 5
	for i := 3; i < 6; i++ {
		_, err := items.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(i)}, {Key: "v", Value: int32(0)}})
		require.NoError(t, err)
	}
	_, err := items.UpdateOne(ctx, bson.M{"_id": 0}, bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int32(1)}}}})
	require.NoError(t, err)
	_, err = items.UpdateOne(ctx, bson.M{"_id": 4}, bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int32(2)}}}})
	require.NoError(t, err)

	// StartTS is the same as on the first run, but it is ignored when there is a checkpoint
	rn2 := start(t, Config{StartTS: startTS, BatchSize: 1000, DB: db})
	rn2.waitSame(db)
	rn2.waitQuiet()

	assert.EqualValues(t, n, rn2.r.Applied(), "applied after the restart: only events after the stop, earlier ones are not repeated")
}

func TestIntegrationReplayIdempotent(t *testing.T) {
	db := prepare(t)

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	// "dump" before the window: collections with indexes on both clusters. In the window their
	// indexes and the collections themselves are dropped, and on the repeat we catch 26/27.
	for _, c := range []*mongo.Client{srcClient, dstClient} {
		for _, coll := range []string{"pre", "gone"} {
			_, err := c.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
				Keys:    bson.D{{Key: "k", Value: 1}},
				Options: options.Index().SetName(coll + "_k"),
			})
			require.NoError(t, err)
		}
	}
	lastSrcSec = srcOpTime(t).T
	startTS := srcNow(t)
	// the drop of gone is expected: allowed in both runs
	rn := start(t, Config{StartTS: startTS, BatchSize: 1000, DB: db, ApplyDrops: []string{db + ".gone"}})

	src := srcClient.Database(db)
	require.NoError(t, src.CreateCollection(ctx, "c")) // repeat: 48
	c := src.Collection("c")
	// the repeated update of X comes with an empty fullDocument (X is already deleted)
	_, err := c.InsertOne(ctx, bson.D{{Key: "_id", Value: "x"}, {Key: "v", Value: int32(1)}})
	require.NoError(t, err)
	_, err = c.UpdateOne(ctx, bson.M{"_id": "x"}, bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int32(2)}}}})
	require.NoError(t, err)
	_, err = c.DeleteOne(ctx, bson.M{"_id": "x"})
	require.NoError(t, err)
	_, err = c.InsertOne(ctx, bson.D{{Key: "_id", Value: "y"}, {Key: "v", Value: int32(1)}})
	require.NoError(t, err)
	_, err = c.UpdateOne(ctx, bson.M{"_id": "y"}, bson.D{{Key: "$inc", Value: bson.D{{Key: "v", Value: int32(1)}}}})
	require.NoError(t, err)

	_, err = c.Indexes().CreateOne(ctx, mongo.IndexModel{ // repeat: the index already exists
		Keys:    bson.D{{Key: "v", Value: -1}},
		Options: options.Index().SetName("c_v"),
	})
	require.NoError(t, err)
	require.NoError(t, src.Collection("pre").Indexes().DropOne(ctx, "pre_k"))   // repeat: 27
	require.NoError(t, src.Collection("gone").Indexes().DropOne(ctx, "gone_k")) // repeat: 26
	require.NoError(t, src.Collection("gone").Drop(ctx))

	rn.waitSame(db)
	rn.waitQuiet()
	rn.stop()
	// reset of the database checkpoint: the stream is read again from the same StartTS over the
	// ready target
	_, err = ckptOf(db).DeleteOne(ctx, bson.M{"_id": ckptID})
	require.NoError(t, err)

	rn2 := start(t, Config{StartTS: startTS, BatchSize: 1000, DB: db, ApplyDrops: []string{db + ".gone"}})
	// the target already matches, so first wait until the repeat has really run: insert X, delete
	// X, insert Y, update Y (update X is skipped)
	const m = 4
	rn2.waitUntil(func(c *assert.CollectT) error {
		assert.GreaterOrEqual(c, rn2.r.Applied(), int64(m), "applied operations")
		return nil
	}, "the replay did not reach %d applied operations within %s", m, waitTimeout)
	rn2.waitSame(db)
	rn2.waitQuiet()

	assert.EqualValues(t, m, rn2.r.Applied())
}

func TestIntegrationNoStartPoint(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	r := newIT(dstClient, Config{BatchSize: 1000, DB: db})

	err := r.Run(ctx)

	require.ErrorIs(t, err, ErrNoStartPoint)
	_, found := readLease(t, db)
	require.True(t, found, "document is created by acquiring the lease")

	require.NoError(t, r.Release(ctx))

	_, found = readLease(t, db)
	assert.False(t, found, "document without a position is deleted when the lease is released")
}

// The target rejected a write: Run returns an error, the checkpoint does not move past the rejected
// event, and after the target is fixed replication continues.
func TestIntegrationWriteError(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	// a unique index only on the target: it will not accept a second document with the same code
	dstC := dstClient.Database(db).Collection("c")
	_, err := dstC.Indexes().CreateOne(ctx, mongo.IndexModel{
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

	// a batch of one operation: the first document is written and committed, the second is not
	r, err := runErr(t, Config{StartTS: startTS, BatchSize: 1, DB: db})

	require.ErrorContains(t, err, "bulk write to "+db+".c")
	assert.True(t, mongo.IsDuplicateKeyError(err), "%v", err)
	assert.EqualValues(t, 1, r.Applied())

	// from the checkpoint we hit the second document again: the checkpoint did not move past it
	r, err = runErr(t, Config{BatchSize: 1000, DB: db})

	assert.True(t, mongo.IsDuplicateKeyError(err), "%v", err)
	assert.EqualValues(t, 0, r.Applied())

	// the target is fixed; Run of the same replicator, as in the retries of main: the tail of the
	// failed Run must not be applied a second time
	require.NoError(t, dstC.Indexes().DropOne(ctx, "c_code_u"))
	rn := startOn(t, r)
	rn.waitSame(db)
	rn.waitQuiet()

	assert.EqualValues(t, 1, rn.r.Applied())
}
