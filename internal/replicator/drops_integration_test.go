//go:build integration

package replicator

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// dropDatabase on the source: the drops of the collections come before it, so without permissions
// the replicator stops on the first drop; if all of them are allowed, on dropDatabase itself, which
// is never allowed.
func TestIntegrationDropDatabaseStops(t *testing.T) {
	db := prepare(t)
	dstDB := db + "_v2"
	cleanDB(t, dstDB)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	startTS := srcNow(t)
	for _, coll := range []string{"a", "b"} {
		for i := range 2 {
			_, err := srcClient.Database(db).Collection(coll).InsertOne(ctx, bson.D{{Key: "_id", Value: int32(i)}})
			require.NoError(t, err)
		}
	}
	require.NoError(t, srcClient.Database(db).Drop(ctx))

	// the order of the collection drops in dropDatabase is arbitrary
	r, err := runErr(t, Config{StartTS: startTS, BatchSize: 1000, DB: db, DstDB: dstDB})

	var de *DropError
	require.ErrorAs(t, err, &de)
	assert.False(t, de.Database)
	assert.Contains(t, []string{db + ".a", db + ".b"}, de.NS)
	assert.EqualValues(t, 4, r.Applied())
	colls, err := collNames(ctx, dstClient, dstDB)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, colls, "collections on the target are intact")

	// permission only for a: with any order it stops on b, b is intact on the target
	_, err = runErr(t, Config{BatchSize: 1000, DB: db, DstDB: dstDB, ApplyDrops: []string{db + ".a"}})

	require.ErrorAs(t, err, &de)
	assert.False(t, de.Database)
	assert.Equal(t, db+".b", de.NS)
	n, err := dstClient.Database(dstDB).Collection("b").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 2, n, "collection without a drop permission is intact on the target")

	// with permission for both: both are dropped on the target, it stops on dropDatabase (a could
	// have been dropped by the previous run, then its permission is not used)
	r, err = runErr(t, Config{BatchSize: 1000, DB: db, DstDB: dstDB, ApplyDrops: []string{db + ".a", db + ".b"}})

	require.ErrorAs(t, err, &de)
	assert.True(t, de.Database)
	assert.Equal(t, db, de.NS)
	assert.NotContains(t, r.applyDrops, db+".b", "permission for b is used up")
	colls, err = collNames(ctx, dstClient, dstDB)
	require.NoError(t, err)
	assert.Empty(t, colls)
	assert.False(t, dbExists(ctx, t, dstClient, db), "source database %s appeared on the target", db)

	// the checkpoint is before dropDatabase: a restart stops on it again
	_, err = runErr(t, Config{BatchSize: 1000, DB: db, DstDB: dstDB})

	require.ErrorAs(t, err, &de)
	assert.True(t, de.Database)
}

// The drop of a collection that exists on the target stops the replicator: everything before the
// drop is on the target, the collection itself is intact on the target, a restart from the
// checkpoint stops on the same drop.
func TestIntegrationDropStops(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	startTS := srcNow(t)
	src := srcClient.Database(db)
	keep, gone := src.Collection("keep"), src.Collection("gone")
	for i := range 2 {
		_, err := keep.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(i)}})
		require.NoError(t, err)
	}
	for i := range 3 {
		_, err := gone.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(i)}})
		require.NoError(t, err)
	}
	require.NoError(t, gone.Drop(ctx))
	_, err := keep.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(10)}}) // after the drop: not applied
	require.NoError(t, err)

	r, err := runErr(t, Config{StartTS: startTS, BatchSize: 1000, DB: db})

	var de *DropError
	require.ErrorAs(t, err, &de)
	assert.Equal(t, db+".gone", de.NS)
	assert.False(t, de.Database)
	assert.EqualValues(t, 5, r.Applied())
	count := func(coll string) int64 {
		n, countErr := dstClient.Database(db).Collection(coll).CountDocuments(ctx, bson.D{})
		require.NoError(t, countErr)
		return n
	}
	assert.EqualValues(t, 3, count("gone"), "collection on the target is intact")
	assert.EqualValues(t, 2, count("keep"), "write after the drop is not applied")

	r, err = runErr(t, Config{BatchSize: 1000, DB: db})

	require.ErrorAs(t, err, &de)
	assert.Equal(t, db+".gone", de.NS)
	assert.EqualValues(t, 0, r.Applied())
}

// The drop of a collection that is not on the target (a view is not carried over) is a WARN,
// replication goes on.
func TestIntegrationDropAbsentOnTarget(t *testing.T) {
	db := prepare(t)
	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	src := srcClient.Database(db)
	c := src.Collection("c")

	_, err := c.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
	require.NoError(t, err)
	require.NoError(t, src.CreateView(ctx, "v", "c", mongo.Pipeline{}))
	require.NoError(t, src.Collection("v").Drop(ctx))
	// a time series collection comes as create with viewOn: it is not created on the target, its
	// drop is skipped too
	require.NoError(t, src.CreateCollection(ctx, "ts", options.CreateCollection().
		SetTimeSeriesOptions(options.TimeSeries().SetTimeField("t"))))
	_, err = src.Collection("ts").InsertOne(ctx, bson.D{{Key: "t", Value: time.Now()}})
	require.NoError(t, err)
	require.NoError(t, src.Collection("ts").Drop(ctx))
	_, err = c.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(2)}})
	require.NoError(t, err)

	rn.waitSame(db)
	rn.waitQuiet()

	assert.EqualValues(t, 2, rn.r.Applied())
	d := rn.r.Status().LastDDL
	require.NotNil(t, d)
	assert.Equal(t, "drop", d.Op)
	assert.Equal(t, db+".ts", d.NS)
	assert.Equal(t, "not on the target, skipped", d.Details)
}

// A rename of a collection that is not on the target (created before the start, the full load did
// not carry it over): NamespaceNotFound is skipped, and the DDL is visible in the status.
func TestIntegrationRenameAbsentOnTargetStatus(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	require.NoError(t, srcClient.Database(db).CreateCollection(ctx, "a"))
	lastSrcSec = srcOpTime(t).T // create is before StartTS
	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})

	renameColl(ctx, t, db, "a", "b")
	rn.waitUntil(func(c *assert.CollectT) error {
		d := rn.r.Status().LastDDL
		require.NotNil(c, d, "DDL in the status")
		assert.Equal(c, "rename", d.Op, "last DDL")
		return nil
	}, "rename did not appear in the status within %s", waitTimeout)

	s := rn.r.Status()
	assert.Equal(t, db+".a", s.LastDDL.NS)
	assert.Equal(t, StateRunning, s.State, "target error is ignored")
}

// A view from the full load exists on the target: its drop is applied without a stop, a view holds no data.
func TestIntegrationDropViewFromDump(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	src, dst := srcClient.Database(db), dstClient.Database(db)
	for _, d := range []*mongo.Database{src, dst} {
		require.NoError(t, d.CreateCollection(ctx, "c"))
		require.NoError(t, d.CreateView(ctx, "v", "c", mongo.Pipeline{}))
	}

	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})

	require.NoError(t, src.Collection("v").Drop(ctx))
	_, err := src.Collection("c").InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
	require.NoError(t, err)
	rn.waitSame(db)
	rn.waitQuiet()

	names, err := dst.ListCollectionNames(ctx, bson.M{"name": "v"})
	require.NoError(t, err)
	assert.Empty(t, names, "view on the target must be dropped")
}

// $out goes through the temporary collection tmp.agg_out.*: a successful one is a rename over the
// target, a failed one is a drop of the temporary collection. Neither stops the replicator.
func TestIntegrationFailedOut(t *testing.T) {
	db := prepare(t)
	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	src := srcClient.Database(db)
	c, out := src.Collection("c"), src.Collection("out")

	_, err := c.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: int32(1)}, {Key: "k", Value: "a"}},
		bson.D{{Key: "_id", Value: int32(2)}, {Key: "k", Value: "b"}},
	})
	require.NoError(t, err)
	_, err = out.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "k", Value: 1}}, Options: options.Index().SetName("out_k_u").SetUnique(true),
	})
	require.NoError(t, err)

	// a successful $out: the indexes of out are carried over to the temporary collection
	cur, err := c.Aggregate(ctx, mongo.Pipeline{{{Key: "$out", Value: "out"}}})
	require.NoError(t, err)
	require.NoError(t, cur.Close(ctx))
	rn.waitSame(db)

	// a duplicate of k: the unique index of the temporary collection will not accept $out
	_, err = c.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(3)}, {Key: "k", Value: "a"}})
	require.NoError(t, err)
	_, err = c.Aggregate(ctx, mongo.Pipeline{{{Key: "$out", Value: "out"}}})
	require.Error(t, err)
	require.True(t, mongo.IsDuplicateKeyError(err), "%v", err)

	_, err = c.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(4)}, {Key: "k", Value: "d"}})
	require.NoError(t, err)

	rn.waitSame(db)
	rn.waitQuiet()

	tmp, err := dstClient.Database(db).ListCollectionNames(ctx, bson.M{"name": bson.M{"$regex": `^tmp\.agg_out\.`}})
	require.NoError(t, err)
	assert.Empty(t, tmp, "temporary $out collection is left on the target")
	n, err := dstClient.Database(db).Collection("out").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 2, n, "out documents on the target")
}

// --apply-drop: an allowed drop is applied in the target database once; a second drop of the
// recreated collection in the same process (Run of the same replicator) is a stop again.
func TestIntegrationApplyDrop(t *testing.T) {
	db := prepare(t)
	dstDB := db + "_v2"
	cleanDB(t, dstDB)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	src := srcClient.Database(db)
	c, keep := src.Collection("c"), src.Collection("keep")
	startTS := srcNow(t)
	_, err := c.InsertMany(ctx, []any{bson.D{{Key: "_id", Value: int32(1)}}, bson.D{{Key: "_id", Value: int32(2)}}})
	require.NoError(t, err)
	_, err = keep.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
	require.NoError(t, err)
	require.NoError(t, c.Drop(ctx))
	_, err = keep.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(2)}})
	require.NoError(t, err)

	logs := captureLog(t)
	rn := start(t, Config{StartTS: startTS, BatchSize: 1000, DB: db, DstDB: dstDB, ApplyDrops: []string{db + ".c"}})
	rn.waitSameDBs(db, dstDB)
	rn.waitQuiet()

	// recreation: create and insert are applied
	_, err = c.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(3)}})
	require.NoError(t, err)
	rn.waitSameDBs(db, dstDB)
	rn.waitQuiet()
	rn.stop()

	assert.Empty(t, rn.r.applyDrops, "permission is used up")
	assert.Contains(t, logs.String(), "drop applied because of --apply-drop")
	assert.False(t, dbExists(ctx, t, dstClient, db), "source database %s appeared on the target", db)

	require.NoError(t, c.Drop(ctx))
	runCtx, runCancel := context.WithTimeout(ctx, waitTimeout)
	defer runCancel()
	err = rn.r.Run(runCtx)

	require.NoError(t, runCtx.Err(), "Run must stop at the drop before the timeout")
	var de *DropError
	require.ErrorAs(t, err, &de)
	assert.Equal(t, db+".c", de.NS)
	n, err := dstClient.Database(dstDB).Collection("c").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, n, "recreated collection on the target is intact")
}
