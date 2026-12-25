//go:build integration

package replicator

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// The checkpoint is read from the primary even if the target URI has readPreference=secondary. A
// single-node replica set has no secondary: an inherited read preference would make loadCheckpoint
// fail on server selection.
func TestIntegrationCheckpointReadsPrimary(t *testing.T) {
	db := prepare(t)
	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	items := srcClient.Database(db).Collection("items")
	_, err := items.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
	require.NoError(t, err)
	rn.waitSame(db)
	rn.waitQuiet()
	rn.stop()

	secDst, err := mongo.Connect(options.Client().ApplyURI(dstURI).
		SetAppName("cs-replicator").
		SetWriteConcern(writeconcern.Majority()).
		SetReadPreference(readpref.Secondary()).
		SetServerSelectionTimeout(2 * time.Second))
	require.NoError(t, err)
	t.Cleanup(func() { _ = secDst.Disconnect(context.Background()) })

	// without StartTS: Run has to read the checkpoint, otherwise it returns ErrNoStartPoint
	rn2 := startOn(t, newIT(secDst, Config{BatchSize: 1000, DB: db}))
	_, err = items.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(2)}})
	require.NoError(t, err)
	rn2.waitSame(db)
}

// Two processes for different databases write to one target cluster: each target database has its
// own reserved checkpoint collection, both databases converge independently.
func TestIntegrationTwoProcessesOneTarget(t *testing.T) {
	dbA := prepare(t)
	dbB := dbA + "_b"
	cleanDB(t, dbB)

	startTS := srcNow(t)
	rnA := start(t, Config{StartTS: startTS, BatchSize: 1000, DB: dbA})
	rnB := start(t, Config{StartTS: startTS, BatchSize: 1000, DB: dbB})

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	a := srcClient.Database(dbA).Collection("items")
	b := srcClient.Database(dbB).Collection("items")
	for i := range 3 {
		_, err := a.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(i)}, {Key: "db", Value: "a"}})
		require.NoError(t, err)
		_, err = b.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(i)}, {Key: "db", Value: "b"}})
		require.NoError(t, err)
	}
	_, err := a.UpdateOne(ctx, bson.M{"_id": 0}, bson.M{"$set": bson.M{"x": 1}})
	require.NoError(t, err)
	_, err = b.DeleteOne(ctx, bson.M{"_id": 1})
	require.NoError(t, err)

	rnA.waitSame(dbA)
	rnB.waitSame(dbB)
	rnA.waitQuiet()
	rnB.waitQuiet()

	assert.EqualValues(t, 4, rnA.r.Applied(), "3 inserts + update, only of its own database")
	assert.EqualValues(t, 4, rnB.r.Applied(), "3 inserts + delete, only of its own database")
	assert.Equal(t, dbPair{src: dbA, dst: dbA}, rnA.ckptPair())
	assert.Equal(t, dbPair{src: dbB, dst: dbB}, rnB.ckptPair())

	for _, db := range []string{dbA, dbB} {
		n, err := ckptOf(db).CountDocuments(ctx, bson.D{})
		require.NoError(t, err)
		assert.EqualValues(t, 1, n, "one checkpoint document in the reserved collection of %s", db)
	}
}

// The checkpoint is in the reserved collection of the target database: there is no separate
// database on the target, and the source database (with --dst-db) does not appear.
func TestIntegrationCheckpointInDstDB(t *testing.T) {
	db := prepare(t)
	dstDB := db + "_v2"
	cleanDB(t, dstDB)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	// a database of the old format could have remained in the container from old runs
	require.NoError(t, dstClient.Database("_replicator").Drop(ctx))
	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db, DstDB: dstDB})

	_, err := srcClient.Database(db).Collection("items").InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
	require.NoError(t, err)
	rn.waitSameDBs(db, dstDB)
	rn.waitQuiet()

	var doc struct {
		DB    string   `bson:"db"`
		DstDB string   `bson:"dst_db"`
		Owner string   `bson:"owner"`
		Token bson.Raw `bson:"token"`
	}
	require.NoError(t, ckptOf(dstDB).FindOne(ctx, bson.M{"_id": ckptID}).Decode(&doc))
	assert.Equal(t, db, doc.DB)
	assert.Equal(t, dstDB, doc.DstDB)
	assert.Equal(t, rn.r.owner, doc.Owner)
	assert.NotNil(t, doc.Token)
	n, err := ckptOf(dstDB).CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, n, "documents in the reserved collection")

	names, err := dstClient.Database(dstDB).ListCollectionNames(ctx, bson.D{})
	require.NoError(t, err)
	slices.Sort(names)
	assert.Equal(t, []string{ckptColl, "items"}, names)
	assert.False(t, dbExists(ctx, t, dstClient, "_replicator"), "no separate checkpoint database on the target")
	assert.False(t, dbExists(ctx, t, dstClient, db), "source database %s appeared on the target", db)
}

// The reserved collection was dropped manually: during work, ErrLeaseLost on the next renewal
// (the document is not recreated); on a restart without --start-ts, ErrNoStartPoint.
func TestIntegrationCheckpointCollDropped(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})
	_, err := srcClient.Database(db).Collection("items").InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
	require.NoError(t, err)
	rn.waitSame(db)
	rn.waitQuiet()

	require.NoError(t, ckptOf(db).Drop(ctx))
	require.ErrorIs(t, rn.waitExit(), ErrLeaseLost)
	rn.stop()

	_, found := readLease(t, db)
	assert.False(t, found, "neither renewal nor Release recreates the document")

	_, err = runErr(t, Config{BatchSize: 1000, DB: db})

	require.ErrorIs(t, err, ErrNoStartPoint)
	_, found = readLease(t, db)
	assert.False(t, found, "document without a position is deleted when the lease is released")
}

// The reserved collection on the source (the source was the target during a reverse replication):
// its insert/update/delete/drop, interleaved with writes to an ordinary collection, do not go into
// the stream: the ordinary one reaches the target, and the reserved one on the target has only the
// checkpoint document.
func TestIntegrationCheckpointCollFiltered(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})
	src := srcClient.Database(db)
	items, svc := src.Collection("items"), src.Collection(ckptColl)

	for i := range 20 {
		_, err := items.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(i)}})
		require.NoError(t, err)
		// the same _id as the checkpoint: an event that reached the target would overwrite the position
		_, err = svc.UpdateOne(ctx, bson.M{"_id": ckptID},
			bson.M{"$set": bson.M{"token": "foreign", "i": i}}, options.UpdateOne().SetUpsert(true))
		require.NoError(t, err)
		_, err = svc.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(i)}})
		require.NoError(t, err)
		if i%2 == 0 {
			_, err = svc.DeleteOne(ctx, bson.M{"_id": int32(i)})
			require.NoError(t, err)
		}
	}
	require.NoError(t, svc.Drop(ctx)) // the drop of the reserved collection does not arrive either: otherwise *DropError
	_, err := items.InsertOne(ctx, bson.D{{Key: "_id", Value: "last"}})
	require.NoError(t, err)
	rn.waitSame(db)
	rn.waitQuiet()

	var docs []bson.M
	cur, err := ckptOf(db).Find(ctx, bson.D{})
	require.NoError(t, err)
	require.NoError(t, cur.All(ctx, &docs))
	require.Len(t, docs, 1, "%v", docs)
	assert.Equal(t, ckptID, docs[0]["_id"])
	assert.Equal(t, db, docs[0]["db"])
	assert.NotContains(t, docs[0], "i")
	assert.EqualValues(t, 21, rn.r.Applied())
}

// A rename on the source to the reserved name or from it is the permanent ErrReservedCollection: it
// is not sent to the target, the checkpoint stays before the event, a restart hits it again.
func TestIntegrationRenameReserved(t *testing.T) {
	cases := []struct {
		name, from, to string
		dst            []string // target collections after the error
	}{
		{"to", "foo", ckptColl, []string{"foo", "keep"}}, // test name → database name: ≤ 63 bytes
		{"from", ckptColl, "foo", []string{"keep"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			db := prepare(t)
			ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
			defer cancel()

			startTS := srcNow(t)
			src := srcClient.Database(db)
			_, err := src.Collection("keep").InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
			require.NoError(t, err)
			_, err = src.Collection(c.from).InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
			require.NoError(t, err)
			renameColl(ctx, t, db, c.from, c.to)

			r, err := runErr(t, Config{StartTS: startTS, BatchSize: 1000, DB: db})

			require.ErrorIs(t, err, ErrReservedCollection)
			d := r.Status().LastDDL
			assert.True(t, d == nil || d.Op != "rename", "rename got into the status as applied: %+v", d)
			names, err := collNames(ctx, dstClient, db)
			require.NoError(t, err)
			assert.Equal(t, c.dst, names, "rename was not sent to the target")
			n, err := ckptOf(db).CountDocuments(ctx, bson.D{})
			require.NoError(t, err)
			assert.EqualValues(t, 1, n, "only the checkpoint in the reserved collection of the target")
			ck, found := readLease(t, db)
			require.True(t, found)
			assert.NotNil(t, ck.Token, "DML before the rename is committed")

			r, err = runErr(t, Config{BatchSize: 1000, DB: db})

			require.ErrorIs(t, err, ErrReservedCollection)
			assert.EqualValues(t, 0, r.Applied())
		})
	}
}

// The token is not parsed: clusterTime of the checkpoint is the time of the last event.
func TestIntegrationSaveTokenUnparsedTime(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	r := newIT(dstClient, Config{BatchSize: 1000, DB: db})
	_, err := r.acquireLease(ctx)
	require.NoError(t, err, "saveToken writes only under the lease")
	r.lastTS = bson.Timestamp{T: 1000, I: 3}
	token, err := bson.Marshal(bson.M{"_data": "zz"})
	require.NoError(t, err)

	require.NoError(t, r.saveToken(ctx, token))

	assert.Equal(t, r.lastTS, r.appliedTS)
	rn := &runner{t: t, r: r}
	assert.Equal(t, r.lastTS, rn.ckptTime())
	assert.Equal(t, dbPair{src: db, dst: db}, rn.ckptPair())

	// restart: there are no events yet, lastTS is empty: the position is taken from the checkpoint,
	// and an empty getMore with an unparsed token does not reset it to zero
	require.NoError(t, r.Release(ctx))
	r2 := newIT(dstClient, Config{BatchSize: 1000, DB: db})
	t.Cleanup(func() { release(t, r2) })

	// Run takes the position from the checkpoint before opening the stream; the stream itself will
	// not open with a stub token
	require.ErrorContains(t, r2.Run(ctx), "open change stream")

	require.Equal(t, r.lastTS, r2.appliedTS)

	token2, err := bson.Marshal(bson.M{"_data": "yy"})
	require.NoError(t, err)
	require.NoError(t, r2.saveToken(ctx, token2))

	assert.Equal(t, r.lastTS, r2.appliedTS)
	assert.Equal(t, r.lastTS, (&runner{t: t, r: r2}).ckptTime())
}

// No checkpoint on the target: no position, no error.
func TestIntegrationAppliedPositionNoDoc(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	ts, ok, err := AppliedPosition(ctx, dstClient, db, db)

	require.NoError(t, err)
	assert.False(t, ok)
	assert.Equal(t, bson.Timestamp{}, ts)
}

// The document was created by acquiring the lease and does not carry a position yet.
func TestIntegrationAppliedPositionLeaseOnly(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	r := newIT(dstClient, Config{BatchSize: 1000, DB: db})
	_, err := r.acquireLease(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { release(t, r) })

	ts, ok, err := AppliedPosition(ctx, dstClient, db, db)

	require.NoError(t, err)
	assert.False(t, ok)
	assert.Equal(t, bson.Timestamp{}, ts)
}

// The position is the time from the token, and for a token that cannot be parsed, clusterTime of
// the document.
func TestIntegrationAppliedPosition(t *testing.T) {
	for _, tc := range []struct {
		name, data string
		want       bson.Timestamp
	}{
		{"token", eventToken, bson.Timestamp{T: 1791910133, I: 2}},
		{"clusterTime", "zz", bson.Timestamp{T: 1000, I: 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := prepare(t)
			ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
			defer cancel()
			putCkpt(t, db, bson.M{"token": bson.M{"_data": tc.data}, "clusterTime": bson.Timestamp{T: 1000, I: 3},
				"db": db, "dst_db": db})

			ts, ok, err := AppliedPosition(ctx, dstClient, db, db)

			require.NoError(t, err)
			assert.True(t, ok)
			assert.Equal(t, tc.want, ts)
		})
	}
}

// The checkpoint was saved for another source database: the position is not ours.
func TestIntegrationAppliedPositionOtherPair(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	putCkpt(t, db, bson.M{"token": bson.M{"_data": eventToken}, "db": db + "_other", "dst_db": db})

	_, ok, err := AppliedPosition(ctx, dstClient, db, db)

	require.ErrorIs(t, err, ErrDBMismatch)
	assert.False(t, ok)
}

// putCkpt replaces the checkpoint document of the target database dstDB with the fields of doc.
func putCkpt(t *testing.T, dstDB string, doc bson.M) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	doc["_id"] = ckptID
	_, err := ckptOf(dstDB).ReplaceOne(ctx, bson.M{"_id": ckptID}, doc, options.Replace().SetUpsert(true))
	require.NoError(t, err)
}
