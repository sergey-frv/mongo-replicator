//go:build integration

package replicator

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Tests of known limitations: the body reproduces a data loss, so they are skipped. Without t.Skip
// both must fail until the limitation is removed.
const limitationSkip = "known limitation, see README#limitations"

// (a) updateLookup after a rename: by the time the update from a is read, the collection a no
// longer exists, fullDocument is empty, the event is skipped, and b on the target keeps the old
// version of the document.
func TestLimitationUpdateLookupAfterRename(t *testing.T) {
	t.Skip(limitationSkip)
	db := prepare(t)
	startTS := srcNow(t)

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	a := srcClient.Database(db).Collection("a")

	// everything before the replicator starts: the stream is read already after the rename
	_, err := a.InsertOne(ctx, bson.D{{Key: "_id", Value: "x"}, {Key: "v", Value: int32(1)}})
	require.NoError(t, err)
	_, err = a.UpdateOne(ctx, bson.M{"_id": "x"}, bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int32(2)}}}})
	require.NoError(t, err)
	renameColl(ctx, t, db, "a", "b")

	rn := start(t, Config{StartTS: startTS, BatchSize: 1000, DB: db})
	rn.waitQuiet()
	ok, diff := same(db)

	assert.True(t, ok, "b on the target has the old version of x: %s", diff)
}

// (b) a rename in the window start-ts → end of the dump: the dump already contains the whole b, while the
// repeat of the stream creates a on the target only from the events of the window and renames it to b with
// dropTarget: the documents of b that were not touched in the window are destroyed.
func TestLimitationRenameInCatchUpWindow(t *testing.T) {
	t.Skip(limitationSkip)
	db := prepare(t)

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	src := srcClient.Database(db)
	a := src.Collection("a")

	// data before the window: it is not in the stream, it gets to the target only with the dump
	for i := range 3 {
		_, err := a.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(i)}, {Key: "gen", Value: "pre"}})
		require.NoError(t, err)
	}
	lastSrcSec = srcOpTime(t).T
	startTS := srcNow(t)

	// window: DML in a and rename a → b
	_, err := a.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(10)}, {Key: "gen", Value: "window"}})
	require.NoError(t, err)
	renameColl(ctx, t, db, "a", "b")

	// "dump" after the window: a copy of the source collections to the target
	colls, err := src.ListCollectionNames(ctx, bson.D{})
	require.NoError(t, err)
	for _, coll := range colls {
		cur, err := src.Collection(coll).Find(ctx, bson.D{})
		require.NoError(t, err)
		var docs []bson.Raw
		require.NoError(t, cur.All(ctx, &docs))
		_, err = dstClient.Database(db).Collection(coll).InsertMany(ctx, docs)
		require.NoError(t, err)
	}
	ok, diff := same(db)
	require.True(t, ok, "dump: %s", diff)

	rn := start(t, Config{StartTS: startTS, BatchSize: 1000, DB: db})
	rn.waitQuiet()
	ok, diff = same(db)

	assert.True(t, ok, "documents 0..2 in b destroyed by the replayed rename: %s", diff)
}
