//go:build integration

package replicator

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// The target rejected a DDL: Run returns an error, the checkpoint stays before the event.
func TestIntegrationDDLError(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	// an index with the same name but another key, only on the target: it will not accept
	// createIndexes from the source (IndexKeySpecsConflict), and this is not "already exists"
	_, err := dstClient.Database(db).Collection("c").Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "k", Value: 1}},
		Options: options.Index().SetName("c_k"),
	})
	require.NoError(t, err)

	startTS := srcNow(t)
	c := srcClient.Database(db).Collection("c")
	_, err = c.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}, {Key: "k", Value: int32(1)}})
	require.NoError(t, err)
	_, err = c.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "k", Value: -1}},
		Options: options.Index().SetName("c_k"),
	})
	require.NoError(t, err)

	// the DML before the DDL is written and committed, the DDL itself is not
	r, err := runErr(t, Config{StartTS: startTS, BatchSize: 1000, DB: db})

	require.ErrorContains(t, err, "createIndexes "+db+".c")
	assert.EqualValues(t, 1, r.Applied())

	r, err = runErr(t, Config{BatchSize: 1000, DB: db})

	require.ErrorContains(t, err, "createIndexes "+db+".c")
	assert.EqualValues(t, 0, r.Applied())
}

func TestIntegrationDDL(t *testing.T) {
	db := prepare(t)
	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})

	ctx, cancel := context.WithTimeout(context.Background(), 2*waitTimeout)
	defer cancel()
	src := srcClient.Database(db)
	a, b := src.Collection("a"), src.Collection("b")

	// create + all kinds of indexes. TTL is on a field that the documents do not have: otherwise
	// the TTL monitor would delete the documents on the clusters at different times.
	require.NoError(t, src.CreateCollection(ctx, "a"))
	_, err := a.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "k", Value: 1}}, Options: options.Index().SetName("a_k")},
		{Keys: bson.D{{Key: "code", Value: 1}}, Options: options.Index().SetName("a_code_u").SetUnique(true)},
	})
	require.NoError(t, err)
	_, err = a.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "status", Value: 1}},
		Options: options.Index().SetName("a_status_p").
			SetPartialFilterExpression(bson.D{{Key: "status", Value: bson.D{{Key: "$eq", Value: "active"}}}}),
	})
	require.NoError(t, err)
	_, err = a.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "expireAt", Value: 1}},
		Options: options.Index().SetName("a_ttl").SetExpireAfterSeconds(3600),
	})
	require.NoError(t, err)
	_, err = a.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "k", Value: 1}, {Key: "n", Value: -1}},
		Options: options.Index().SetName("a_k_n"),
	})
	require.NoError(t, err)

	// DML between DDL
	for i := range 5 {
		_, err = a.InsertOne(ctx, bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "code", Value: fmt.Sprintf("c%d", i)},
			{Key: "k", Value: int32(i % 2)},
			{Key: "n", Value: int32(i)},
			{Key: "status", Value: []string{"active", "idle"}[i%2]},
		})
		require.NoError(t, err)
	}
	_, err = a.UpdateOne(ctx, bson.M{"_id": 1}, bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "active"}}}})
	require.NoError(t, err)
	_, err = a.DeleteOne(ctx, bson.M{"_id": 4})
	require.NoError(t, err)

	// b is the rename target: a collection with its own documents and an index, all of this will be
	// removed by dropTarget
	_, err = b.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: int32(100)}, {Key: "old", Value: true}},
		bson.D{{Key: "_id", Value: int32(101)}, {Key: "old", Value: true}},
	})
	require.NoError(t, err)
	_, err = b.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "old", Value: 1}}, Options: options.Index().SetName("b_old")})
	require.NoError(t, err)

	require.NoError(t, a.Indexes().DropOne(ctx, "a_k"))

	// wait for a match before the rename: an update in a that is read after the rename comes with
	// an empty fullDocument (known limitation of updateLookup)
	rn.waitSame(db)

	assert.Equal(t, []string{"_id_", "a_code_u", "a_k_n", "a_status_p", "a_ttl"}, indexNames(ctx, t, dstClient, db, "a"),
		"source indexes accepted by the 8.0 target")

	renameColl(ctx, t, db, "a", "b")

	_, err = b.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(10)}, {Key: "code", Value: "c10"}, {Key: "status", Value: "idle"}})
	require.NoError(t, err)
	_, err = b.UpdateOne(ctx, bson.M{"_id": 0}, bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: int32(10)}}}})
	require.NoError(t, err)
	_, err = b.DeleteOne(ctx, bson.M{"_id": 2})
	require.NoError(t, err)
	rn.waitSame(db)

	colls, err := collNames(ctx, dstClient, db)
	require.NoError(t, err)
	assert.Equal(t, []string{"b"}, colls)
	assert.Equal(t, []string{"_id_", "a_code_u", "a_k_n", "a_status_p", "a_ttl"}, indexNames(ctx, t, dstClient, db, "b"),
		"indexes of b replaced by indexes of a")
	n, err := dstClient.Database(db).Collection("b").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 4, n, "0, 1, 3 from a and 10; documents of the old b removed by dropTarget")
	// a rename over the existing b is one rename event with dropTarget, not a drop: there is no stop
	done, err := rn.exited()
	assert.False(t, done, "Run returned: %v", err)
}

// A rename between databases is not provided for in single-database mode; the tests record what it
// actually turns into on 8.0. Inwards it is a copy through a temporary collection (create,
// createIndexes, insert, rename with dropTarget): replication goes on.
func TestIntegrationCrossDBRenameIn(t *testing.T) {
	db := prepare(t)
	other := db + "_other"
	cleanDB(t, other)
	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})

	ctx, cancel := context.WithTimeout(context.Background(), 2*waitTimeout)
	defer cancel()

	// to a free name: other.y with documents and an index → db.in
	y := srcClient.Database(other).Collection("y")
	_, err := y.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: int32(1)}, {Key: "k", Value: "a"}},
		bson.D{{Key: "_id", Value: int32(2)}, {Key: "k", Value: "b"}},
		bson.D{{Key: "_id", Value: int32(3)}, {Key: "k", Value: "c"}},
	})
	require.NoError(t, err)
	_, err = y.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "k", Value: 1}}, Options: options.Index().SetName("y_k")})
	require.NoError(t, err)
	renameNS(ctx, t, other+".y", db+".in")

	// over an existing one: other.w → db.exist
	_, err = srcClient.Database(db).Collection("exist").InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: int32(100)}, {Key: "old", Value: true}},
		bson.D{{Key: "_id", Value: int32(101)}, {Key: "old", Value: true}},
	})
	require.NoError(t, err)
	_, err = srcClient.Database(other).Collection("w").InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
	require.NoError(t, err)
	renameNS(ctx, t, other+".w", db+".exist")

	// final write: when it is on the target, all the events above have been passed
	_, err = srcClient.Database(db).Collection("final").InsertOne(ctx, bson.D{{Key: "_id", Value: "final"}})
	require.NoError(t, err)

	rn.waitSame(db) // in and exist match the source by documents and indexes
	rn.waitQuiet()

	colls, err := collNames(ctx, dstClient, db)
	require.NoError(t, err)
	assert.Equal(t, []string{"exist", "final", "in"}, colls, "no temporary collections")
	assert.Equal(t, []string{"_id_", "y_k"}, indexNames(ctx, t, dstClient, db, "in"))
	n, err := dstClient.Database(db).Collection("in").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 3, n, "in documents on the target")
	n, err = dstClient.Database(db).Collection("exist").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, n, "old documents of exist removed by dropTarget")
	assert.False(t, dbExists(ctx, t, dstClient, other), "database %s got to the target", other)
}

// Moving a collection out of the database is seen in the database-level stream only as a drop: a stop.
func TestIntegrationCrossDBRenameOut(t *testing.T) {
	db := prepare(t)
	other := db + "_other"
	cleanDB(t, other)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	startTS := srcNow(t)
	_, err := srcClient.Database(db).Collection("out").InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: int32(1)}},
		bson.D{{Key: "_id", Value: int32(2)}},
	})
	require.NoError(t, err)
	renameNS(ctx, t, db+".out", other+".z")

	r, err := runErr(t, Config{StartTS: startTS, BatchSize: 1000, DB: db})

	var de *DropError
	require.ErrorAs(t, err, &de)
	assert.Equal(t, db+".out", de.NS)
	assert.EqualValues(t, 2, r.Applied())
	n, err := dstClient.Database(db).Collection("out").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.EqualValues(t, 2, n, "collection on the target is intact")
	assert.False(t, dbExists(ctx, t, dstClient, other), "database %s got to the target", other)
}

func TestIntegrationUnsupportedDDL(t *testing.T) {
	db := prepare(t)
	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	src := srcClient.Database(db)
	c := src.Collection("c")

	_, err := c.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}, {Key: "v", Value: int32(1)}})
	require.NoError(t, err)
	rn.waitSame(db)

	// collMod: the validator does not affect the comparison of documents and indexes
	require.NoError(t, src.RunCommand(ctx, bson.D{
		{Key: "collMod", Value: "c"},
		{Key: "validator", Value: bson.D{{Key: "v", Value: bson.D{{Key: "$type", Value: "int"}}}}},
		{Key: "validationLevel", Value: "moderate"},
	}).Err())

	_, err = c.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(2)}, {Key: "v", Value: int32(2)}})
	require.NoError(t, err)
	_, err = c.UpdateOne(ctx, bson.M{"_id": 1}, bson.D{{Key: "$inc", Value: bson.D{{Key: "v", Value: int32(10)}}}})
	require.NoError(t, err)

	// the view is not created, capped is created as an ordinary collection
	require.NoError(t, src.CreateView(ctx, "v", "c", mongo.Pipeline{}))
	require.NoError(t, src.CreateCollection(ctx, "capped", options.CreateCollection().SetCapped(true).SetSizeInBytes(1<<20)))

	rn.waitSame(db)
	rn.waitQuiet()

	assert.EqualValues(t, 3, rn.r.Applied())
	// the modify event is skipped: there is no validator on the target
	specs, err := dstClient.Database(db).ListCollectionSpecifications(ctx, bson.M{"name": "c"})
	require.NoError(t, err)
	require.Len(t, specs, 1)
	_, err = specs[0].Options.LookupErr("validator")
	assert.Error(t, err, "collMod must not be replicated: %s", specs[0].Options)
	names, err := dstClient.Database(db).ListCollectionNames(ctx, bson.M{"name": "v"})
	require.NoError(t, err)
	assert.Empty(t, names, "view must not be created")
	specs, err = dstClient.Database(db).ListCollectionSpecifications(ctx, bson.M{"name": "capped"})
	require.NoError(t, err)
	require.Len(t, specs, 1)
	_, err = specs[0].Options.LookupErr("capped")
	assert.Error(t, err, "create options must not be replicated: %s", specs[0].Options)
}

// Smoke: a restart from a checkpoint saved after a rename does not break the state.
// The window between applyDDL and saveToken cannot be caught from here.
func TestIntegrationRestartAfterDDL(t *testing.T) {
	db := prepare(t)
	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	a := srcClient.Database(db).Collection("a")

	for i := range 3 {
		_, err := a.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(i)}, {Key: "gen", Value: "old"}})
		require.NoError(t, err)
	}
	renameColl(ctx, t, db, "a", "b")
	rn.waitSame(db)
	rn.waitQuiet()
	rn.stop()
	// a new a with the same _id values: repeating the rename over it would destroy b
	const n = 3
	for i := range n {
		_, err := a.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(i)}, {Key: "gen", Value: "new"}})
		require.NoError(t, err)
	}

	rn2 := start(t, Config{BatchSize: 1000, DB: db})
	rn2.waitSame(db)
	rn2.waitQuiet()

	assert.EqualValues(t, n, rn2.r.Applied(), "applied after the restart: only inserts into the new a")
	colls, err := collNames(ctx, dstClient, db)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, colls)
}
