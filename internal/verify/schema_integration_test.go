//go:build integration

package verify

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

// createColl creates in the database db a collection or view name with the create command and the
// options opts.
func createColl(ctx context.Context, t *testing.T, c *mongo.Client, db, name string, opts ...bson.E) {
	t.Helper()
	require.NoError(t, c.Database(db).RunCommand(ctx, append(bson.D{{Key: "create", Value: name}}, opts...)).Err(),
		"create %s.%s", db, name)
}

// createBoth is createColl on the source and on the target.
func createBoth(ctx context.Context, t *testing.T, db, name string, opts ...bson.E) {
	t.Helper()
	createColl(ctx, t, srcClient, db, name, opts...)
	createColl(ctx, t, dstClient, db, name, opts...)
}

// createIndex creates an index of the collection db.coll.
func createIndex(ctx context.Context, t *testing.T, c *mongo.Client, db, coll string, ix mongo.IndexModel) {
	t.Helper()
	_, err := c.Database(db).Collection(coll).Indexes().CreateOne(ctx, ix)
	require.NoError(t, err, "index %s.%s", db, coll)
}

// indexBoth is createIndex on the source and on the target.
func indexBoth(ctx context.Context, t *testing.T, db, coll string, ix mongo.IndexModel) {
	t.Helper()
	createIndex(ctx, t, srcClient, db, coll, ix)
	createIndex(ctx, t, dstClient, db, coll, ix)
}

// The same schema of different kinds (options, collation, indexes, view) gives no mismatches; the
// reserved checkpoint collection on the target and system.views are not counted.
func TestIntegrationSchemaEqual(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	createBoth(ctx, t, db, "items")
	indexBoth(ctx, t, db, "items", mongo.IndexModel{
		Keys:    bson.D{{Key: "a", Value: 1}, {Key: "b", Value: -1}},
		Options: options.Index().SetUnique(true).SetPartialFilterExpression(bson.D{{Key: "a", Value: bson.D{{Key: "$exists", Value: true}}}}),
	})
	indexBoth(ctx, t, db, "items", mongo.IndexModel{
		Keys: bson.D{{Key: "at", Value: 1}}, Options: options.Index().SetExpireAfterSeconds(3600),
	})
	createBoth(ctx, t, db, "log", bson.E{Key: "capped", Value: true}, bson.E{Key: "size", Value: 4096})
	createBoth(ctx, t, db, "ru", bson.E{Key: "collation", Value: bson.D{{Key: "locale", Value: "ru"}, {Key: "strength", Value: 2}}})
	createBoth(ctx, t, db, "active", bson.E{Key: "viewOn", Value: "items"},
		bson.E{Key: "pipeline", Value: bson.A{bson.D{{Key: "$match", Value: bson.D{{Key: "a", Value: 1}}}}}})
	writeCkpt(t, db, srcNow(t))

	diffs, err := checkSchema(ctx, srcClient, dstClient, db, db, nil)

	require.NoError(t, err)
	assert.Empty(t, diffs)
}

func TestIntegrationSchemaMissingIndex(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	createBoth(ctx, t, db, "items")
	createIndex(ctx, t, srcClient, db, "items", mongo.IndexModel{Keys: bson.D{{Key: "a", Value: 1}}})

	diffs, err := checkSchema(ctx, srcClient, dstClient, db, db, nil)

	require.NoError(t, err)
	assert.Equal(t, []SchemaDiff{{NS: db + ".items", Reason: "index a_1: missing on the target"}}, diffs)
}

func TestIntegrationSchemaValidator(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	createColl(ctx, t, srcClient, db, "items", bson.E{Key: "validator", Value: bson.D{{Key: "a", Value: bson.D{{Key: "$type", Value: "int"}}}}})
	createColl(ctx, t, dstClient, db, "items", bson.E{Key: "validator", Value: bson.D{{Key: "a", Value: bson.D{{Key: "$type", Value: "string"}}}}})

	diffs, err := checkSchema(ctx, srcClient, dstClient, db, db, nil)

	require.NoError(t, err)
	assert.Equal(t, []SchemaDiff{{NS: db + ".items", Reason: "options differ: validator"}}, diffs)
}

func TestIntegrationSchemaExtraOnTarget(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	createBoth(ctx, t, db, "items")
	createColl(ctx, t, dstClient, db, "extra")

	diffs, err := checkSchema(ctx, srcClient, dstClient, db, db, nil)

	require.NoError(t, err)
	assert.Equal(t, []SchemaDiff{{NS: db + ".extra", Reason: "extra on the target"}}, diffs)
}

// view: a different pipeline on the target, and a view that the target does not have.
func TestIntegrationSchemaView(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	createBoth(ctx, t, db, "items")
	createColl(ctx, t, srcClient, db, "active", bson.E{Key: "viewOn", Value: "items"},
		bson.E{Key: "pipeline", Value: bson.A{bson.D{{Key: "$match", Value: bson.D{{Key: "a", Value: 1}}}}}})
	createColl(ctx, t, dstClient, db, "active", bson.E{Key: "viewOn", Value: "items"},
		bson.E{Key: "pipeline", Value: bson.A{bson.D{{Key: "$match", Value: bson.D{{Key: "a", Value: 2}}}}}})
	createColl(ctx, t, srcClient, db, "all", bson.E{Key: "viewOn", Value: "items"}, bson.E{Key: "pipeline", Value: bson.A{}})

	diffs, err := checkSchema(ctx, srcClient, dstClient, db, db, nil)

	require.NoError(t, err)
	assert.Equal(t, []SchemaDiff{
		{NS: db + ".active", Reason: "options differ: pipeline"},
		{NS: db + ".all", Reason: "missing on the target"},
	}, diffs)
}

// A collection created in the stream: the replicator created it without the options of the source,
// which is a known limitation, not a defect.
func TestIntegrationSchemaCreatedKnown(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	createColl(ctx, t, srcClient, db, "log", bson.E{Key: "capped", Value: true}, bson.E{Key: "size", Value: 4096})
	createColl(ctx, t, dstClient, db, "log")

	diffs, err := checkSchema(ctx, srcClient, dstClient, db, db, map[string]bool{"log": true})

	require.NoError(t, err)
	assert.Equal(t, []SchemaDiff{{NS: db + ".log", Reason: "options differ: capped, size", Known: true}}, diffs)
}

// finalRun is finalSchema in a goroutine.
type finalRun struct {
	done  chan struct{}
	diffs []SchemaDiff
	err   error
}

func startFinalSchema(ctx context.Context, t *testing.T, db string) *finalRun {
	t.Helper()
	v := New(srcClient, dstClient, itConfig(db, bson.Timestamp{}))
	fr := &finalRun{done: make(chan struct{})}
	go func() {
		defer close(fr.done)
		fr.diffs, fr.err = v.finalSchema(ctx)
	}()
	t.Cleanup(func() { <-fr.done })
	return fr
}

// returned reports whether finalSchema has returned; without t, for Eventually and Never
// conditions.
func (fr *finalRun) returned() bool {
	select {
	case <-fr.done:
		return true
	default:
		return false
	}
}

// wait waits until finalSchema returns.
func (fr *finalRun) wait(t *testing.T) ([]SchemaDiff, error) {
	t.Helper()
	select {
	case <-fr.done:
	case <-time.After(waitTimeout):
		require.FailNow(t, "finalSchema did not return")
	}
	return fr.diffs, fr.err
}

// Final schema: a mismatch because of the replicator lag (an index of the source is not applied
// yet): the check waits until the checkpoint passes the source schema, and there is no mismatch.
func TestIntegrationSchemaFinalWaitsCheckpoint(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	ix := mongo.IndexModel{Keys: bson.D{{Key: "a", Value: 1}}}
	createBoth(ctx, t, db, "items")
	createIndex(ctx, t, srcClient, db, "items", ix)
	writeCkpt(t, db, srcNow(t))
	fr := startFinalSchema(ctx, t, db)

	assert.Never(t, fr.returned, 2*time.Second, 50*time.Millisecond, "the final schema check does not wait for the checkpoint")
	createIndex(ctx, t, dstClient, db, "items", ix) // the replicator has applied the index
	followCkpt(t, db)
	diffs, err := fr.wait(t)

	require.NoError(t, err)
	assert.Empty(t, diffs)
}

// Final schema: the checkpoint has passed the source schema, but the mismatch remains: a defect.
func TestIntegrationSchemaFinalDefect(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	createBoth(ctx, t, db, "items")
	createIndex(ctx, t, srcClient, db, "items", mongo.IndexModel{Keys: bson.D{{Key: "a", Value: 1}}})
	followCkpt(t, db)

	diffs, err := startFinalSchema(ctx, t, db).wait(t)

	require.NoError(t, err)
	assert.Equal(t, []SchemaDiff{{NS: db + ".items", Reason: "index a_1: missing on the target"}}, diffs)
}

// Final schema: the checkpoint has not reached the source schema (the replicator is stopped): the
// mismatches of the first read, without an error.
func TestIntegrationSchemaFinalCheckpointBehind(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	createBoth(ctx, t, db, "items")
	createIndex(ctx, t, srcClient, db, "items", mongo.IndexModel{Keys: bson.D{{Key: "a", Value: 1}}})
	writeCkpt(t, db, srcNow(t))
	fctx, fcancel := context.WithTimeout(ctx, 3*time.Second)
	defer fcancel()

	diffs, err := startFinalSchema(fctx, t, db).wait(t)

	require.NoError(t, err)
	assert.Equal(t, []SchemaDiff{{NS: db + ".items", Reason: "index a_1: missing on the target"}}, diffs)
}
