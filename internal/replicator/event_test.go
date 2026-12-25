package replicator

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := bson.Marshal(v)
	require.NoError(t, err, "bson.Marshal")
	return b
}

// changeEvent builds a DML stream event for the collection shop.orders.
func changeEvent(op string, docKey bson.D, fields ...bson.E) bson.D {
	return append(bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "8263"}}},
		{Key: "operationType", Value: op},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "orders"}}},
		{Key: "documentKey", Value: docKey},
	}, fields...)
}

// decodeEvent decodes an event the same way as the stream does: from BSON into event.
func decodeEvent(t *testing.T, d bson.D) event {
	t.Helper()
	var ev event
	require.NoError(t, bson.Unmarshal(mustMarshal(t, d), &ev), "decoding the event")
	require.NotEmpty(t, ev.ID, "resume token is not decoded")
	return ev
}

// insert, replace and update with a document are a replace with upsert by _id.
func TestToModelUpsert(t *testing.T) {
	for _, op := range []string{"insert", "replace", "update"} {
		t.Run(op, func(t *testing.T) {
			ev := decodeEvent(t, changeEvent(op, bson.D{{Key: "_id", Value: int32(7)}},
				bson.E{Key: "clusterTime", Value: bson.Timestamp{T: 100, I: 2}},
				bson.E{Key: "fullDocument", Value: bson.D{{Key: "_id", Value: int32(7)}, {Key: "z", Value: 1.5}, {Key: "a", Value: "x"}}},
			))

			m, ok := toModel(&ev)

			require.True(t, ok, "%s gives a model", op)
			require.IsType(t, &mongo.ReplaceOneModel{}, m, "%s — replace", op)
			rm := m.(*mongo.ReplaceOneModel)
			assert.Equal(t, bson.Raw(mustMarshal(t, bson.D{{Key: "_id", Value: int32(7)}})), bson.Raw(mustMarshal(t, rm.Filter)), "filter by _id")
			assert.Equal(t, bson.Raw(mustMarshal(t, bson.D{{Key: "_id", Value: int32(7)}, {Key: "z", Value: 1.5}, {Key: "a", Value: "x"}})), rm.Replacement,
				"document arrives byte for byte (field order and types)")
			require.NotNil(t, rm.Upsert, "upsert is not set")
			assert.True(t, *rm.Upsert, "upsert is not set")
		})
	}
}

func TestToModelDelete(t *testing.T) {
	cases := []struct {
		name   string
		docKey bson.D
	}{
		{"documentKey of _id", bson.D{{Key: "_id", Value: int32(7)}}},
		{"compound documentKey of a sharded source", bson.D{{Key: "region", Value: "kg"}, {Key: "_id", Value: int32(7)}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ev := decodeEvent(t, changeEvent("delete", c.docKey))

			m, ok := toModel(&ev)

			require.True(t, ok, "delete gives a model")
			require.IsType(t, &mongo.DeleteOneModel{}, m, "delete event gives a delete model")
			assert.Equal(t, bson.Raw(mustMarshal(t, bson.D{{Key: "_id", Value: int32(7)}})), bson.Raw(mustMarshal(t, m.(*mongo.DeleteOneModel).Filter)),
				"filter strictly by _id")
		})
	}
}

// update + updateLookup without a document: by the time the document is read it is no longer on the source.
func TestToModelUpdateWithoutDocument(t *testing.T) {
	cases := []struct {
		name   string
		fields []bson.E
	}{
		{"fullDocument: null", []bson.E{{Key: "fullDocument", Value: nil}}},
		{"no fullDocument field", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ev := decodeEvent(t, changeEvent("update", bson.D{{Key: "_id", Value: int32(7)}}, c.fields...))

			m, ok := toModel(&ev)

			assert.False(t, ok, "update without a document is skipped")
			assert.Nil(t, m, "update without a document is skipped")
		})
	}
}

// An event that is not DML (DDL) gives no model.
func TestToModelNotDML(t *testing.T) {
	ev := decodeEvent(t, changeEvent("drop", bson.D{{Key: "_id", Value: int32(7)}}))

	m, ok := toModel(&ev)

	assert.False(t, ok, "drop is not DML")
	assert.Nil(t, m, "drop is not DML")
}

// Decoded bson.Raw values must not reference the event buffer: the driver reuses it on the next
// getMore, while we keep the documents until flush.
func TestRawIsCopied(t *testing.T) {
	buf := mustMarshal(t, bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "8263"}}},
		{Key: "operationType", Value: "insert"},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: int32(7)}}},
		{Key: "fullDocument", Value: bson.D{{Key: "_id", Value: int32(7)}, {Key: "a", Value: "x"}}},
	})
	var ev event
	require.NoError(t, bson.Unmarshal(buf, &ev))

	copy(buf, bytes.Repeat([]byte{0xFF}, len(buf)))

	assert.Equal(t, bson.Raw(mustMarshal(t, bson.D{{Key: "_data", Value: "8263"}})), ev.ID, "resume token refers to the event buffer")
	assert.Equal(t, bson.Raw(mustMarshal(t, bson.D{{Key: "_id", Value: int32(7)}})), ev.DocumentKey, "documentKey refers to the event buffer")
	assert.Equal(t, bson.Raw(mustMarshal(t, bson.D{{Key: "_id", Value: int32(7)}, {Key: "a", Value: "x"}})), ev.FullDocument,
		"fullDocument refers to the event buffer")
}
