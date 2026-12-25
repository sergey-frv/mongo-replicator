package verify

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// schemaOf is a normalized schema from literals of the listCollections and listIndexes responses.
func schemaOf(t *testing.T, colls ...collInfo) map[string]collSchema {
	t.Helper()
	s, err := normalize(colls)
	require.NoError(t, err, "normalize")
	return s
}

// coll is a collection from the listCollections response with indexes from listIndexes.
func coll(t *testing.T, spec bson.D, indexes ...bson.D) collInfo {
	t.Helper()
	ci := collInfo{spec: rawDoc(t, spec)}
	for _, ix := range indexes {
		ci.indexes = append(ci.indexes, rawDoc(t, ix))
	}
	return ci
}

// plainColl is the listCollections response for an ordinary collection without options; u
// distinguishes the uuid of the collections of different clusters.
func plainColl(name string, u byte) bson.D {
	return bson.D{
		{Key: "name", Value: name}, {Key: "type", Value: "collection"}, {Key: "options", Value: bson.D{}},
		{Key: "info", Value: bson.D{
			{Key: "readOnly", Value: false},
			{Key: "uuid", Value: bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte{u, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, u}}},
		}},
		{Key: "idIndex", Value: bson.D{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}, {Key: "name", Value: "_id_"}}},
	}
}

func TestNormalizeDoc(t *testing.T) {
	tests := []struct {
		name string
		doc  bson.D
		drop []string
		want bson.D
	}{
		{
			name: "top level is sorted, nested order is kept",
			doc: bson.D{
				{Key: "name", Value: "b_1_a_-1"},
				{Key: "key", Value: bson.D{{Key: "b", Value: 1}, {Key: "a", Value: -1}}},
			},
			want: bson.D{
				{Key: "key", Value: bson.D{{Key: "b", Value: 1}, {Key: "a", Value: -1}}},
				{Key: "name", Value: "b_1_a_-1"},
			},
		},
		{
			name: "internal index fields",
			doc: bson.D{
				{Key: "v", Value: 2},
				{Key: "key", Value: bson.D{{Key: "a", Value: 1}}},
				{Key: "name", Value: "a_1"},
				{Key: "ns", Value: "db.c"},
			},
			drop: indexDropFields,
			want: bson.D{{Key: "key", Value: bson.D{{Key: "a", Value: 1}}}, {Key: "name", Value: "a_1"}},
		},
		{
			name: "collation version",
			doc: bson.D{{Key: "collation", Value: bson.D{
				{Key: "locale", Value: "ru"}, {Key: "strength", Value: 2}, {Key: "version", Value: "57.1"},
			}}},
			want: bson.D{{Key: "collation", Value: bson.D{{Key: "locale", Value: "ru"}, {Key: "strength", Value: 2}}}},
		},
		{
			name: "internal info fields",
			doc: bson.D{
				{Key: "readOnly", Value: false},
				{Key: "uuid", Value: bson.Binary{Subtype: bson.TypeBinaryUUID, Data: make([]byte, 16)}},
			},
			drop: infoDropFields,
			want: bson.D{},
		},
		{name: "field is not in the response", want: bson.D{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := normalizeDoc(rawDoc(t, tt.doc), tt.drop...)

			require.NoError(t, err)
			assert.Equal(t, rawDoc(t, tt.want), got)
		})
	}
}

func TestCompareSchema(t *testing.T) {
	idIndex := bson.D{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}, {Key: "name", Value: "_id_"}}
	idIndexV1 := bson.D{{Key: "v", Value: 1}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}, {Key: "name", Value: "_id_"}}
	aIndex := bson.D{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "a", Value: 1}}}, {Key: "name", Value: "a_1"}}
	aUnique := bson.D{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "a", Value: 1}}}, {Key: "name", Value: "a_1"},
		{Key: "unique", Value: true}}
	capped := bson.D{{Key: "name", Value: "log"}, {Key: "type", Value: "collection"},
		{Key: "options", Value: bson.D{{Key: "capped", Value: true}, {Key: "size", Value: 4096}}}}
	cappedReordered := bson.D{{Key: "name", Value: "log"}, {Key: "type", Value: "collection"},
		{Key: "options", Value: bson.D{{Key: "size", Value: 4096}, {Key: "capped", Value: true}}}}
	validated := bson.D{{Key: "name", Value: "log"}, {Key: "type", Value: "collection"},
		{Key: "options", Value: bson.D{{Key: "validator", Value: bson.D{{Key: "a", Value: bson.D{{Key: "$exists", Value: true}}}}}}}}
	view := bson.D{{Key: "name", Value: "v"}, {Key: "type", Value: "view"},
		{Key: "options", Value: bson.D{{Key: "viewOn", Value: "items"}, {Key: "pipeline", Value: bson.A{}}}},
		{Key: "info", Value: bson.D{{Key: "readOnly", Value: true}}}}
	viewAsColl := bson.D{{Key: "name", Value: "v"}, {Key: "type", Value: "collection"}, {Key: "options", Value: bson.D{}}}

	tests := []struct {
		name     string
		src, dst []collInfo
		created  map[string]bool
		want     []SchemaDiff
	}{
		{
			name: "internal fields and option order are not a difference",
			src:  []collInfo{coll(t, plainColl("items", 1), idIndex, aIndex), coll(t, capped), coll(t, view)},
			dst:  []collInfo{coll(t, plainColl("items", 2), idIndexV1, aIndex), coll(t, cappedReordered), coll(t, view)},
		},
		{
			name: "missing on the target and extra on the target",
			src:  []collInfo{coll(t, plainColl("a", 1), idIndex)},
			dst:  []collInfo{coll(t, plainColl("b", 2), idIndex)},
			want: []SchemaDiff{{NS: "db.a", Reason: "missing on the target"}, {NS: "db.b", Reason: "extra on the target"}},
		},
		{
			name: "options differ",
			src:  []collInfo{coll(t, capped)},
			dst:  []collInfo{coll(t, validated)},
			want: []SchemaDiff{{NS: "db.log", Reason: "options differ: capped, size, validator"}},
		},
		{
			name: "type differs",
			src:  []collInfo{coll(t, view)},
			dst:  []collInfo{coll(t, viewAsColl, idIndex)},
			want: []SchemaDiff{{NS: "db.v", Reason: "type differs: source view, target collection"}},
		},
		{
			name: "indexes: missing, extra, differs",
			src:  []collInfo{coll(t, plainColl("a", 1), idIndex, aIndex), coll(t, plainColl("b", 1), idIndex, aIndex)},
			dst:  []collInfo{coll(t, plainColl("a", 2), idIndex), coll(t, plainColl("b", 2), idIndex, aUnique)},
			want: []SchemaDiff{
				{NS: "db.a", Reason: "index a_1: missing on the target"},
				{NS: "db.b", Reason: "index a_1: differs: unique"},
			},
		},
		{
			name: "extra index on the target",
			src:  []collInfo{coll(t, plainColl("a", 1), idIndex)},
			dst:  []collInfo{coll(t, plainColl("a", 2), idIndex, aIndex)},
			want: []SchemaDiff{{NS: "db.a", Reason: "index a_1: extra on the target"}},
		},
		{
			name:    "created in the stream: options are a known limitation, an index is a defect",
			src:     []collInfo{coll(t, capped, aIndex)},
			dst:     []collInfo{coll(t, validated)},
			created: map[string]bool{"log": true},
			want: []SchemaDiff{
				{NS: "db.log", Reason: "options differ: capped, size, validator", Known: true},
				{NS: "db.log", Reason: "index a_1: missing on the target"},
			},
		},
		{
			name:    "created in the stream: view missing on the target is a known limitation",
			src:     []collInfo{coll(t, view), coll(t, plainColl("items", 1), idIndex)},
			created: map[string]bool{"v": true, "items": true},
			want: []SchemaDiff{
				{NS: "db.items", Reason: "missing on the target"},
				{NS: "db.v", Reason: "missing on the target", Known: true},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src, dst := schemaOf(t, tt.src...), schemaOf(t, tt.dst...)

			got := compareSchema("db", src, dst, tt.created)

			assert.Equal(t, tt.want, got)
		})
	}
}
