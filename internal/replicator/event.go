package replicator

import (
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type namespace struct {
	DB   string `bson:"db"`
	Coll string `bson:"coll"`
}

func (n namespace) String() string { return n.DB + "." + n.Coll }

// event holds the fields of a change stream event that we need.
// Documents are kept as bson.Raw to pass them to the target byte for byte, without losing types and
// field order.
type event struct {
	ID            bson.Raw       `bson:"_id"` // resume token
	OperationType string         `bson:"operationType"`
	ClusterTime   bson.Timestamp `bson:"clusterTime"`
	NS            namespace      `bson:"ns"`
	To            *namespace     `bson:"to"` // only for rename
	DocumentKey   bson.Raw       `bson:"documentKey"`
	FullDocument  bson.Raw       `bson:"fullDocument"`
	OpDesc        bson.Raw       `bson:"operationDescription"` // only for DDL
}

// toModel turns a DML event into an idempotent write operation.
// ok=false means that the event is not DML or must be skipped.
func toModel(ev *event) (m mongo.WriteModel, ok bool) {
	// On a sharded source documentKey also contains the shard key, so filter strictly by _id.
	filter := bson.D{{Key: "_id", Value: ev.DocumentKey.Lookup("_id")}}

	switch ev.OperationType {
	case "insert", "replace", "update":
		if len(ev.FullDocument) == 0 {
			// update + updateLookup: by the time the document is read it is no longer on the
			// source. If it was deleted, a delete comes next in the stream. If the collection was
			// renamed or recreated, the update is lost: known limitation (a), see README. Skip it
			// in both cases.
			return nil, false
		}
		return mongo.NewReplaceOneModel().
			SetFilter(filter).
			SetReplacement(ev.FullDocument).
			SetUpsert(true), true
	case "delete":
		return mongo.NewDeleteOneModel().SetFilter(filter), true
	}
	return nil, false
}
