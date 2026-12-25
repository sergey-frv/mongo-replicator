package verify

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// unitVerifier is a verification of the database db without clusters: for onEvent and onStream.
func unitVerifier(cfg Config) *Verifier {
	cfg.DB, cfg.DstDB, cfg.Rate, cfg.Sample = "db", "db", 200, 1
	return New(nil, nil, cfg)
}

// dml is a DML event of a key with an int32 _id in db.coll at the moment sec.
func dml(t *testing.T, coll string, id int32, sec uint32) *streamEvent {
	t.Helper()
	ev := &streamEvent{OperationType: "update", ClusterTime: at(sec), NS: namespace{DB: "db", Coll: coll}}
	ev.DocumentKey.ID = rawID(t, id)
	return ev
}

// In the --ids mode the stream puts only the events of the keys from the file into the queue.
func TestOnEventIDsFilter(t *testing.T) {
	v := unitVerifier(Config{IDs: "defects.json"})
	v.q.add("db.items", rawID(t, int32(1)), bson.Timestamp{})

	v.onEvent(dml(t, "items", 2, 10))
	v.onEvent(dml(t, "items", 1, 20))

	assert.Equal(t, []itemView{{id: 1, first: 0, last: 20}}, viewsOf(batch{items: v.q.snapshot()}))
}

// A collection created after the start of the verification is remembered and moves along with a rename.
func TestOnEventCreatedRename(t *testing.T) {
	v := unitVerifier(Config{})

	v.onEvent(&streamEvent{OperationType: "create", NS: namespace{DB: "db", Coll: "log"}})
	v.onEvent(&streamEvent{OperationType: "rename", ClusterTime: at(10),
		NS: namespace{DB: "db", Coll: "log"}, To: &namespace{DB: "db", Coll: "log2"}})

	assert.Equal(t, map[string]bool{"log2": true}, v.created)
}

// A rename to another database: the collection is no longer here, the waiting keys are unverified.
func TestOnEventRenameOutOfDB(t *testing.T) {
	v := unitVerifier(Config{})
	v.onEvent(dml(t, "items", 1, 5))

	v.onEvent(&streamEvent{OperationType: "rename", ClusterTime: at(10),
		NS: namespace{DB: "db", Coll: "items"}, To: &namespace{DB: "other", Coll: "items"}})

	assert.Equal(t, 0, v.q.len())
	assert.Equal(t, counts{Unverified: 1}, v.counts)
	assert.Equal(t, reasonDrop, v.unverified[0].Reason)
}

// dropDatabase ends the stream: the checks no longer wait for its time.
func TestOnEventDropDatabase(t *testing.T) {
	v := unitVerifier(Config{})

	v.onEvent(&streamEvent{OperationType: "dropDatabase", ClusterTime: at(10), NS: namespace{DB: "db"}})

	assert.True(t, v.ended, "the stream ended")
	got, ok := v.stream.get()
	assert.True(t, ok, "the stream mark is set")
	assert.Equal(t, maxTS, got)
}

// The stream cannot be continued from the token of invalidate: the position stays at the previous token.
func TestOnStreamInvalidateKeepsToken(t *testing.T) {
	v := unitVerifier(Config{})
	before := rawDoc(t, bson.D{{Key: "_data", Value: "before"}})
	v.token = before

	err := v.onStream(streamMsg{
		ev:    &streamEvent{OperationType: "invalidate", ClusterTime: at(10)},
		token: rawDoc(t, bson.D{{Key: "_data", Value: "after"}}),
	})

	require.NoError(t, err)
	assert.Equal(t, before, v.token)
	assert.True(t, v.ended, "the stream ended")
}

// Falling out of the oplog window (codes 286 and 280) is ErrHistoryLost with the path of the
// position file.
func TestStreamErrHistoryLost(t *testing.T) {
	for name, code := range map[string]int32{"ChangeStreamHistoryLost": 286, "ChangeStreamFatalError": 280} {
		t.Run(name, func(t *testing.T) {
			v := unitVerifier(Config{})
			v.files.position = "/state/verify/db.json"

			err := v.streamErr(mongo.CommandError{Code: code})

			require.ErrorIs(t, err, ErrHistoryLost)
			assert.ErrorContains(t, err, "delete /state/verify/db.json", "operator hint")
		})
	}
}

func TestStreamErrOther(t *testing.T) {
	v := unitVerifier(Config{})

	err := v.streamErr(mongo.CommandError{Code: 6})

	assert.NotErrorIs(t, err, ErrHistoryLost)
}
