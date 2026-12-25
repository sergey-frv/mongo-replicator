package replicator

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Tokens captured from mongo 8.0 (mongo-src from docker compose).
const (
	// token of an insert event, clusterTime of the event is {1791910133, 2}
	eventToken = "826ACE60F5000000022B042C0100296E5A10047AC85395739848878B1796C415A2B8B7463C6F7065726174696F6E54797065003C696E736572740046646F63756D656E744B657900461E5F6964002B02000004"
	// post-batch token of an empty getMore of the database-level stream after a write to another
	// database, operationTime of that write is {1791910139, 2}
	postBatchToken = "826ACE60FB000000022B0429296E1404"
)

func TestTokenTime(t *testing.T) {
	for name, tc := range map[string]struct {
		data string
		want bson.Timestamp
	}{
		"event":      {eventToken, bson.Timestamp{T: 1791910133, I: 2}},
		"post-batch": {postBatchToken, bson.Timestamp{T: 1791910139, I: 2}},
	} {
		t.Run(name, func(t *testing.T) {
			ts, err := TokenTime(mustMarshal(t, bson.D{{Key: "_data", Value: tc.data}}))

			require.NoError(t, err)
			assert.Equal(t, tc.want, ts)
		})
	}
}

func TestTokenTimeErrors(t *testing.T) {
	for name, tok := range map[string]bson.D{
		"no _data":              {{Key: "x", Value: "826ACE60F500000002"}},
		"_data is not a string": {{Key: "_data", Value: int32(1)}},
		"not hex":               {{Key: "_data", Value: "82zz"}},
		"not a Timestamp":       {{Key: "_data", Value: "836ACE60F500000002"}},
		"less than 9 bytes":     {{Key: "_data", Value: "826ACE60F5000000"}},
		"empty string":          {{Key: "_data", Value: ""}},
		"odd hex length":        {{Key: "_data", Value: "826ACE60F50000000"}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := TokenTime(mustMarshal(t, tok))

			assert.Error(t, err)
		})
	}
}

func TestCheckpointAppliedAt(t *testing.T) {
	stored := bson.Timestamp{T: 1000, I: 3}
	ck := checkpoint{Token: mustMarshal(t, bson.D{{Key: "_data", Value: eventToken}}), ClusterTime: stored}

	assert.Equal(t, bson.Timestamp{T: 1791910133, I: 2}, ck.appliedAt(), "time from the token")

	ck.Token = mustMarshal(t, bson.D{{Key: "_data", Value: "zz"}})
	assert.Equal(t, stored, ck.appliedAt(), "token not parsed: clusterTime of the checkpoint")
}

func TestLagOf(t *testing.T) {
	lag := lagOf(bson.Timestamp{T: 1065, I: 1}, bson.Timestamp{T: 1000, I: 7})

	assert.Equal(t, 65*time.Second, lag)
	assert.Equal(t, "1m5s", lag.String())

	assert.Zero(t, lagOf(bson.Timestamp{T: 1000, I: 1}, bson.Timestamp{T: 1000, I: 9}), "same second")
	assert.Zero(t, lagOf(bson.Timestamp{T: 999, I: 1}, bson.Timestamp{T: 1000, I: 1}), "source is behind the applied position")
}
