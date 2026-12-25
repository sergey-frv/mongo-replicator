package replicator

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// TokenTime extracts the cluster time from a resume token. _data is a hex KeyString: the first byte
// is 0x82 (type Timestamp), then 8 bytes big-endian: T and I. The format is internal, but it has
// been stable since 4.2.
func TokenTime(token bson.Raw) (bson.Timestamp, error) {
	v, err := token.LookupErr("_data")
	if err != nil {
		return bson.Timestamp{}, fmt.Errorf("token has no _data: %w", err)
	}
	s, ok := v.StringValueOK()
	if !ok {
		return bson.Timestamp{}, errors.New("token _data is not a string")
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return bson.Timestamp{}, fmt.Errorf("token _data is not hex: %w", err)
	}
	if len(b) < 9 || b[0] != 0x82 {
		return bson.Timestamp{}, fmt.Errorf("unknown format of token _data: %.20s", s)
	}
	return bson.Timestamp{T: binary.BigEndian.Uint32(b[1:5]), I: binary.BigEndian.Uint32(b[5:9])}, nil
}

// lagOf is the lag of the applied position behind the current time of the source. If the source is
// "behind" the applied position (rounding to a second), the lag is 0.
func lagOf(srcNow, applied bson.Timestamp) time.Duration {
	if srcNow.T <= applied.T {
		return 0
	}
	return time.Duration(srcNow.T-applied.T) * time.Second
}

// srcTime is the current cluster time of the source: operationTime of the ping response.
// ping needs no privileges and works with permissions on a single database.
func (r *Replicator) srcTime(ctx context.Context) (bson.Timestamp, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	raw, err := r.src.Database("admin").RunCommand(ctx, bson.D{{Key: "ping", Value: 1}}).Raw()
	if err != nil {
		return bson.Timestamp{}, err
	}
	t, i, ok := raw.Lookup("operationTime").TimestampOK()
	if !ok {
		return bson.Timestamp{}, errors.New("no operationTime in the ping response")
	}
	return bson.Timestamp{T: t, I: i}, nil
}
