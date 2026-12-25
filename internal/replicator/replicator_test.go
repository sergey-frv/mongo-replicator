package replicator

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An empty database name is a caller error: Run does not get to the checkpoint and the stream (the
// clients are nil).
func TestRunNoDB(t *testing.T) {
	err := New(nil, nil, Config{BatchSize: 1000}).Run(context.Background())

	require.ErrorContains(t, err, "source database is not set")
}

func TestNewDstDB(t *testing.T) {
	assert.Equal(t, "a", New(nil, nil, Config{DB: "a"}).cfg.DstDB, "empty means the same as DB")
	assert.Equal(t, "b", New(nil, nil, Config{DB: "a", DstDB: "b"}).cfg.DstDB)
}

func TestNewApplyDrops(t *testing.T) {
	assert.Empty(t, New(nil, nil, Config{DB: "a"}).applyDrops)
	assert.Equal(t, map[string]bool{"a.x": true, "a.y.z": true}, New(nil, nil, Config{DB: "a", ApplyDrops: []string{"a.x", "a.y.z"}}).applyDrops)
}
