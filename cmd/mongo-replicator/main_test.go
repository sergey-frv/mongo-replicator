package main

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo"
	mongoopts "go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
)

// Under the panel INFO does not go to the console; stop brings back the usual console log,
// otherwise the result "stopped by signal" would be filtered out.
func TestWithPanelRestoresConsoleLog(t *testing.T) {
	for name, finish := range map[string]func(stop, kill func()){
		"stop": func(stop, _ func()) { stop() },
		"kill": func(_, kill func()) { kill() },
	} {
		t.Run(name, func(t *testing.T) {
			restoreLogger(t)
			stdout := captureStdout(t)
			stop, kill := withPanel(commonOptions{LogLevel: "info", LogFileLevel: "info"},
				func() replicator.Status { return replicator.Status{Lag: -1} }, nil, nil)

			log.Info().Msg("INFO under the panel")
			finish(stop, kill)
			log.Info().Msg("INFO after the panel")
			out, err := os.ReadFile(stdout.Name())

			require.NoError(t, err)
			assert.NotContains(t, string(out), "INFO under the panel")
			assert.Contains(t, string(out), "INFO after the panel")
		})
	}
}

// A temporary error of Run: replicate marks the retry in the status before the pause and exits
// without an error when the context is canceled.
func TestReplicateSetsRetry(t *testing.T) {
	restoreLogger(t)
	log.Logger = zerolog.Nop()
	dst, err := mongo.Connect(mongoopts.Client().ApplyURI("mongodb://127.0.0.1:1").
		SetServerSelectionTimeout(100 * time.Millisecond))
	require.NoError(t, err)
	t.Cleanup(func() { _ = dst.Disconnect(context.Background()) })
	r := replicator.New(nil, dst, replicator.Config{DB: "d"})
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() { done <- replicate(ctx, r) }()
	require.Eventually(t, func() bool { return r.Status().State == replicator.StateRetry },
		5*time.Second, 10*time.Millisecond, "acquiring the lease without a target is a temporary error")
	s := r.Status()
	cancel()
	err = <-done

	assert.Equal(t, 1, s.Retry, "retry is recorded in the status")
	assert.NotEmpty(t, s.LastErr, "retry error is in the status")
	require.NoError(t, err, "context cancellation is not an error")
}
