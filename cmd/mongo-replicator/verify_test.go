package main

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/assert"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
	"github.com/sergey-frv/mongo-replicator/internal/verify"
)

// withDefects is a verification result with n document defects: the counters of Report are embedded
// as an unexported struct, a literal cannot set them.
func withDefects(n int64) verify.Report {
	var r verify.Report
	r.Defects = n
	return r
}

func TestVerifyCode(t *testing.T) {
	cases := []struct {
		name string
		rep  verify.Report
		err  error
		want int
	}{
		{"no defects", verify.Report{}, nil, 0},
		{"document defects", withDefects(1), nil, 1},
		{"schema mismatch", verify.Report{Schema: []verify.SchemaDiff{{NS: "db.c", Reason: "missing on the target"}}}, nil, 1},
		{"known schema limitation", verify.Report{Schema: []verify.SchemaDiff{{NS: "db.c", Reason: "options differ: capped", Known: true}}}, nil, 0},
		{"no --since and no position", verify.Report{}, verify.ErrNoSince, 2},
		{"position file is locked", verify.Report{}, fmt.Errorf("%w: /state/verify/db.lock", verify.ErrLocked), 2},
		{"position file of another verification", verify.Report{}, fmt.Errorf("%w: /state/verify/db.json", verify.ErrPositionMismatch), 2},
		{"stream fell out of the oplog", verify.Report{}, fmt.Errorf("%w: delete the file", verify.ErrHistoryLost), 1},
		{"another pair of databases", verify.Report{}, fmt.Errorf("checkpoint: %w", replicator.ErrDBMismatch), 1},
		{"run error", withDefects(1), errors.New("boom"), 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			restoreLogger(t)
			log.Logger = zerolog.Nop()

			code := verifyCode(context.Background(), c.rep, c.err)

			assert.Equal(t, c.want, code)
		})
	}
}

// A stop by a signal without an error: the code follows the result.
func TestVerifyCodeStoppedBySignal(t *testing.T) {
	restoreLogger(t)
	log.Logger = zerolog.Nop()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	clean := verifyCode(ctx, verify.Report{}, nil)
	defects := verifyCode(ctx, withDefects(1), nil)

	assert.Equal(t, 0, clean, "no defects")
	assert.Equal(t, 1, defects, "with defects")
}

// An error after a signal, for example a stop before the result (schema at the start, opening the
// stream), is code 1: an empty Report does not mean "no defects".
func TestVerifyCodeSignalBeforeResult(t *testing.T) {
	restoreLogger(t)
	log.Logger = zerolog.Nop()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	code := verifyCode(ctx, verify.Report{}, fmt.Errorf("source schema: %w", context.Canceled))

	assert.Equal(t, 1, code)
}

func TestVerifyHint(t *testing.T) {
	cases := []struct {
		name string
		err  error
		hint string // substring of the hint
	}{
		{"no --since and no position", verify.ErrNoSince, "set --since"},
		{"position file is locked", fmt.Errorf("%w: /state/verify/db.lock", verify.ErrLocked), "another verify process already verifies"},
		{"position file of another verification", fmt.Errorf("%w: /state/verify/db.json", verify.ErrPositionMismatch), "set --since"},
		{"stream fell out of the oplog", fmt.Errorf("%w: delete the file", verify.ErrHistoryLost), "start with a later --since"},
		{"stream fell out of the oplog, before the switch", verify.ErrHistoryLost, "before the switch to the target, do a new full load"},
		{"another pair of databases", fmt.Errorf("checkpoint: %w", replicator.ErrDBMismatch), "must match the replicator options"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := verifyHint(c.err)

			assert.Contains(t, h, c.hint, "operator hint")
		})
	}
}

func TestVerifyHintNone(t *testing.T) {
	h := verifyHint(errors.New("boom"))

	assert.Empty(t, h, "other errors have no hint")
}
