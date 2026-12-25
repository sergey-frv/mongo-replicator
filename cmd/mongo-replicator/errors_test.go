package main

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
)

func TestPermanent(t *testing.T) {
	cases := []struct {
		name string
		err  error
		hint string // substring of the hint
	}{
		{"history lost", fmt.Errorf("run: %w", mongo.CommandError{Code: 286}), "fell out of the source oplog"},
		{"event larger than 16 MB", fmt.Errorf("change stream: %w", mongo.CommandError{Code: 10334}), "larger than 16 MB"},
		{"event larger than 16 MB, what to do", fmt.Errorf("change stream: %w", mongo.CommandError{Code: 10334}),
			"--start-ts must be later than this change"},
		{"no start point", fmt.Errorf("run: %w", replicator.ErrNoStartPoint), "check --dst-db: this target database has no checkpoint"},
		{"no start point, first run", fmt.Errorf("run: %w", replicator.ErrNoStartPoint),
			"only if no replicator has been started with a start time since the dump was restored, set --start-ts to a moment before the dump"},
		{"no start point, checkpoint lost", fmt.Errorf("run: %w", replicator.ErrNoStartPoint),
			"otherwise, if the application does not use the target yet, do a new full load into a new, empty target database"},
		{"another database", fmt.Errorf("run: %w", replicator.ErrDBMismatch), "check --db and --dst-db"},
		{"another database, what to do", fmt.Errorf("run: %w", replicator.ErrDBMismatch),
			"only if both are right, do a new full load into a new, empty target database"},
		{"lease is held", fmt.Errorf("run: %w", replicator.ErrLeaseHeld), "its lease expires in ≤60 s"},
		{"lease is lost", fmt.Errorf("save checkpoint: %w", replicator.ErrLeaseLost), "two replicators are running for the same database"},
		{"lease is lost, what to do", fmt.Errorf("save checkpoint: %w", replicator.ErrLeaseLost),
			"start again without --start-ts and without START_TS in the environment"},
		{"event of another database", fmt.Errorf("run: %w", replicator.ErrForeignNamespace), "report this bug"},
		{"stream is invalidated", fmt.Errorf("run: %w", replicator.ErrStreamInvalidated), "the server closed the stream"},
		{"stream is invalidated, what to do", fmt.Errorf("run: %w", replicator.ErrStreamInvalidated),
			"only if the source database exists, do a new full load into a new, empty target database"},
		{"rename to the reserved name", fmt.Errorf("run: %w", replicator.ErrReservedCollection), "rename it on the source"},
		{"database in a different letter case", fmt.Errorf("bulk write: %w", mongo.CommandError{Code: 13297}),
			"in a different letter case: check --dst-db"},
		{"collection drop", fmt.Errorf("run: %w", &replicator.DropError{NS: "db.c"}), "collection db.c was dropped on the source"},
		{"collection drop, dropDatabase", fmt.Errorf("run: %w", &replicator.DropError{NS: "db.c"}),
			"if the whole database was dropped, do not use --apply-drop, the target may have the last copy of the data"},
		{"collection drop, what to do", fmt.Errorf("run: %w", &replicator.DropError{NS: "db.c"}),
			"restart with the option --apply-drop and the name of this collection, quoted for the shell, without --start-ts and without START_TS in the environment"},
		{"dropDatabase", fmt.Errorf("run: %w", &replicator.DropError{NS: "db", Database: true}),
			"the database was dropped on the source; the target may have the last copy of the data"},
		{"dropDatabase, what to do", fmt.Errorf("run: %w", &replicator.DropError{NS: "db", Database: true}),
			"only if the database was created again, do a new full load into a new, empty target database"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			isPermanent, h := permanent(c.err), hint(c.err)

			assert.True(t, isPermanent, "error is permanent")
			assert.Contains(t, h, c.hint, "operator hint")
		})
	}
}

func TestNotPermanent(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{"ordinary error", errors.New("boom")},
		{"cancellation", context.Canceled},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			isPermanent, h := permanent(c.err), hint(c.err)

			assert.False(t, isPermanent, "error is temporary")
			assert.Empty(t, h, "a temporary error has no hint")
		})
	}
}

func TestIsAuthFailed(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"wrong password", fmt.Errorf("ping: %w", mongo.CommandError{Code: 18, Wrapped: errors.New("auth")}), true},
		{"another code", fmt.Errorf("ping: %w", mongo.CommandError{Code: 13}), false},
		{"ordinary error", errors.New("boom"), false},
		{"nil", nil, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, isAuthFailed(c.err))
		})
	}
}
