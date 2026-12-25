package main

import (
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
)

// newFullLoad is the common end of the hints: the old checkpoint and old collections must not get into
// the new load, so the README steps use a new target database and delete nothing.
const newFullLoad = `do a new full load into a new, empty target database, see "New full load" in README.md`

// permanent reports that retries will not fix the error and an operator is needed.
func permanent(err error) bool { return hint(err) != "" }

// hint is a hint to the operator for a permanent error; "" means the error is temporary.
func hint(err error) string {
	var dropErr *replicator.DropError
	switch {
	case errors.As(err, &dropErr) && dropErr.Database:
		return "the database was dropped on the source; the target may have the last copy of the data; " +
			"only if the database was created again, " + newFullLoad
	case errors.As(err, &dropErr):
		return fmt.Sprintf("collection %s was dropped on the source (manually, by a move to another database or by dropDatabase); "+
			"check the source first: if the whole database was dropped, do not use --apply-drop, "+
			"the target may have the last copy of the data; if only this collection was dropped, after the dump, "+
			"and it must be deleted on the target too, restart with the option --apply-drop and the name of this collection, quoted for the shell, "+
			"without --start-ts and without START_TS in the environment", dropErr.NS)
	case replicator.IsEventTooLarge(err):
		return "a change event on the source is larger than 16 MB, the change stream cannot return it; " +
			newFullLoad + "; --start-ts must be later than this change"
	case replicator.IsHistoryLost(err):
		return "the resume point fell out of the source oplog; if the application does not use the target yet, " + newFullLoad
	case errors.Is(err, replicator.ErrNoStartPoint):
		return "check --dst-db: this target database has no checkpoint; " +
			"only if no replicator has been started with a start time since the dump was restored, set --start-ts to a moment before the dump; " +
			"otherwise, if the application does not use the target yet, " + newFullLoad
	case errors.Is(err, replicator.ErrDBMismatch):
		return "check --db and --dst-db: this target database belongs to another replication; " +
			"only if both are right, " + newFullLoad
	case errors.Is(err, replicator.ErrLeaseHeld):
		return "another process replicates this database; if it no longer runs, its lease expires in ≤60 s"
	case errors.Is(err, replicator.ErrLeaseLost):
		return "another process took the lease, or the checkpoint was deleted: " +
			"check whether two replicators are running for the same database, then start again without --start-ts and " +
			"without START_TS in the environment"
	case errors.Is(err, replicator.ErrForeignNamespace):
		return "the stream has an event of another database: report this bug"
	case errors.Is(err, replicator.ErrStreamInvalidated):
		return "the server closed the stream, the source database was probably dropped; the target may have the last copy of the data; " +
			"only if the source database exists, " + newFullLoad
	case errors.Is(err, replicator.ErrReservedCollection):
		return "a collection was renamed on the source to the reserved name _replicator_checkpoint or from it: " +
			"rename it on the source to another name, then " + newFullLoad
	case replicator.IsDBCaseConflict(err):
		return "the target has a database with the same name in a different letter case: check --dst-db"
	}
	return ""
}

// isAuthFailed reports that the server rejected the authentication (AuthenticationFailed, code 18):
// Ping returns it as mongo.CommandError.
func isAuthFailed(err error) bool {
	var se mongo.ServerError
	return errors.As(err, &se) && se.HasErrorCode(18)
}
