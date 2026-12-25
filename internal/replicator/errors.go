package replicator

import (
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

// ErrNoStartPoint means that there is no checkpoint on the target and StartTS is not set: it is
// unknown where to start reading the stream.
var ErrNoStartPoint = errors.New("no checkpoint and no start-ts: unknown where to start reading")

// ErrDBMismatch means that the checkpoint of the target database was saved for another pair of
// databases (source or target) than the requested one: continuing from it would mean silently
// diverging from the source.
var ErrDBMismatch = errors.New("checkpoint belongs to another pair of databases")

// ErrStreamInvalidated means that the server closed the stream with an invalidate event: the stream
// cannot be continued, the token of invalidate is not saved. In a database-level stream invalidate
// follows dropDatabase, on which the replicator stops earlier (*DropError).
var ErrStreamInvalidated = errors.New("change stream invalidated (dropDatabase)")

// ErrForeignNamespace means that a database-level stream has an event of another database: this
// does not happen, but applying it on the target would mean writing to the wrong database.
var ErrForeignNamespace = errors.New("event of another database in the stream")

// ErrReservedCollection means that a collection on the source was renamed to the reserved name
// ckptColl or from it: on the target the checkpoint is stored under this name, such a rename must
// not be applied.
var ErrReservedCollection = errors.New("rename to the reserved collection " + ckptColl + " or from it")

// Server error codes.
const (
	codeNamespaceNotFound       = 26
	codeIndexNotFound           = 27
	codeNamespaceExists         = 48
	codeDatabaseDifferCase      = 13297
	codeChangeStreamFatal       = 280
	codeChangeStreamHistoryLost = 286
	codeBSONObjectTooLarge      = 10334
)

// IsEventTooLarge reports whether a stream event is larger than 16 MB: the server cannot return it,
// and a retry from the same token will hit it again.
func IsEventTooLarge(err error) bool {
	return hasCode(err, codeBSONObjectTooLarge)
}

// IsHistoryLost reports whether the resume point has fallen out of the source oplog: the stream
// cannot be continued, a new full load of the target is needed.
func IsHistoryLost(err error) bool {
	return hasCode(err, codeChangeStreamHistoryLost, codeChangeStreamFatal)
}

// IsDBCaseConflict reports whether the target already has a database with the same name in a
// different case: the server rejects any write to --dst-db, retries will not help.
func IsDBCaseConflict(err error) bool {
	return hasCode(err, codeDatabaseDifferCase)
}

// DropError means that a collection or a database was dropped on the source and the drop was not
// applied on the target: such operations are not expected, the operator decides what to do.
type DropError struct {
	NS       string // namespace of the source collection; for dropDatabase, the database name
	Database bool   // dropDatabase
}

func (e *DropError) Error() string {
	if e.Database {
		return fmt.Sprintf("database %s dropped on the source, not applied on the target", e.NS)
	}
	return fmt.Sprintf("collection %s dropped on the source, not applied on the target", e.NS)
}

func hasCode(err error, codes ...int) bool {
	var se mongo.ServerError
	if !errors.As(err, &se) {
		return false
	}
	for _, c := range codes {
		if se.HasErrorCode(c) {
			return true
		}
	}
	return false
}
