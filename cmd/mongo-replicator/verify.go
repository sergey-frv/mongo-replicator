package main

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"syscall"

	"github.com/rs/zerolog/log"
	mongoopts "go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
	"github.com/sergey-frv/mongo-replicator/internal/verify"
)

// verifyAppName is the appName of the verification clients: in currentOp and in the server logs the
// verification is visible separately from the replicator.
const verifyAppName = "mongo-replicator-verify"

// mainVerify is main of the verification form; args are without the leading verify. It does not return.
func mainVerify(args []string) {
	opts, err := parseVerifyOpts(args)
	exitOnOptsErr(err)

	// the verification has no panel: only setupLog needs the log file
	startLog(&opts.commonOptions)
	masked := opts
	masked.Src, masked.Dst = logURI(opts.Src), logURI(opts.Dst)
	log.Debug().Any("options", masked).Send()

	srcOpts, dstOpts := clientOpts(opts.commonOptions, args)
	os.Exit(runVerify(opts, srcOpts, dstOpts))
}

// runVerify connects to the clusters and verifies the target against the source. It returns the
// exit code (verifyCode). srcOpts/dstOpts are the parsed URIs with the passwords found
// (prepareClients). SIGINT/SIGTERM is a normal end: the position and the reports are written, the
// code follows the result; a signal before the result (connection, schema at the start) is code 1:
// there was no verification, and 0 means "no defects".
func runVerify(opts verifyOptions, srcOpts, dstOpts *mongoopts.ClientOptions) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// the reads of the verification set primary and majority themselves: a read preference from the
	// URI does not interfere
	src, err := connect(ctx, srcOpts.SetAppName(verifyAppName))
	if err != nil {
		failCode(ctx, err, "source")
		return 1
	}
	defer src.Disconnect(context.Background()) //nolint:errcheck // we are exiting, the error does not matter

	dst, err := connect(ctx, dstOpts.SetAppName(verifyAppName))
	if err != nil {
		failCode(ctx, err, "target")
		return 1
	}
	defer dst.Disconnect(context.Background()) //nolint:errcheck // we are exiting, the error does not matter

	rep, err := verify.New(src, dst, verify.Config{
		DB: opts.DB, DstDB: opts.DstDB, Since: opts.Since, Rate: opts.Rate, Sample: opts.Sample,
		UntilCaughtUp: opts.UntilCaughtUp, StateDir: opts.StateDir, SrcURI: opts.Src, DstURI: opts.Dst,
		IDs: opts.IDs, SchemaOnly: opts.SchemaOnly,
	}).Run(ctx)
	return verifyCode(ctx, rep, err)
}

// verifyCode logs a verification error with a hint and returns the exit code: 0 means no defects
// (unverified keys are allowed), 1 means defects or a runtime error, 2 means that the verification
// cannot be started (no --since and no position, the position file is locked or was written for
// another verification). A stop by a signal after the start of the verification loop usually comes
// without an error (the code follows the result); an error after a signal (a stop before the result,
// a failed final schema check, --ids with unverified keys) is code 1. The verify package itself logs
// the result and the defects.
func verifyCode(ctx context.Context, rep verify.Report, err error) int {
	if err != nil && ctx.Err() != nil {
		log.Info().Msg("verification stopped by signal, its checks are not finished")
		return 1
	}
	switch {
	case err == nil && rep.Clean():
		return 0
	case err == nil:
		return 1
	}
	e := log.Error().Err(err)
	if h := verifyHint(err); h != "" {
		e = e.Str("hint", h)
	}
	e.Msg("verification aborted")
	if errors.Is(err, verify.ErrNoSince) || errors.Is(err, verify.ErrLocked) || errors.Is(err, verify.ErrPositionMismatch) {
		return 2
	}
	return 1
}

// verifyHint is a hint to the operator for a verification error; "" means there is no hint.
func verifyHint(err error) string {
	switch {
	case errors.Is(err, verify.ErrNoSince):
		return "set --since: unix seconds, documents changed from this time on are verified; " +
			"the position file of the previous run is looked up in the verify/ subdirectory of --state-dir"
	case errors.Is(err, verify.ErrPositionMismatch):
		return "--db and the URIs must match the previous verify run for this target database; " +
			"to start the verification over, set --since: the position file and the reports will be moved aside"
	case errors.Is(err, verify.ErrLocked):
		return "another verify process already verifies this target database: wait for it or stop it (Ctrl+C)"
	case errors.Is(err, verify.ErrHistoryLost):
		return "the verification was stopped or lagged for longer than the source oplog window and cannot be completed: " +
			"before the switch to the target, " + newFullLoad + "; to look for defects until then, delete the position file " +
			"and start with a later --since; if the verification cannot keep up with the changes, raise --rate"
	case errors.Is(err, replicator.ErrDBMismatch):
		return "the checkpoint on the target belongs to another pair of databases: --db and --dst-db of the verification must match " +
			"the replicator options"
	}
	return ""
}
