// mongo-replicator is one-way replication of MongoDB through change streams.
//
// Requirements:
//   - source: a replica set, MongoDB 6.0+ (showExpandedEvents is needed for DDL);
//   - target: only the replicator writes to the database --dst-db (the checkpoint is in its
//     collection _replicator_checkpoint);
//   - a full dump of the source is already restored on the target, and --start-ts points to a
//     moment BEFORE the start of this dump and is still inside the oplog window of the source.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/mongo"
	mongoopts "go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/sergey-frv/mongo-replicator/internal/panel"
	"github.com/sergey-frv/mongo-replicator/internal/replicator"
	"github.com/sergey-frv/mongo-replicator/internal/statefile"
	"github.com/sergey-frv/mongo-replicator/internal/traffic"
)

var revision = "unknown"

const (
	appName        = "cs-replicator"
	pingTimeout    = 10 * time.Second
	retryTimeout   = 5 * time.Second
	releaseTimeout = 5 * time.Second // release of the lease on exit
)

func main() {
	args := os.Args[1:]
	if len(args) > 0 && args[0] == verifyCmd {
		mainVerify(args[1:])
	}
	opts, err := parseOpts(args)
	exitOnOptsErr(err)
	// before the first log line: the startup lines stay above the panel
	if clearBeforePanel(progressMode(opts.Progress, stdoutTTY(), os.Getenv("TERM")), opts.NoClear) {
		panel.ClearScreen(os.Stdout)
	}

	logFile := startLog(&opts.commonOptions)
	if len(opts.ApplyDrops) > 0 {
		log.Warn().Strs("apply_drop", opts.ApplyDrops).
			Msgf("drops allowed: %s (remove --apply-drop / APPLY_DROP once applied)", strings.Join(opts.ApplyDrops, ", "))
	}
	masked := opts
	masked.Src, masked.Dst = logURI(opts.Src), logURI(opts.Dst)
	log.Debug().Any("options", masked).Send()

	srcOpts, dstOpts := clientOpts(opts.commonOptions, args)
	os.Exit(run(opts, srcOpts, dstOpts, logFile))
}

// exitOnOptsErr ends the process on an error of parsing the options: --help means the help and code
// 0, anything else means code 2.
func exitOnOptsErr(err error) {
	if err == nil {
		return
	}
	if isHelp(err) {
		fmt.Fprintln(os.Stdout, err)
		os.Exit(0)
	}
	fmt.Fprintln(os.Stderr, err)
	os.Exit(2)
}

// startLog sets up the log, writes the revision and creates the state directory (opts.StateDir
// becomes the resolved path). It returns the log file (nil without --log-file); on an error it
// exits with code 2.
func startLog(opts *commonOptions) *os.File {
	logFile, err := setupLog(*opts)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	log.Info().Str("revision", revision).Send()
	if opts.StateDir, err = stateDir(opts.StateDir); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	return logFile
}

// clientOpts parses the URIs and finds the passwords (prepareClients); args are the arguments of
// the form, they show whether a URI is passed by a flag. On an error it exits with code 2.
func clientOpts(opts commonOptions, args []string) (srcOpts, dstOpts *mongoopts.ClientOptions) {
	srcOpts, dstOpts, err := prepareClients(
		side{name: "source", uri: opts.Src, envName: "SRC_URI", fromFlag: flagGiven(args, "src")},
		side{name: "target", uri: opts.Dst, envName: "DST_URI", fromFlag: flagGiven(args, "dst")},
		termPrompter{},
		func(name string) {
			log.Warn().Str("cluster", name).Msg("password passed in --src/--dst: it stays in the shell history and is visible in ps; " +
				"pass a URI with a password through SRC_URI/DST_URI, or a URI without a password")
		},
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	return srcOpts, dstOpts
}

// run connects to the clusters and runs replication with retries. It returns the exit code.
// srcOpts/dstOpts are the parsed URIs with the passwords found (prepareClients); logFile is the log
// file from setupLog (nil without --log-file): with it the logger is rebuilt for the panel.
func run(opts runOptions, srcOpts, dstOpts *mongoopts.ClientOptions, logFile *os.File) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// the dialers are set before the connection: otherwise the pool and the monitoring would bypass
	// the counters
	tr := &traffic.Counters{}
	srcOpts.SetDialer(tr.SrcDialer())
	dstOpts.SetDialer(tr.DstDialer())
	// the first one, to run last: after the lease is released and the clients are disconnected
	started := time.Now()
	defer logTraffic(tr, started)

	src, err := connect(ctx, srcOpts.SetAppName(appName))
	if err != nil {
		return failCode(ctx, err, "source")
	}
	defer src.Disconnect(context.Background()) //nolint:errcheck // we are exiting, the error does not matter

	// w:majority on the target: the checkpoint must not get ahead of the data on a failover.
	dst, err := connect(ctx, dstOpts.SetAppName(appName).SetWriteConcern(writeconcern.Majority()))
	if err != nil {
		return failCode(ctx, err, "target")
	}
	defer dst.Disconnect(context.Background()) //nolint:errcheck // we are exiting, the error does not matter

	stateFile, cluster := statefile.Path(opts.StateDir, opts.DstDB, opts.Dst)
	log.Info().Str("file", stateFile).Msg("state file")
	r := replicator.New(src, dst, replicator.Config{
		StartTS: opts.StartTS, BatchSize: opts.BatchSize, DB: opts.DB, DstDB: opts.DstDB,
		ApplyDrops: opts.ApplyDrops, Traffic: tr,
		StateFile: stateFile, StateDir: opts.StateDir, Cluster: cluster,
	})
	// on any exit, including return 1 and a panic: otherwise the target database stays held until
	// the lease expires
	defer func() {
		relCtx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
		defer cancel()
		if relErr := r.Release(relCtx); relErr != nil {
			log.Warn().Err(relErr).Msg("lease not released: the target database becomes free when the lease expires")
		}
	}()
	stopPanel := func() {}
	if progressMode(opts.Progress, stdoutTTY(), os.Getenv("TERM")) == progressTTY {
		in, closeIn := panel.Input(os.Stdin)
		stopP, killP := withPanel(opts.commonOptions, r.Status, logFile, in)
		stopPanel = func() { stopP(); closeIn() }
		// after Release in the order of declaration, so it runs before Release: a panic in the main
		// goroutine will not leave the terminal under the panel
		defer func() {
			if rec := recover(); rec != nil {
				killP()
				closeIn()
				panic(rec)
			}
		}()
	}
	err = replicate(ctx, r)
	// the totals are printed as usual below the final panel
	stopPanel()
	if err != nil {
		log.Error().Err(err).Msg(hint(err))
		return 1
	}
	log.Info().Int64("applied", r.Applied()).
		Msg("stopped by signal; the next start continues from the checkpoint, if one was saved")
	return 0
}

// replicate runs Run and retries on temporary errors. It returns a permanent error, or nil for a
// stop by a signal.
func replicate(ctx context.Context, r *replicator.Replicator) error {
	for ctx.Err() == nil {
		err := r.Run(ctx)
		if ctx.Err() != nil {
			break
		}
		if permanent(err) {
			return err
		}
		log.Warn().Err(err).Str("retry", retryTimeout.String()).Msg("replication failed, retrying")
		r.SetRetry(err)
		select {
		case <-ctx.Done():
		case <-time.After(retryTimeout):
		}
	}
	return nil
}

// withPanel shows the status panel and switches the console log to it: above the panel, WARN and
// higher; the log file does not change. stop prints the final panel, waits for its exit and brings
// back the usual console log (otherwise the INFO result would be filtered out); kill is the same
// without the final panel. in is the terminal for the keys of the panel (panel.Input) or nil: then
// the panel does not read the keyboard.
func withPanel(opts commonOptions, status func() replicator.Status, logFile, in *os.File) (stop, kill func()) {
	if logFile == nil {
		log.Warn().Msg("full log is not written: add --log-file")
	}
	file, fileLevel := fileWriter(logFile), logLevels[opts.LogFileLevel]
	console, stopP, killP := panel.Start(status, os.Stdout, in, panel.SignalSelf)
	log.Logger = newLogger(console, true, max(zerolog.WarnLevel, logLevels[opts.LogLevel]), file, fileLevel)
	restore := func() {
		log.Logger = newLogger(os.Stdout, stdoutTTY(), logLevels[opts.LogLevel], file, fileLevel)
	}
	return func() { stopP(); restore() }, func() { killP(); restore() }
}

// logTraffic writes the traffic total of the process (bytes since the start) on exit.
func logTraffic(tr *traffic.Counters, started time.Time) {
	t := tr.Snapshot()
	log.Info().Uint64("src_in", t.SrcIn).Uint64("src_out", t.SrcOut).
		Uint64("dst_in", t.DstIn).Uint64("dst_out", t.DstOut).
		Str("uptime", time.Since(started).Round(time.Second).String()).Msg("traffic")
}

// connect creates a client and checks that the server is available: mongo.Connect is lazy, and
// without Ping an unavailable cluster would turn into endless retries.
func connect(ctx context.Context, opts *mongoopts.ClientOptions) (*mongo.Client, error) {
	c, err := mongo.Connect(opts)
	if err != nil {
		return nil, err
	}
	pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()
	if err := c.Ping(pingCtx, nil); err != nil {
		_ = c.Disconnect(context.Background())
		return nil, fmt.Errorf("ping: %w", err)
	}
	return c, nil
}

// failCode logs a connection error; a stop by a signal during the connection is not an error.
func failCode(ctx context.Context, err error, what string) int {
	if ctx.Err() != nil {
		log.Info().Msg("stopped by signal")
		return 0
	}
	e := log.Error().Err(err).Str("cluster", what)
	if isAuthFailed(err) {
		e = e.Str("hint", "check the user name and password")
	}
	e.Msg("failed to connect")
	return 1
}
