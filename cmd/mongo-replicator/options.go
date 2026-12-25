package main

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/jessevdk/go-flags"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
)

// commonOptions are the options of both forms: running the replicator and the verification (verify).
type commonOptions struct {
	Src   string `long:"src" env:"SRC_URI" description:"source URI (replica set, MongoDB 6.0+); without a password in it, the program asks for one; put a URI with a password into SRC_URI, not into the flag" required:"true"`
	Dst   string `long:"dst" env:"DST_URI" description:"target URI; without a password in it, the program asks for one; put a URI with a password into DST_URI, not into the flag" required:"true"`
	DB    string `long:"db" env:"DB" required:"true" description:"source database; only this database is read; moving collections between databases is not supported"`
	DstDB string `long:"dst-db" env:"DST_DB" description:"target database; default: the same as --db"`
	// choice is checked for env too: LOG_LEVEL= and LOG_FILE_LEVEL= are an error
	LogLevel     string `long:"log-level" env:"LOG_LEVEL" default:"info" choice:"debug" choice:"info" choice:"warn" choice:"error" description:"log level in the console (stdout): text in a terminal, JSON when redirected"`
	LogFile      string `long:"log-file" env:"LOG_FILE" description:"log file (JSON, append); its directory must exist; to rotate it, use logrotate with copytruncate"`
	LogFileLevel string `long:"log-file-level" env:"LOG_FILE_LEVEL" choice:"debug" choice:"info" choice:"warn" choice:"error" description:"log level in the file; info by default, only together with --log-file"`
	StateDir     string `long:"state-dir" env:"STATE_DIR" description:"directory for traffic totals and verify files; default: $XDG_STATE_HOME/mongo-replicator or ~/.local/state/mongo-replicator"`
}

// runOptions are the options of running the replicator.
type runOptions struct {
	commonOptions
	StartTS   uint32 `long:"start-ts" env:"START_TS" default:"0" description:"unix seconds to start from, before the full dump started; only for the first run after a full load, ignored while there is a checkpoint"`
	BatchSize int    `long:"batch" env:"BATCH_SIZE" default:"1000" description:"maximum number of operations in one write batch"`
	// the flag replaces APPLY_DROP, does not add to it: go-flags resets the value from env on the first flag
	ApplyDrops []string `long:"apply-drop" env:"APPLY_DROP" env-delim:"," description:"allow the drop of source collection <db>.<collection>, once per run; the flag can be given several times and replaces APPLY_DROP, it does not add to it"`
	Progress   string   `long:"progress" env:"PROGRESS" default:"auto" choice:"auto" choice:"tty" choice:"plain" description:"tty: status panel, the console shows only warnings and errors; plain: log lines; auto: panel if stdout is a terminal and TERM is not dumb"`
	NoClear    bool     `long:"no-clear" env:"NO_CLEAR" description:"do not clear the screen before the status panel"`
}

// verifyOptions are the options of the verification (mongo-replicator verify). --since and --sample
// have no default: whether they are set (by a flag or env) is checked through IsSet, and a go-flags
// default sets IsSet too.
type verifyOptions struct {
	commonOptions
	Since         uint32  `long:"since" env:"VERIFY_SINCE" description:"unix seconds; check documents changed from this time on; required on the first run, ignored when a position file exists"`
	Rate          int     `long:"rate" env:"VERIFY_RATE" default:"200" description:"maximum number of document reads per second from the source"`
	Sample        float64 `long:"sample" env:"VERIFY_SAMPLE" description:"share of documents to check, above 0 and up to 1; below 1 some changes are never checked, which is not enough for the switch to the target; default: 1"`
	UntilCaughtUp bool    `long:"until-caught-up" env:"VERIFY_UNTIL_CAUGHT_UP" description:"finish when the verification has caught up with the checkpoint and all changes before that point are checked"`
	IDs           string  `long:"ids" description:"recheck the documents of a report file (*.defects.json or *.unverified.json) and exit"`
	SchemaOnly    bool    `long:"schema-only" description:"verify only the schema (collections, options, indexes, views) and exit"`
}

// verifyCmd is the first argument of the verification form.
const verifyCmd = "verify"

const maxDBNameLen = 63 // MongoDB: a database name is shorter than 64 bytes

// parseOpts parses the arguments and env of running the replicator. Any error means an exit with
// code 2 (except --help, main tells it apart).
func parseOpts(args []string) (runOptions, error) {
	var opts runOptions
	p := flags.NewParser(&opts, flags.HelpFlag|flags.PassDoubleDash)
	p.LongDescription = "Database replication through change streams. To verify the target: " + p.Name + " " + verifyCmd + " --help"
	rest, err := p.ParseArgs(args)
	if err != nil {
		return opts, err
	}
	if len(rest) > 0 {
		return opts, fmt.Errorf("unexpected argument %q: %s must be the first argument", rest[0], verifyCmd)
	}
	// err is already declared: := inside if would shadow it (govet shadow)
	err = checkCommon(&opts.commonOptions)
	if err != nil {
		return opts, err
	}
	// batchSize of the stream is int32 in the protocol
	if opts.BatchSize < 1 || opts.BatchSize > math.MaxInt32 {
		return opts, fmt.Errorf("--batch must be from 1 to %d, got %d", math.MaxInt32, opts.BatchSize)
	}
	drops, err := checkApplyDrops(opts.DB, opts.ApplyDrops)
	if err != nil {
		return opts, err
	}
	opts.ApplyDrops = drops
	return opts, nil
}

// parseVerifyOpts parses the arguments (without the leading verify) and env of the verification.
// Any error means an exit with code 2 (except --help).
func parseVerifyOpts(args []string) (verifyOptions, error) {
	var opts verifyOptions
	p := flags.NewParser(&opts, flags.HelpFlag|flags.PassDoubleDash)
	p.Usage = verifyCmd + " [OPTIONS]"
	p.LongDescription = "Compares the documents changed after --since and the database schema with the target. " +
		"Reads the replicator checkpoint, does not write to the target."
	rest, err := p.ParseArgs(args)
	if err != nil {
		return opts, err
	}
	if len(rest) > 0 {
		return opts, fmt.Errorf("unexpected argument %q", rest[0])
	}
	// err is already declared: := inside if would shadow it (govet shadow)
	err = checkCommon(&opts.commonOptions)
	if err != nil {
		return opts, err
	}
	given := func(name string) bool { return p.FindOptionByLongName(name).IsSet() }
	if given("since") && opts.Since == 0 {
		return opts, errors.New("--since must be greater than 0")
	}
	if opts.Rate < 1 {
		return opts, fmt.Errorf("--rate must be at least 1, got %d", opts.Rate)
	}
	switch {
	case !given("sample"):
		opts.Sample = 1
	case !(opts.Sample > 0 && opts.Sample <= 1): // NaN too
		return opts, fmt.Errorf("--sample must be above 0 and up to 1, got %v", opts.Sample)
	}
	if given("ids") && opts.IDs == "" {
		return opts, errors.New("--ids must not be empty")
	}
	var only string // --ids or --schema-only: the other mode options cannot be combined with them
	switch {
	case opts.IDs != "" && opts.SchemaOnly:
		return opts, errors.New("--ids and --schema-only are incompatible")
	case opts.IDs != "":
		only = "--ids"
	case opts.SchemaOnly:
		only = "--schema-only"
	}
	if only != "" {
		for _, o := range []struct {
			name  string
			given bool
		}{{"--since", given("since")}, {"--until-caught-up", opts.UntilCaughtUp}, {"--sample", given("sample")}} {
			if o.given {
				return opts, fmt.Errorf("%s is incompatible with %s", o.name, only)
			}
		}
	}
	return opts, nil
}

// checkCommon checks the common options and fills in the defaults of --dst-db and --log-file-level.
func checkCommon(opts *commonOptions) error {
	if opts.Src == "" || opts.Dst == "" {
		return errors.New("--src and --dst must not be empty")
	}
	// go-flags considers DB= from env a set option
	if opts.DB == "" {
		return errors.New("--db must not be empty")
	}
	if err := checkDBName("--db", opts.DB); err != nil {
		return err
	}
	if opts.DstDB == "" {
		opts.DstDB = opts.DB
	}
	if err := checkDBName("--dst-db", opts.DstDB); err != nil {
		return err
	}
	// choice rejects LOG_FILE_LEVEL=, so a non-empty level is set explicitly
	if opts.LogFileLevel != "" && opts.LogFile == "" {
		return errors.New("--log-file-level is set without --log-file")
	}
	if opts.LogFileLevel == "" {
		opts.LogFileLevel = "info"
	}
	return nil
}

// stateDir returns the directory of the state files and creates it: dir from --state-dir, and if it
// is empty, $XDG_STATE_HOME/mongo-replicator, otherwise ~/.local/state/mongo-replicator. A relative
// XDG_STATE_HOME is ignored, as the XDG Base Directory specification requires.
func stateDir(dir string) (string, error) {
	if dir == "" {
		if x := os.Getenv("XDG_STATE_HOME"); filepath.IsAbs(x) {
			dir = filepath.Join(x, "mongo-replicator")
		} else {
			home, err := os.UserHomeDir()
			if err != nil {
				return "", fmt.Errorf("--state-dir: default directory: %w", err)
			}
			dir = filepath.Join(home, ".local", "state", "mongo-replicator")
		}
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return "", fmt.Errorf("--state-dir: %w", err)
	}
	return dir, nil
}

// checkApplyDrops cleans the --apply-drop list (spaces around, empty elements from APPLY_DROP=) and
// checks that each element is <db>.<collection> of the source database.
func checkApplyDrops(db string, nss []string) ([]string, error) {
	var out []string
	for _, ns := range nss {
		ns = strings.TrimSpace(ns)
		if ns == "" {
			continue
		}
		nsDB, coll, ok := strings.Cut(ns, ".")
		if !ok || coll == "" {
			return nil, fmt.Errorf("--apply-drop %q: expected <database>.<collection>", ns)
		}
		if nsDB != db {
			return nil, fmt.Errorf("--apply-drop %q: database does not match --db %q", ns, db)
		}
		out = append(out, ns)
	}
	return out, nil
}

// checkDBName checks a database name against the MongoDB restrictions and forbids system databases.
// System databases are compared case-insensitively: the server will not create Admin on the target
// anyway (13297).
func checkDBName(opt, name string) error {
	if strings.ContainsAny(name, "/\\. \"$\x00") {
		return fmt.Errorf("%s %q: database name must not contain /\\. \"$ or NUL", opt, name)
	}
	if len(name) > maxDBNameLen {
		return fmt.Errorf("%s %q: database name is longer than %d bytes", opt, name, maxDBNameLen)
	}
	if slices.ContainsFunc(replicator.SystemDBs, func(s string) bool { return strings.EqualFold(s, name) }) {
		return fmt.Errorf("%s %q: system database is not replicated", opt, name)
	}
	return nil
}

func isHelp(err error) bool {
	var flagsErr *flags.Error
	return errors.As(err, &flagsErr) && errors.Is(flagsErr.Type, flags.ErrHelp)
}

// The --progress modes after auto is resolved.
const (
	progressTTY   = "tty"   // status panel, the console shows only WARN and higher
	progressPlain = "plain" // line-by-line log
)

// progressMode resolves --progress: auto means the panel only if stdout is a terminal that supports
// control sequences.
func progressMode(opt string, stdoutTTY bool, termEnv string) string {
	if opt != "auto" {
		return opt
	}
	if stdoutTTY && termEnv != "dumb" {
		return progressTTY
	}
	return progressPlain
}

// clearBeforePanel reports whether to clear the screen before the panel: only in the panel mode
// (mode is after progressMode) and without --no-clear.
func clearBeforePanel(mode string, noClear bool) bool {
	return mode == progressTTY && !noClear
}
