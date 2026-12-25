package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// clearEnv removes the env of the options: SRC_URI/DST_URI are set in the app container.
func clearEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{"SRC_URI", "DST_URI", "START_TS", "BATCH_SIZE", "DB", "DST_DB", "APPLY_DROP",
		"LOG_LEVEL", "LOG_FILE", "LOG_FILE_LEVEL", "PROGRESS", "NO_CLEAR", "STATE_DIR",
		"VERIFY_SINCE", "VERIFY_RATE", "VERIFY_SAMPLE", "VERIFY_UNTIL_CAUGHT_UP"} {
		t.Setenv(k, "") // restores the original value after the test
		require.NoError(t, os.Unsetenv(k))
	}
}

// setEnv sets the env of a table case; the values are restored after the test.
func setEnv(t *testing.T, env map[string]string) {
	t.Helper()
	for k, v := range env {
		t.Setenv(k, v)
	}
}

func TestParseOptsEnv(t *testing.T) {
	clearEnv(t)
	t.Setenv("SRC_URI", "mongodb://src")
	t.Setenv("DST_URI", "mongodb://dst")
	t.Setenv("START_TS", "1791900000")
	t.Setenv("BATCH_SIZE", "50")
	t.Setenv("DB", "marketplace")
	t.Setenv("LOG_LEVEL", "debug")
	t.Setenv("LOG_FILE", "/var/log/repl.log")
	t.Setenv("LOG_FILE_LEVEL", "warn")
	t.Setenv("PROGRESS", "plain")
	t.Setenv("STATE_DIR", "/var/lib/repl")

	opts, err := parseOpts(nil)

	require.NoError(t, err)
	assert.Equal(t, runOptions{
		commonOptions: commonOptions{Src: "mongodb://src", Dst: "mongodb://dst", DB: "marketplace", DstDB: "marketplace",
			LogLevel: "debug", LogFile: "/var/log/repl.log", LogFileLevel: "warn", StateDir: "/var/lib/repl"},
		StartTS: 1791900000, BatchSize: 50, Progress: "plain",
	}, opts)
}

func TestStateDir(t *testing.T) {
	t.Chdir(t.TempDir()) // a relative XDG_STATE_HOME is checked in a clean working directory
	home, xdg := t.TempDir(), t.TempDir()
	for _, tc := range []struct {
		name, opt, xdg, want string
	}{
		{"set", filepath.Join(xdg, "a", "b"), "", filepath.Join(xdg, "a", "b")},
		{"absolute XDG_STATE_HOME", "", xdg, filepath.Join(xdg, "mongo-replicator")},
		{"relative XDG_STATE_HOME is ignored", "", "rel/state", filepath.Join(home, ".local", "state", "mongo-replicator")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", home)
			t.Setenv("XDG_STATE_HOME", tc.xdg)

			got, err := stateDir(tc.opt)

			require.NoError(t, err)
			assert.Equal(t, tc.want, got, "state directory")
			assert.DirExists(t, got, "directory is created")
		})
	}
	_, err := os.Stat("rel")
	assert.ErrorIs(t, err, os.ErrNotExist, "relative XDG_STATE_HOME is not created")
}

func TestStateDirNoXDG(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_STATE_HOME", "")
	require.NoError(t, os.Unsetenv("XDG_STATE_HOME"))

	got, err := stateDir("")

	require.NoError(t, err)
	assert.Equal(t, filepath.Join(home, ".local", "state", "mongo-replicator"), got, "default directory is in HOME")
	assert.DirExists(t, got, "directory is created")
}

// The path is taken by a file: the directory cannot be created, main exits with code 2 before the
// connection.
func TestStateDirIsFile(t *testing.T) {
	for _, c := range []struct{ name, sub string }{
		{"path is a file", ""},
		{"parent is a file", "sub"},
	} {
		t.Run(c.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "state")
			require.NoError(t, os.WriteFile(file, nil, 0o600))

			_, err := stateDir(filepath.Join(file, c.sub))

			require.ErrorContains(t, err, "--state-dir")
		})
	}
}

func TestParseOptsDefaults(t *testing.T) {
	clearEnv(t)

	opts, err := parseOpts([]string{"--src", "mongodb://src", "--dst", "mongodb://dst", "--db", "marketplace"})

	require.NoError(t, err)
	assert.Equal(t, runOptions{
		commonOptions: commonOptions{Src: "mongodb://src", Dst: "mongodb://dst", DB: "marketplace", DstDB: "marketplace",
			LogLevel: "info", LogFileLevel: "info"},
		BatchSize: 1000, Progress: "auto",
	}, opts)
}

func TestParseOptsFlagsOverrideEnv(t *testing.T) {
	clearEnv(t)
	t.Setenv("SRC_URI", "mongodb://src-env")
	t.Setenv("DST_URI", "mongodb://dst-env")
	t.Setenv("START_TS", "1")
	t.Setenv("BATCH_SIZE", "50")
	t.Setenv("DB", "env")
	t.Setenv("LOG_LEVEL", "warn")
	t.Setenv("LOG_FILE", "env.log")
	t.Setenv("LOG_FILE_LEVEL", "error")
	t.Setenv("PROGRESS", "plain")

	opts, err := parseOpts([]string{"--src", "mongodb://src-flag", "--start-ts=2", "--batch", "7", "--db", "flag",
		"--log-level", "debug", "--log-file", "flag.log", "--log-file-level", "info", "--progress", "tty"})

	require.NoError(t, err)
	assert.Equal(t, runOptions{
		commonOptions: commonOptions{Src: "mongodb://src-flag", Dst: "mongodb://dst-env", DB: "flag", DstDB: "flag",
			LogLevel: "debug", LogFile: "flag.log", LogFileLevel: "info"},
		StartTS: 2, BatchSize: 7, Progress: "tty",
	}, opts)
}

func TestParseOptsProgress(t *testing.T) {
	base := []string{"--src", "s", "--dst", "d", "--db", "db"}
	for _, c := range []struct {
		name string
		env  map[string]string
		args []string
		want string
	}{
		{"flag auto", nil, []string{"--progress", "auto"}, "auto"},
		{"flag tty", nil, []string{"--progress", "tty"}, "tty"},
		{"flag plain", nil, []string{"--progress", "plain"}, "plain"},
		{"PROGRESS auto", map[string]string{"PROGRESS": "auto"}, nil, "auto"},
		{"PROGRESS tty", map[string]string{"PROGRESS": "tty"}, nil, "tty"},
		{"PROGRESS plain", map[string]string{"PROGRESS": "plain"}, nil, "plain"},
	} {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)
			setEnv(t, c.env)

			opts, err := parseOpts(append(base, c.args...))

			require.NoError(t, err)
			assert.Equal(t, c.want, opts.Progress, "progress mode")
		})
	}
}

func TestParseOptsProgressErrors(t *testing.T) {
	base := []string{"--src", "s", "--dst", "d", "--db", "db"}
	for _, c := range []struct {
		name string
		env  map[string]string
		args []string
	}{
		{"invalid flag", nil, []string{"--progress", "fancy"}},
		{"invalid env", map[string]string{"PROGRESS": "TTY"}, nil},
		{"empty flag", nil, []string{"--progress="}},
		{"empty PROGRESS", map[string]string{"PROGRESS": ""}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)
			setEnv(t, c.env)

			_, err := parseOpts(append(base, c.args...))

			require.Error(t, err)
			assert.False(t, isHelp(err), "error is not --help")
			assert.Contains(t, err.Error(), "progress")
		})
	}
}

func TestProgressMode(t *testing.T) {
	cases := []struct {
		opt  string
		tty  bool
		term string
		want string
	}{
		{"auto", true, "xterm-256color", progressTTY},
		{"auto", true, "dumb", progressPlain},
		{"auto", false, "xterm-256color", progressPlain},
		{"auto", true, "", progressTTY},
		{"tty", false, "dumb", progressTTY},
		{"plain", true, "xterm", progressPlain},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, progressMode(c.opt, c.tty, c.term), "%+v", c)
	}
}

func TestParseOptsNoClear(t *testing.T) {
	base := []string{"--src", "s", "--dst", "d", "--db", "db"}
	for _, c := range []struct {
		name string
		env  map[string]string
		args []string
		want bool
	}{
		{"not set", nil, nil, false},
		{"flag", nil, []string{"--no-clear"}, true},
		{"NO_CLEAR=true", map[string]string{"NO_CLEAR": "true"}, nil, true},
		{"NO_CLEAR=false", map[string]string{"NO_CLEAR": "false"}, nil, false},
		{"empty NO_CLEAR means on", map[string]string{"NO_CLEAR": ""}, nil, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)
			setEnv(t, c.env)

			opts, err := parseOpts(append(base, c.args...))

			require.NoError(t, err)
			assert.Equal(t, c.want, opts.NoClear, "do not clear the screen")
		})
	}
}

func TestParseOptsNoClearInvalid(t *testing.T) {
	clearEnv(t)
	t.Setenv("NO_CLEAR", "yes")

	_, err := parseOpts([]string{"--src", "s", "--dst", "d", "--db", "db"})

	require.ErrorContains(t, err, "--no-clear", "NO_CLEAR=yes")
	assert.False(t, isHelp(err), "error is not --help")
}

func TestClearBeforePanel(t *testing.T) {
	cases := []struct {
		mode    string
		noClear bool
		want    bool
	}{
		{progressTTY, false, true},
		{progressTTY, true, false},
		{progressPlain, false, false},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, clearBeforePanel(c.mode, c.noClear), "%+v", c)
	}
}

func TestParseOptsLog(t *testing.T) {
	base := []string{"--src", "s", "--dst", "d", "--db", "db"}
	cases := []struct {
		name                         string
		env                          map[string]string
		args                         []string
		level, logFile, logFileLevel string
	}{
		{"not set", nil, nil, "info", "", "info"},
		{"empty LOG_FILE means no file", map[string]string{"LOG_FILE": ""}, nil, "info", "", "info"},
		{"file without a level means info", nil, []string{"--log-file", "r.log"}, "info", "r.log", "info"},
		{"LOG_FILE and LOG_FILE_LEVEL", map[string]string{"LOG_FILE": "r.log", "LOG_FILE_LEVEL": "debug"}, nil, "info", "r.log", "debug"},
		{"LOG_FILE_LEVEL with --log-file", map[string]string{"LOG_FILE_LEVEL": "warn"}, []string{"--log-file", "r.log"}, "info", "r.log", "warn"},
		{"flag overrides LOG_LEVEL", map[string]string{"LOG_LEVEL": "error"}, []string{"--log-level", "warn"}, "warn", "", "info"},
		{"level debug", nil, []string{"--log-level", "debug", "--log-file", "r.log", "--log-file-level", "debug"}, "debug", "r.log", "debug"},
		{"level info", nil, []string{"--log-level", "info", "--log-file", "r.log", "--log-file-level", "info"}, "info", "r.log", "info"},
		{"level warn", nil, []string{"--log-level", "warn", "--log-file", "r.log", "--log-file-level", "warn"}, "warn", "r.log", "warn"},
		{"level error", nil, []string{"--log-level", "error", "--log-file", "r.log", "--log-file-level", "error"}, "error", "r.log", "error"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)
			setEnv(t, c.env)

			opts, err := parseOpts(append(base, c.args...))

			require.NoError(t, err)
			assert.Equal(t, c.level, opts.LogLevel, "console level")
			assert.Equal(t, c.logFile, opts.LogFile, "log file")
			assert.Equal(t, c.logFileLevel, opts.LogFileLevel, "file level")
		})
	}
}

func TestParseOptsLogErrors(t *testing.T) {
	base := []string{"--src", "s", "--dst", "d", "--db", "db"}
	cases := []struct {
		name string
		env  map[string]string
		args []string
		want string // substring of the error
	}{
		{"--dbg", nil, []string{"--dbg"}, "unknown flag `dbg'"},
		{"empty LOG_LEVEL", map[string]string{"LOG_LEVEL": ""}, nil, "log-level"},
		{"empty LOG_FILE_LEVEL", map[string]string{"LOG_FILE": "r.log", "LOG_FILE_LEVEL": ""}, nil, "log-file-level"},
		{"--log-file-level without --log-file", nil, []string{"--log-file-level", "debug"}, "--log-file-level is set without --log-file"},
		{"LOG_FILE_LEVEL without LOG_FILE", map[string]string{"LOG_FILE_LEVEL": "debug"}, nil, "--log-file-level is set without --log-file"},
		{"LOG_FILE_LEVEL with an empty LOG_FILE", map[string]string{"LOG_FILE": "", "LOG_FILE_LEVEL": "info"}, nil, "--log-file-level is set without --log-file"},
		// ParseLevel would accept "1" and "INFO", choice rejects them
		{"--log-level 1", nil, []string{"--log-level", "1"}, "Invalid value `1'"},
		{"--log-level INFO", nil, []string{"--log-level", "INFO"}, "Invalid value `INFO'"},
		{"--log-level trace", nil, []string{"--log-level", "trace"}, "Invalid value `trace'"},
		{"--log-level verbose", nil, []string{"--log-level", "verbose"}, "Invalid value `verbose'"},
		{"LOG_LEVEL 1", map[string]string{"LOG_LEVEL": "1"}, nil, "Invalid value `1'"},
		{"LOG_LEVEL INFO", map[string]string{"LOG_LEVEL": "INFO"}, nil, "Invalid value `INFO'"},
		{"LOG_LEVEL trace", map[string]string{"LOG_LEVEL": "trace"}, nil, "Invalid value `trace'"},
		{"LOG_LEVEL verbose", map[string]string{"LOG_LEVEL": "verbose"}, nil, "Invalid value `verbose'"},
		{"--log-file-level 1", nil, []string{"--log-file", "r.log", "--log-file-level", "1"}, "Invalid value `1'"},
		{"--log-file-level INFO", nil, []string{"--log-file", "r.log", "--log-file-level", "INFO"}, "Invalid value `INFO'"},
		{"--log-file-level trace", nil, []string{"--log-file", "r.log", "--log-file-level", "trace"}, "Invalid value `trace'"},
		{"--log-file-level verbose", nil, []string{"--log-file", "r.log", "--log-file-level", "verbose"}, "Invalid value `verbose'"},
		{"LOG_FILE_LEVEL 1", map[string]string{"LOG_FILE": "r.log", "LOG_FILE_LEVEL": "1"}, nil, "Invalid value `1'"},
		{"LOG_FILE_LEVEL INFO", map[string]string{"LOG_FILE": "r.log", "LOG_FILE_LEVEL": "INFO"}, nil, "Invalid value `INFO'"},
		{"LOG_FILE_LEVEL trace", map[string]string{"LOG_FILE": "r.log", "LOG_FILE_LEVEL": "trace"}, nil, "Invalid value `trace'"},
		{"LOG_FILE_LEVEL verbose", map[string]string{"LOG_FILE": "r.log", "LOG_FILE_LEVEL": "verbose"}, nil, "Invalid value `verbose'"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)
			setEnv(t, c.env)

			_, err := parseOpts(append(base, c.args...))

			require.Error(t, err)
			assert.False(t, isHelp(err), "error is not --help")
			assert.Contains(t, err.Error(), c.want)
		})
	}
}

func TestParseOptsDB(t *testing.T) {
	base := []string{"--src", "s", "--dst", "d"}
	cases := []struct {
		name string
		env  map[string]string
		args []string
		db   string
	}{
		{"--db", nil, []string{"--db", "marketplace"}, "marketplace"},
		{"DB from env", map[string]string{"DB": "marketplace"}, nil, "marketplace"},
		{"flag overrides env", map[string]string{"DB": "env"}, []string{"--db", "flag"}, "flag"},
		{"name of exactly 63 bytes", nil, []string{"--db", strings.Repeat("a", 63)}, strings.Repeat("a", 63)},
		{"_replicator is an ordinary name", nil, []string{"--db", "_replicator"}, "_replicator"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)
			setEnv(t, c.env)

			opts, err := parseOpts(append(base, c.args...))

			require.NoError(t, err)
			assert.Equal(t, c.db, opts.DB, "source database")
		})
	}
}

func TestParseOptsDstDB(t *testing.T) {
	base := []string{"--src", "s", "--dst", "d", "--db", "marketplace"}
	cases := []struct {
		name  string
		env   map[string]string
		args  []string
		dstDB string
	}{
		{"not set means the same as --db", nil, nil, "marketplace"},
		{"empty DST_DB means the same as --db", map[string]string{"DST_DB": ""}, nil, "marketplace"},
		{"--dst-db", nil, []string{"--dst-db", "marketplace_v2"}, "marketplace_v2"},
		{"DST_DB from env", map[string]string{"DST_DB": "marketplace_v2"}, nil, "marketplace_v2"},
		{"flag overrides env", map[string]string{"DST_DB": "env"}, []string{"--dst-db", "flag"}, "flag"},
		{"_replicator is an ordinary name", nil, []string{"--dst-db", "_replicator"}, "_replicator"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)
			setEnv(t, c.env)

			opts, err := parseOpts(append(base, c.args...))

			require.NoError(t, err)
			assert.Equal(t, "marketplace", opts.DB, "source database")
			assert.Equal(t, c.dstDB, opts.DstDB, "target database")
		})
	}
}

func TestParseOptsApplyDrop(t *testing.T) {
	base := []string{"--src", "s", "--dst", "d", "--db", "db"}
	cases := []struct {
		name  string
		env   map[string]string
		args  []string
		drops []string
	}{
		{"not set", nil, nil, nil},
		{"flags", nil, []string{"--apply-drop", "db.a", "--apply-drop", "db.b"}, []string{"db.a", "db.b"}},
		{"APPLY_DROP", map[string]string{"APPLY_DROP": "db.a,db.b"}, nil, []string{"db.a", "db.b"}},
		{"empty APPLY_DROP", map[string]string{"APPLY_DROP": ""}, nil, nil},
		{"spaces and empty items", map[string]string{"APPLY_DROP": "db.a, db.b,, "}, nil, []string{"db.a", "db.b"}},
		{"flag replaces env", map[string]string{"APPLY_DROP": "db.a,db.b"}, []string{"--apply-drop", "db.c"}, []string{"db.c"}},
		{"dot in the collection name", nil, []string{"--apply-drop", "db.a.b"}, []string{"db.a.b"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)
			setEnv(t, c.env)

			opts, err := parseOpts(append(base, c.args...))

			require.NoError(t, err)
			assert.Equal(t, c.drops, opts.ApplyDrops, "--apply-drop collections")
		})
	}
}

func TestParseOptsApplyDropErrors(t *testing.T) {
	cases := []struct{ name, ns, want string }{
		{"another database", "other.a", "database does not match --db"},
		{"without a collection", "db.", "expected <database>.<collection>"},
		{"without a dot", "db", "expected <database>.<collection>"},
		{"target database", "db_v2.a", "database does not match --db"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)

			_, err := parseOpts([]string{"--src", "s", "--dst", "d", "--db", "db", "--dst-db", "db_v2", "--apply-drop", c.ns})

			require.Error(t, err)
			assert.Contains(t, err.Error(), "--apply-drop")
			assert.Contains(t, err.Error(), c.want)
		})
	}
}

func TestParseOptsErrors(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		args []string
		want string // substring of the error: the case fails for its own reason
	}{
		{"no --src", nil, []string{"--dst", "mongodb://dst", "--db", "x"}, "--src"},
		{"no --dst", nil, []string{"--src", "mongodb://src", "--db", "x"}, "--dst"},
		{"neither is set", nil, []string{"--db", "x"}, "--src"},
		{"empty SRC_URI", map[string]string{"SRC_URI": ""}, []string{"--dst", "mongodb://dst", "--db", "x"}, "--src"},
		{"--batch 0", nil, []string{"--src", "s", "--dst", "d", "--db", "x", "--batch", "0"}, "--batch must be"},
		{"BATCH_SIZE<0", map[string]string{"BATCH_SIZE": "-5"}, []string{"--src", "s", "--dst", "d", "--db", "x"}, "--batch must be"},
		{"--batch larger than int32", nil, []string{"--src", "s", "--dst", "d", "--db", "x", "--batch", "3000000000"}, "--batch must be"},
		{"negative --start-ts", nil, []string{"--src", "s", "--dst", "d", "--db", "x", "--start-ts=-1"}, "--start-ts"},
		{"non-numeric --start-ts", nil, []string{"--src", "s", "--dst", "d", "--db", "x", "--start-ts", "abc"}, "--start-ts"},
		{"single dash", nil, []string{"-src", "s", "-dst", "d", "--db", "x"}, "unknown flag"},
		{"unknown flag", nil, []string{"--src", "s", "--dst", "d", "--db", "x", "--foo"}, "unknown flag `foo'"},
		{"no --db", nil, []string{"--src", "s", "--dst", "d"}, "--db"},
		{"empty DB", map[string]string{"DB": ""}, []string{"--src", "s", "--dst", "d"}, "--db must not be empty"},
		{"empty --db", nil, []string{"--src", "s", "--dst", "d", "--db", ""}, "--db must not be empty"},
		{"--all-dbs", nil, []string{"--src", "s", "--dst", "d", "--db", "x", "--all-dbs"}, "unknown flag `all-dbs'"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)
			setEnv(t, c.env)

			_, err := parseOpts(c.args)

			require.Error(t, err)
			assert.False(t, isHelp(err), "error is not --help")
			assert.Contains(t, err.Error(), c.want)
		})
	}
}

// badDBNames are invalid database names for --db and --dst-db and a substring of the error.
var badDBNames = []struct{ name, db, want string }{
	{"dot", "a.b", "must not contain"},
	{"slash", "a/b", "must not contain"},
	{"space", "a b", "must not contain"},
	{"dollar", "a$b", "must not contain"},
	{"quote", `a"b`, "must not contain"},
	{"backslash", `a\b`, "must not contain"},
	{"NUL", "a\x00b", "must not contain"},
	{"64 bytes", strings.Repeat("a", 64), "longer than 63 bytes"},
	{"65 bytes", strings.Repeat("a", 65), "longer than 63 bytes"},
	{"admin", "admin", "system database"},
	{"config", "config", "system database"},
	{"local", "local", "system database"},
	{"Admin", "Admin", "system database"},
	{"LOCAL", "LOCAL", "system database"},
}

func TestParseOptsDBName(t *testing.T) {
	for _, c := range badDBNames {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)

			_, err := parseOpts([]string{"--src", "s", "--dst", "d", "--db", c.db})

			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
			assert.Contains(t, err.Error(), "--db ")
		})
	}
}

func TestParseOptsDstDBName(t *testing.T) {
	for _, c := range badDBNames {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)

			_, err := parseOpts([]string{"--src", "s", "--dst", "d", "--db", "x", "--dst-db", c.db})

			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
			assert.Contains(t, err.Error(), "--dst-db ")
		})
	}
}

func TestParseOptsHelp(t *testing.T) {
	clearEnv(t)

	_, err := parseOpts([]string{"--help"})

	require.Error(t, err)
	assert.True(t, isHelp(err), "error is --help")
	assert.Contains(t, err.Error(), "SRC_URI")
	assert.Contains(t, err.Error(), "DST_URI")
	assert.Contains(t, err.Error(), "the program asks for one") // description of --src/--dst: the password is asked for in the terminal
	assert.Contains(t, err.Error(), "--start-ts")
	assert.Contains(t, err.Error(), "--db")
	assert.Contains(t, err.Error(), "--dst-db")
	assert.Contains(t, err.Error(), "DST_DB")
	assert.Contains(t, err.Error(), "--apply-drop")
	assert.Contains(t, err.Error(), "APPLY_DROP")
	assert.NotContains(t, err.Error(), "--all-dbs")
	assert.Contains(t, err.Error(), "--log-level")
	assert.Contains(t, err.Error(), "LOG_FILE_LEVEL")
	assert.Contains(t, err.Error(), "--no-clear")
	assert.Contains(t, err.Error(), "NO_CLEAR")
	assert.NotContains(t, err.Error(), "--dbg")
	assert.Contains(t, err.Error(), "verify --help") // where to find the help of the verification
	assert.NotContains(t, err.Error(), "--since")
	assert.NotContains(t, err.Error(), "--schema-only")
}

// A positional argument of the run form is an error: verify is recognized only as the first argument.
func TestParseOptsPositional(t *testing.T) {
	base := []string{"--src", "s", "--dst", "d", "--db", "db"}
	for _, c := range []struct {
		name string
		args []string
	}{
		{"after an option value", []string{"--log-level", "debug", "verify"}},
		{"after --", []string{"--", "verify"}},
		{"any", []string{"extra"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)

			_, err := parseOpts(append(base, c.args...))

			require.Error(t, err)
			assert.False(t, isHelp(err), "error is not --help")
			assert.Contains(t, err.Error(), "verify must be the first argument")
		})
	}
}

func TestParseVerifyOptsDefaults(t *testing.T) {
	clearEnv(t)

	opts, err := parseVerifyOpts([]string{"--src", "mongodb://src", "--dst", "mongodb://dst", "--db", "marketplace"})

	require.NoError(t, err)
	assert.Equal(t, verifyOptions{
		commonOptions: commonOptions{Src: "mongodb://src", Dst: "mongodb://dst", DB: "marketplace", DstDB: "marketplace",
			LogLevel: "info", LogFileLevel: "info"},
		Rate: 200, Sample: 1,
	}, opts)
}

func TestParseVerifyOptsEnv(t *testing.T) {
	clearEnv(t)
	t.Setenv("SRC_URI", "mongodb://src")
	t.Setenv("DST_URI", "mongodb://dst")
	t.Setenv("DB", "marketplace")
	t.Setenv("DST_DB", "marketplace_v2")
	t.Setenv("LOG_LEVEL", "debug")
	t.Setenv("LOG_FILE", "/var/log/verify.log")
	t.Setenv("LOG_FILE_LEVEL", "warn")
	t.Setenv("STATE_DIR", "/var/lib/repl")
	t.Setenv("VERIFY_SINCE", "1791900000")
	t.Setenv("VERIFY_RATE", "50")
	t.Setenv("VERIFY_SAMPLE", "0.1")
	t.Setenv("VERIFY_UNTIL_CAUGHT_UP", "true")

	opts, err := parseVerifyOpts(nil)

	require.NoError(t, err)
	assert.Equal(t, verifyOptions{
		commonOptions: commonOptions{Src: "mongodb://src", Dst: "mongodb://dst", DB: "marketplace", DstDB: "marketplace_v2",
			LogLevel: "debug", LogFile: "/var/log/verify.log", LogFileLevel: "warn", StateDir: "/var/lib/repl"},
		Since: 1791900000, Rate: 50, Sample: 0.1, UntilCaughtUp: true,
	}, opts)
}

func TestParseVerifyOptsFlagsOverrideEnv(t *testing.T) {
	clearEnv(t)
	t.Setenv("VERIFY_SINCE", "1")
	t.Setenv("VERIFY_RATE", "50")
	t.Setenv("VERIFY_SAMPLE", "0.1")

	opts, err := parseVerifyOpts([]string{"--src", "s", "--dst", "d", "--db", "db",
		"--since", "1791900000", "--rate", "1", "--sample", "1", "--until-caught-up"})

	require.NoError(t, err)
	assert.Equal(t, verifyOptions{
		commonOptions: commonOptions{Src: "s", Dst: "d", DB: "db", DstDB: "db", LogLevel: "info", LogFileLevel: "info"},
		Since:         1791900000, Rate: 1, Sample: 1, UntilCaughtUp: true,
	}, opts)
}

func TestParseVerifyOptsIDs(t *testing.T) {
	clearEnv(t)

	opts, err := parseVerifyOpts([]string{"--src", "s", "--dst", "d", "--db", "db", "--ids", "/tmp/db.defects.json"})

	require.NoError(t, err)
	assert.Equal(t, "/tmp/db.defects.json", opts.IDs, "key file")
	assert.False(t, opts.SchemaOnly, "schema only")
}

func TestParseVerifyOptsSchemaOnly(t *testing.T) {
	clearEnv(t)

	opts, err := parseVerifyOpts([]string{"--src", "s", "--dst", "d", "--db", "db", "--schema-only"})

	require.NoError(t, err)
	assert.True(t, opts.SchemaOnly, "schema only")
	assert.Empty(t, opts.IDs, "key file")
}

func TestParseVerifyOptsErrors(t *testing.T) {
	base := []string{"--src", "s", "--dst", "d", "--db", "db"}
	for _, c := range []struct {
		name string
		env  map[string]string
		args []string
		want string // substring of the error: the case fails for its own reason
	}{
		{"--rate 0", nil, []string{"--rate", "0"}, "--rate must be at least 1"},
		{"VERIFY_RATE<0", map[string]string{"VERIFY_RATE": "-1"}, nil, "--rate must be at least 1"},
		{"--sample 0", nil, []string{"--sample", "0"}, "--sample must be above 0 and up to 1"},
		{"--sample greater than 1", nil, []string{"--sample", "1.5"}, "--sample must be above 0 and up to 1"},
		{"--sample NaN", nil, []string{"--sample", "NaN"}, "--sample must be above 0 and up to 1"},
		{"negative VERIFY_SAMPLE", map[string]string{"VERIFY_SAMPLE": "-0.5"}, nil, "--sample must be above 0 and up to 1"},
		{"--since 0", nil, []string{"--since", "0"}, "--since must be greater than 0"},
		{"empty --ids", nil, []string{"--ids", ""}, "--ids must not be empty"},
		{"--ids and --schema-only", nil, []string{"--ids", "f.json", "--schema-only"}, "--ids and --schema-only are incompatible"},
		{"--since with --ids", nil, []string{"--ids", "f.json", "--since", "1"}, "--since is incompatible with --ids"},
		{"VERIFY_SINCE with --ids", map[string]string{"VERIFY_SINCE": "1"}, []string{"--ids", "f.json"}, "--since is incompatible with --ids"},
		{"--until-caught-up with --ids", nil, []string{"--ids", "f.json", "--until-caught-up"}, "--until-caught-up is incompatible with --ids"},
		{"--sample with --ids", nil, []string{"--ids", "f.json", "--sample", "1"}, "--sample is incompatible with --ids"},
		{"--since with --schema-only", nil, []string{"--schema-only", "--since", "1"}, "--since is incompatible with --schema-only"},
		{"--until-caught-up with --schema-only", nil, []string{"--schema-only", "--until-caught-up"}, "--until-caught-up is incompatible with --schema-only"},
		{"VERIFY_SAMPLE with --schema-only", map[string]string{"VERIFY_SAMPLE": "0.5"}, []string{"--schema-only"}, "--sample is incompatible with --schema-only"},
		{"--start-ts", nil, []string{"--start-ts", "1"}, "unknown flag `start-ts'"},
		{"--apply-drop", nil, []string{"--apply-drop", "db.a"}, "unknown flag `apply-drop'"},
		{"--progress", nil, []string{"--progress", "plain"}, "unknown flag `progress'"},
		{"positional argument", nil, []string{"extra"}, "unexpected argument \"extra\""},
		{"no --db", nil, []string{"--db", ""}, "--db must not be empty"},
		{"system database in --dst-db", nil, []string{"--dst-db", "admin"}, "system database"},
		{"--log-file-level without --log-file", nil, []string{"--log-file-level", "debug"}, "--log-file-level is set without --log-file"},
	} {
		t.Run(c.name, func(t *testing.T) {
			clearEnv(t)
			setEnv(t, c.env)

			_, err := parseVerifyOpts(append(base, c.args...))

			require.Error(t, err)
			assert.False(t, isHelp(err), "error is not --help")
			assert.Contains(t, err.Error(), c.want)
		})
	}
}

// VERIFY_UNTIL_CAUGHT_UP=false and empty env of the verification options do not set an option: no
// conflict with --ids.
func TestParseVerifyOptsIDsEnvNotGiven(t *testing.T) {
	clearEnv(t)
	t.Setenv("VERIFY_UNTIL_CAUGHT_UP", "false")

	opts, err := parseVerifyOpts([]string{"--src", "s", "--dst", "d", "--db", "db", "--ids", "f.json"})

	require.NoError(t, err)
	assert.False(t, opts.UntilCaughtUp, "until caught up")
}

// The verification form has its own help: the verification options without the run options.
func TestParseVerifyOptsHelp(t *testing.T) {
	clearEnv(t)

	_, err := parseVerifyOpts([]string{"--help"})

	require.Error(t, err)
	assert.True(t, isHelp(err), "error is --help")
	assert.Contains(t, err.Error(), "verify [OPTIONS]")
	assert.Contains(t, err.Error(), "SRC_URI")
	assert.Contains(t, err.Error(), "--dst-db")
	assert.Contains(t, err.Error(), "--state-dir")
	assert.Contains(t, err.Error(), "--since")
	assert.Contains(t, err.Error(), "VERIFY_SINCE")
	assert.Contains(t, err.Error(), "--rate")
	assert.Contains(t, err.Error(), "--sample")
	assert.Contains(t, err.Error(), "--until-caught-up")
	assert.Contains(t, err.Error(), "--ids")
	assert.Contains(t, err.Error(), "--schema-only")
	assert.NotContains(t, err.Error(), "--start-ts")
	assert.NotContains(t, err.Error(), "--apply-drop")
	assert.NotContains(t, err.Error(), "--progress")
	assert.NotContains(t, err.Error(), "--no-clear")
}
