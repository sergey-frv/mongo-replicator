package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// restoreLogger restores log.Logger after the test: setupLog replaces it
func restoreLogger(t *testing.T) {
	t.Helper()
	saved := log.Logger
	t.Cleanup(func() { log.Logger = saved })
}

// jsonLines parses the output of the JSON writer line by line
func jsonLines(t *testing.T, s string) []map[string]any {
	t.Helper()
	res := make([]map[string]any, 0, strings.Count(s, "\n"))
	for line := range strings.Lines(s) {
		var m map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &m), "line is not JSON: %q", line)
		res = append(res, m)
	}
	return res
}

// messages are the values of the field m by JSON lines
func messages(t *testing.T, s string) []string {
	t.Helper()
	lines := jsonLines(t, s)
	res := make([]string, 0, len(lines))
	for _, m := range lines {
		res = append(res, m["m"].(string))
	}
	return res
}

// ansi is the color escape sequences of ConsoleWriter
var ansi = regexp.MustCompile(`\x1b\[[0-9;]*m`)

func TestNewLoggerConsoleText(t *testing.T) {
	var cons bytes.Buffer
	l := newLogger(&cons, true, zerolog.InfoLevel, nil, zerolog.InfoLevel)

	l.Info().Str("k", "v").Msg("hello")
	l.Error().Err(errors.New("it broke")).Msg("error")
	out := ansi.ReplaceAllString(cons.String(), "")

	assert.Contains(t, out, "INF")
	assert.Contains(t, out, "hello")
	assert.Contains(t, out, "k=v")
	assert.Contains(t, out, "ERR")
	assert.Contains(t, out, `e="it broke"`)
	// if the field names are out of sync with ConsoleWriter, the standard fields (level, time, message) show up as key=value
	for _, f := range []string{"m=", "l=", "t="} {
		assert.NotContains(t, out, f)
	}
	assert.False(t, json.Valid([]byte(strings.SplitN(out, "\n", 2)[0])), "text is expected in a terminal")
}

func TestNewLoggerConsoleJSON(t *testing.T) {
	var cons bytes.Buffer
	l := newLogger(&cons, false, zerolog.InfoLevel, nil, zerolog.InfoLevel)

	l.Info().Msg("hello")
	l.Error().Err(errors.New("it broke")).Msg("error")
	lines := jsonLines(t, cons.String())

	require.Len(t, lines, 2)
	assert.Equal(t, "hello", lines[0]["m"])
	assert.Equal(t, "info", lines[0]["l"])
	assert.NotEmpty(t, lines[0]["t"])
	assert.Equal(t, "error", lines[1]["l"])
	assert.Equal(t, "it broke", lines[1]["e"])
}

func TestNewLoggerFileJSON(t *testing.T) {
	var cons, file bytes.Buffer
	l := newLogger(&cons, true, zerolog.InfoLevel, &file, zerolog.InfoLevel)

	l.Info().Msg("hello")
	l.Warn().Err(errors.New("it broke")).Msg("error")
	lines := jsonLines(t, file.String())

	require.Len(t, lines, 2)
	assert.Equal(t, "hello", lines[0]["m"])
	assert.Equal(t, "info", lines[0]["l"])
	assert.NotEmpty(t, lines[0]["t"])
	assert.Equal(t, "warn", lines[1]["l"])
	assert.Equal(t, "it broke", lines[1]["e"])
	assert.Contains(t, cons.String(), "hello")
}

func TestNewLoggerLevels(t *testing.T) {
	type want struct{ cons, file []string }
	cases := []struct {
		name            string
		consLvl, fileLv zerolog.Level
		want            want
	}{
		{"console info, file debug", zerolog.InfoLevel, zerolog.DebugLevel,
			want{cons: []string{"info", "warn"}, file: []string{"debug", "info", "warn"}}},
		{"console debug, file warn", zerolog.DebugLevel, zerolog.WarnLevel,
			want{cons: []string{"debug", "info", "warn"}, file: []string{"warn"}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var cons, file bytes.Buffer
			l := newLogger(&cons, false, c.consLvl, &file, c.fileLv)

			l.Debug().Msg("debug")
			l.Info().Msg("info")
			l.Warn().Msg("warn")

			assert.Equal(t, c.want.cons, messages(t, cons.String()))
			assert.Equal(t, c.want.file, messages(t, file.String()))
		})
	}
}

func TestNewLoggerNoFile(t *testing.T) {
	var cons bytes.Buffer
	l := newLogger(&cons, false, zerolog.WarnLevel, nil, zerolog.DebugLevel)

	require.NotPanics(t, func() {
		l.Debug().Msg("debug")
		l.Info().Msg("info")
		l.Warn().Msg("warn")
	})

	assert.Equal(t, []string{"warn"}, messages(t, cons.String()))
}

// captureStdout replaces os.Stdout with a file (not a terminal → JSON) for the duration of the test
func captureStdout(t *testing.T) *os.File {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "stdout"))
	require.NoError(t, err)
	saved := os.Stdout
	os.Stdout = f
	t.Cleanup(func() {
		os.Stdout = saved
		_ = f.Close()
	})
	return f
}

func TestSetupLogNoDir(t *testing.T) {
	restoreLogger(t)
	captureStdout(t)
	opts := commonOptions{LogLevel: "info", LogFile: filepath.Join(t.TempDir(), "missing", "r.log"), LogFileLevel: "info"}

	f, err := setupLog(opts)

	require.Error(t, err)
	assert.Nil(t, f)
}

func TestSetupLogCreateMode(t *testing.T) {
	restoreLogger(t)
	captureStdout(t)
	path := filepath.Join(t.TempDir(), "r.log")

	f, err := setupLog(commonOptions{LogLevel: "info", LogFile: path, LogFileLevel: "info"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	fi, err := os.Stat(path)

	require.NoError(t, err)
	// umask can only clear bits: nothing for others, no more than read for the group
	assert.Zero(t, fi.Mode().Perm()&^0o640, "permissions %o", fi.Mode().Perm())
}

func TestSetupLogAppend(t *testing.T) {
	restoreLogger(t)
	stdout := captureStdout(t)
	path := filepath.Join(t.TempDir(), "r.log")
	const old = "old line\n"
	require.NoError(t, os.WriteFile(path, []byte(old), 0o600))

	f, err := setupLog(commonOptions{LogLevel: "warn", LogFile: path, LogFileLevel: "debug"})
	require.NoError(t, err)
	require.NotNil(t, f)
	t.Cleanup(func() { _ = f.Close() })
	log.Debug().Msg("debug message")
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	cons, err := os.ReadFile(stdout.Name())
	require.NoError(t, err)

	require.True(t, strings.HasPrefix(string(data), old), "old content is overwritten: %q", data)
	lines := jsonLines(t, strings.TrimPrefix(string(data), old))
	require.Len(t, lines, 2)
	assert.Equal(t, "log", lines[0]["m"])
	assert.Equal(t, "warn/json", lines[0]["console"])
	assert.Equal(t, path, lines[0]["file"])
	assert.Equal(t, "debug", lines[0]["file_level"])
	assert.Equal(t, "debug message", lines[1]["m"])
	assert.Empty(t, cons, "console warn: neither \"log\" nor DEBUG got to stdout")
}

func TestSetupLogNoFile(t *testing.T) {
	restoreLogger(t)
	stdout := captureStdout(t)
	dir := t.TempDir()
	t.Chdir(dir)
	// a typed-nil *os.File in MultiLevelWriter does not crash the console, it only calls
	// ErrorHandler
	savedHandler := zerolog.ErrorHandler
	// the handler is called from the writing goroutine, so only assert
	zerolog.ErrorHandler = func(err error) { assert.NoError(t, err, "log write") }
	t.Cleanup(func() { zerolog.ErrorHandler = savedHandler })

	f, err := setupLog(commonOptions{LogLevel: "info", LogFileLevel: "info"})
	entries, readDirErr := os.ReadDir(dir)
	cons, readErr := os.ReadFile(stdout.Name())

	require.NoError(t, err)
	assert.Nil(t, f)
	require.NoError(t, readDirErr)
	assert.Empty(t, entries, "log file is created without --log-file")
	require.NoError(t, readErr)
	lines := jsonLines(t, string(cons))
	require.Len(t, lines, 1)
	assert.Equal(t, "log", lines[0]["m"])
	assert.Equal(t, "info/json", lines[0]["console"])
	assert.Empty(t, lines[0]["file"])
	assert.Contains(t, lines[0], "file")
	assert.NotContains(t, lines[0], "file_level")
}
