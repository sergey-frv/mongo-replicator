package main

import (
	"fmt"
	"io"
	"os"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"golang.org/x/term"
)

// logLevels are the values of --log-level and --log-file-level (choice is already checked by
// go-flags); not zerolog.ParseLevel: that one accepts "1", "INFO", "trace"
var logLevels = map[string]zerolog.Level{
	"debug": zerolog.DebugLevel,
	"info":  zerolog.InfoLevel,
	"warn":  zerolog.WarnLevel,
	"error": zerolog.ErrorLevel,
}

// newLogger builds a logger from two writers; file == nil means the console only. It sets the short
// names of the zerolog fields.
func newLogger(console io.Writer, consoleTTY bool, consoleLevel zerolog.Level,
	file io.Writer, fileLevel zerolog.Level,
) zerolog.Logger {
	// ConsoleWriter reads the field names at the moment of writing, so they are common to both writers
	zerolog.MessageFieldName = "m"
	zerolog.ErrorFieldName = "e"
	zerolog.LevelFieldName = "l"
	zerolog.TimestampFieldName = "t"

	// in a terminal, text for a person; when redirected, JSON
	if consoleTTY {
		console = zerolog.ConsoleWriter{Out: console, TimeFormat: time.RFC3339}
	}
	cons := &zerolog.FilteredLevelWriter{Writer: zerolog.LevelWriterAdapter{Writer: console}, Level: consoleLevel}
	if file == nil {
		return zerolog.New(cons).Level(consoleLevel).With().Timestamp().Logger()
	}

	fileW := &zerolog.FilteredLevelWriter{Writer: zerolog.LevelWriterAdapter{Writer: file}, Level: fileLevel}
	return zerolog.New(zerolog.MultiLevelWriter(cons, fileW)).
		Level(min(consoleLevel, fileLevel)).With().Timestamp().Logger()
}

// setupLog opens the file (if it is set), detects whether stdout is a TTY, sets log.Logger and
// writes the line "log". It returns the open file (nil without --log-file). Writes are not
// buffered: os.Exit and signals lose nothing, Sync is not needed.
func setupLog(opts commonOptions) (*os.File, error) {
	var f *os.File
	if opts.LogFile != "" {
		var err error
		f, err = os.OpenFile(opts.LogFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640) //nolint:gosec // the operator sets the path and the permissions (--log-file), the group can read
		if err != nil {
			return nil, fmt.Errorf("open log file: %w", err)
		}
	}

	tty := stdoutTTY()
	log.Logger = newLogger(os.Stdout, tty, logLevels[opts.LogLevel], fileWriter(f), logLevels[opts.LogFileLevel])

	format := "json"
	if tty {
		format = "text"
	}
	ev := log.Info().Str("console", opts.LogLevel+"/"+format).Str("file", opts.LogFile)
	if f != nil {
		ev = ev.Str("file_level", opts.LogFileLevel)
	}
	ev.Msg("log")
	return f, nil
}

// fileWriter is the log file as a writer; a nil file is a nil interface: a typed-nil *os.File is
// not equal to nil.
func fileWriter(f *os.File) io.Writer {
	if f == nil {
		return nil
	}
	return f
}

func stdoutTTY() bool {
	return term.IsTerminal(int(os.Stdout.Fd())) //nolint:gosec // the stdout descriptor fits into int
}
