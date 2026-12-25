//go:build unix

package panel

import (
	"errors"
	"os"
	"os/signal"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stdin is a terminal in the foreground: the panel reads it, /dev/tty is not opened, and closeIn
// does not close stdin.
func TestPanelInputTerminalStdin(t *testing.T) {
	stdin := openPTMX(t)
	opened := false
	openTTY := func() (*os.File, error) { opened = true; return nil, errors.New("not needed") }
	var checked *os.File

	in, closeIn := pickInput(stdin, openTTY, func(f *os.File) bool { checked = f; return true })
	closeIn()
	_, statErr := stdin.Stat()

	assert.Same(t, stdin, in)
	assert.Same(t, stdin, checked, "foreground is checked on stdin")
	assert.False(t, opened, "openTTY called although stdin is a terminal")
	assert.NoError(t, statErr, "stdin after closeIn")
}

// stdin is not a terminal (started with < /dev/null): the panel reads /dev/tty, closeIn closes it.
func TestPanelInputOpensTTY(t *testing.T) {
	tty := openPTMX(t)
	var checked *os.File

	in, closeIn := pickInput(openDevNull(t), func() (*os.File, error) { return tty, nil },
		func(f *os.File) bool { checked = f; return true })
	_, statErr := tty.Stat()
	closeIn()

	assert.Same(t, tty, in)
	assert.Same(t, tty, checked, "foreground is checked on /dev/tty, not on stdin")
	assert.NoError(t, statErr, "/dev/tty before closeIn")
	assert.ErrorIs(t, tty.Close(), os.ErrClosed, "/dev/tty after closeIn")
}

// There is no terminal: a panel without keys, closeIn is harmless.
func TestPanelInputNoTTY(t *testing.T) {
	in, closeIn := pickInput(openDevNull(t), func() (*os.File, error) { return nil, errors.New("no terminal") },
		func(*os.File) bool { return true })

	assert.Nil(t, in)
	assert.NotPanics(t, closeIn)
}

// There is a terminal on stdin, but the process is in the background (started with &): a panel
// without keys, otherwise raw mode would stop the process on SIGTTOU; stdin is not closed.
func TestPanelInputBackgroundStdin(t *testing.T) {
	stdin := openPTMX(t)

	in, closeIn := pickInput(stdin, func() (*os.File, error) { return nil, errors.New("not needed") },
		func(*os.File) bool { return false })
	closeIn()
	_, statErr := stdin.Stat()

	assert.Nil(t, in)
	assert.NoError(t, statErr, "stdin after closeIn")
}

// /dev/tty is open, but the process is in the background: a panel without keys, the file is closed at once.
func TestPanelInputBackgroundTTY(t *testing.T) {
	tty := openPTMX(t)

	in, _ := pickInput(openDevNull(t), func() (*os.File, error) { return tty, nil },
		func(*os.File) bool { return false })

	assert.Nil(t, in)
	assert.ErrorIs(t, tty.Close(), os.ErrClosed, "/dev/tty is not in the foreground")
}

// SignalSelf delivers a signal to its own process (this is how the panel stops the process on Ctrl+C).
func TestSignalSelf(t *testing.T) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGUSR1)
	t.Cleanup(func() { signal.Stop(ch) })

	SignalSelf(syscall.SIGUSR1)

	select {
	case s := <-ch:
		assert.Equal(t, syscall.SIGUSR1, s)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "signal did not arrive")
	}
}

// openPTMX opens the master of a pseudoterminal: for IsTerminal it is a terminal, and the test
// does not touch the real terminal of the developer.
func openPTMX(t *testing.T) *os.File {
	t.Helper()
	f, err := os.OpenFile("/dev/ptmx", os.O_RDWR|syscall.O_NOCTTY, 0)
	if err != nil {
		t.Skipf("/dev/ptmx is not available: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

// openDevNull opens /dev/null: stdin that is not a terminal.
func openDevNull(t *testing.T) *os.File {
	t.Helper()
	f, err := os.Open(os.DevNull)
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	return f
}
