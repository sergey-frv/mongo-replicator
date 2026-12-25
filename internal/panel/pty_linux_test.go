package panel

import (
	"bytes"
	"fmt"
	"os"
	"syscall"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
)

// openPTY is the pseudoterminal of the test: the master and the slave, both without a controlling
// terminal. The master is open until the end of the test: a closed master gives EIO, and Run would
// end with an error.
func openPTY(t *testing.T) (master, slave *os.File) {
	t.Helper()
	fd, err := unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Skipf("pseudoterminal is not available: %v", err)
	}
	master = os.NewFile(uintptr(fd), "/dev/ptmx")
	t.Cleanup(func() { _ = master.Close() })
	require.NoError(t, unix.IoctlSetPointerInt(fd, unix.TIOCSPTLCK, 0), "unlock the slave")
	n, err := unix.IoctlGetUint32(fd, unix.TIOCGPTN)
	require.NoError(t, err, "slave number")
	slave, err = os.OpenFile(fmt.Sprintf("/dev/pts/%d", n), os.O_RDWR|unix.O_NOCTTY, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = slave.Close() })
	return master, slave
}

// termios is the terminal settings of fd
func termios(t *testing.T, fd int) unix.Termios {
	t.Helper()
	tio, err := unix.IoctlGetTermios(fd, unix.TCGETS)
	require.NoError(t, err)
	return *tio
}

// sigAt is a signal of the fake sendSignal and the terminal settings at the moment of sending
type sigAt struct {
	sig os.Signal
	tio *unix.Termios
	err error
}

// startOnPTY starts the panel with input from the slave and waits for raw mode. The signals of the
// panel arrive in sigs together with the settings of the slave at the moment of sending.
func startOnPTY(t *testing.T, slave *os.File) (sigs <-chan sigAt, stop, kill func()) {
	t.Helper()
	fd := int(slave.Fd())
	ch := make(chan sigAt, 4)
	var out bytes.Buffer // the output is not a terminal: to a buffer, with a window size
	_, stop, kill = Start(func() replicator.Status {
		return replicator.Status{DB: "src", DstDB: "dst", Lag: -1}
	}, &out, slave, func(s os.Signal) {
		tio, err := unix.IoctlGetTermios(fd, unix.TCGETS)
		ch <- sigAt{sig: s, tio: tio, err: err}
	}, tea.WithWindowSize(120, 10))
	require.Eventually(t, func() bool {
		tio, err := unix.IoctlGetTermios(fd, unix.TCGETS)
		return err == nil && tio.Lflag&(unix.ECHO|unix.ISIG) == 0
	}, 5*time.Second, 10*time.Millisecond, "panel did not switch the terminal to raw mode")
	return ch, stop, kill
}

// waitDone: f returns, otherwise the test fails instead of hanging
func waitDone(t *testing.T, f func(), what string) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.FailNow(t, what)
	}
}

func TestPTYRawModeRestoredAfterStop(t *testing.T) {
	_, slave := openPTY(t)
	before := termios(t, int(slave.Fd()))
	_, stop, _ := startOnPTY(t, slave)

	waitDone(t, stop, "panel did not stop")

	assert.Equal(t, before, termios(t, int(slave.Fd())), "terminal settings after stop")
}

func TestPTYRawModeRestoredAfterKill(t *testing.T) {
	_, slave := openPTY(t)
	before := termios(t, int(slave.Fd()))
	_, _, kill := startOnPTY(t, slave)

	waitDone(t, kill, "panel did not finish")

	assert.Equal(t, before, termios(t, int(slave.Fd())), "terminal settings after kill")
}

func TestPTYCtrlCSendsSIGINT(t *testing.T) {
	master, slave := openPTY(t)
	sigs, stop, _ := startOnPTY(t, slave)

	_, err := master.Write([]byte{0x03})
	require.NoError(t, err)

	select {
	case s := <-sigs:
		assert.Equal(t, os.Interrupt, s.sig)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "Ctrl+C did not send SIGINT")
	}
	waitDone(t, stop, "panel did not stop")
}

func TestPTYCtrlBackslashSendsSIGQUITAfterRestore(t *testing.T) {
	master, slave := openPTY(t)
	before := termios(t, int(slave.Fd()))
	sigs, stop, _ := startOnPTY(t, slave)

	_, err := master.Write([]byte{0x1c})
	require.NoError(t, err)

	select {
	case s := <-sigs:
		require.NoError(t, s.err)
		assert.Equal(t, syscall.SIGQUIT, s.sig)
		assert.Equal(t, before, *s.tio, "terminal is already restored when the signal is sent")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "Ctrl+\\ did not send SIGQUIT")
	}
	waitDone(t, stop, "stop did not return after the panel exit")
}
