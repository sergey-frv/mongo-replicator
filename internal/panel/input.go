package panel

import (
	"os"

	"golang.org/x/term"
)

// Input selects the terminal from which the panel reads keys (pickInput): stdin or /dev/tty; nil
// means a panel without keys. Call closeIn after the panel exits. Do not call it from tests: under
// go test stdin is /dev/null, and Input would open the real /dev/tty.
func Input(stdin *os.File) (in *os.File, closeIn func()) {
	return pickInput(stdin, openTTY, foreground)
}

// pickInput selects the terminal from which the panel reads keys: stdin if it is a terminal,
// otherwise /dev/tty (started with < /dev/null in a terminal). If there is no terminal or the
// process is not in the foreground (isForeground; started with &), the result is nil, a panel
// without keys. closeIn closes the /dev/tty opened here and does not touch stdin; call it after the
// panel exits.
func pickInput(stdin *os.File, openTTY func() (*os.File, error),
	isForeground func(*os.File) bool,
) (in *os.File, closeIn func()) {
	noop := func() {}
	in, closeIn = stdin, noop
	if !term.IsTerminal(int(stdin.Fd())) { //nolint:gosec // the stdin descriptor fits into int
		tty, err := openTTY()
		if err != nil {
			return nil, noop
		}
		in, closeIn = tty, func() { _ = tty.Close() }
	}
	if !isForeground(in) {
		closeIn()
		return nil, noop
	}
	return in, closeIn
}

// openTTY opens the controlling terminal of the process. Not tea.OpenTTY: that one returns the same
// file both as the input and as the output.
func openTTY() (*os.File, error) {
	return os.OpenFile("/dev/tty", os.O_RDWR, 0)
}

// SignalSelf sends a signal to its own process; it is sendSignal for Start: in the raw mode of the
// panel the terminal does not turn Ctrl+C and Ctrl+\ into signals, the panel sends them.
func SignalSelf(sig os.Signal) {
	if p, err := os.FindProcess(os.Getpid()); err == nil {
		_ = p.Signal(sig)
	}
}
