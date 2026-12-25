//go:build unix

package panel

import (
	"os"

	"golang.org/x/sys/unix"
)

// foreground reports whether the process is in the foreground group of the terminal f. From the
// background (started with &) switching to raw mode would stop the process on SIGTTOU.
func foreground(f *os.File) bool {
	pgrp, err := unix.IoctlGetInt(int(f.Fd()), unix.TIOCGPGRP) //nolint:gosec // the terminal descriptor fits into int
	return err == nil && pgrp == unix.Getpgrp()
}
