//go:build unix && !aix

package verify

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// lock takes an exclusive flock lock on the file path (it is created) for the whole time of the
// verification; if it is held, ErrLocked. The lock is held by the open file: it is released by
// calling unlock or when the process exits, including kill -9. The file is not deleted: a deletion
// between open and flock of a second process would give two locks on different files.
func lock(path string) (unlock func(), err error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, filePerm) //nolint:gosec // the path comes from --state-dir
	if err != nil {
		return nil, fmt.Errorf("verification lock: %w", err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil { //nolint:gosec // a file descriptor fits into int
		_ = f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w: %s", ErrLocked, path)
		}
		return nil, fmt.Errorf("verification lock: %w", err)
	}
	return func() { _ = f.Close() }, nil
}
