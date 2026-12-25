package panel

import (
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// jobControl reports whether the process has job control: in a shell job the process group is its
// own, different from the session. Without job control (a container, ssh -t host cmd, script) the
// group is the same as the session and is orphaned, so the kernel discards SIGTSTP. It is also
// discarded with an inherited SIG_IGN (the parent has trap "" TSTP).
func jobControl() bool {
	sid, err := unix.Getsid(0)
	if err != nil || unix.Getpgrp() == sid {
		return false
	}
	status, err := os.ReadFile("/proc/self/status")
	return err == nil && !sigIgnored(string(status), unix.SIGTSTP)
}

// sigIgnored reports whether sig is in the SigIgn mask from /proc/<pid>/status; if there is no
// mask, the signal is considered ignored. Not signal.Ignored: the Go runtime does not remember an
// inherited SIG_IGN for SIGTSTP, and signal.Ignored would return false.
func sigIgnored(status string, sig unix.Signal) bool {
	for line := range strings.Lines(status) {
		if v, ok := strings.CutPrefix(line, "SigIgn:"); ok {
			mask, err := strconv.ParseUint(strings.TrimSpace(v), 16, 64)
			return err != nil || mask&(1<<(sig-1)) != 0
		}
	}
	return true
}
