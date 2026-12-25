//go:build !linux

package panel

// jobControl: the check of job control exists only for Linux; without it Ctrl+Z is ignored.
func jobControl() bool { return false }
