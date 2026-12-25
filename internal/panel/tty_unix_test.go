//go:build unix

package panel

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Not a terminal, and a terminal that is not the controlling one of this process (TIOCGPGRP is an
// error): not the foreground, a panel without keys.
func TestForegroundNotControllingTerminal(t *testing.T) {
	for name, f := range map[string]func(*testing.T) *os.File{
		"/dev/null":                    openDevNull,
		"not the controlling terminal": openPTMX,
	} {
		t.Run(name, func(t *testing.T) {
			assert.False(t, foreground(f(t)))
		})
	}
}
