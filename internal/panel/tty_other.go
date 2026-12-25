//go:build !unix

package panel

import "os"

// foreground: the check of the foreground group exists only for Unix; without it the panel does not
// read the keyboard.
func foreground(*os.File) bool { return false }
