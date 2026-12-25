package panel

import "io"

// clearSeq moves the cursor to the start of the screen and erases the screen.
const clearSeq = "\x1b[H\x1b[2J"

// ClearScreen clears the screen of the terminal w before the panel starts: the panel and the
// startup lines begin with a clean window. Not tea.ClearScreen: without the full-screen mode it
// redraws only the area of the panel itself, and what is above the panel stays. A write error does
// not matter: in the worst case the panel starts below the previous lines.
func ClearScreen(w io.Writer) {
	_, _ = io.WriteString(w, clearSeq)
}
