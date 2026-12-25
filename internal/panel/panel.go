// Package panel is the replication status panel in the terminal (bubbletea): lag, operations, DDL
// and traffic; the console log is printed above it.
package panel

import (
	"fmt"
	"io"
	"os"
	"strings"
	"syscall"
	"time"

	tea "charm.land/bubbletea/v2"
	"golang.org/x/term"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
)

// defaultWidth and defaultHeight are the window size until bubbletea reports the size, and without
// a terminal; the height of the panel in inline mode follows its text
const (
	defaultWidth  = 80
	defaultHeight = 24
)

type (
	tickMsg  struct{}
	finalMsg struct{} // replication has ended: the last snapshot and exit
)

// panel is the model of the status panel. A snapshot is taken once per second, the points of the
// graphs are the difference from the previous snapshot per second; the history of the graphs and of
// catch-up is accumulated here, not in the replicator.
//
// The time of a snapshot is now when the tick is handled, not the time from tea.Tick: the timer
// gives the planned time, and after Ctrl+Z the tick that was waiting would come with a time before
// the suspension, while the counters would be from after it.
type panel struct {
	status func() replicator.Status
	now    func() time.Time
	st     replicator.Status
	at     time.Time // when st was taken
	prevSt replicator.Status
	prevAt time.Time // zero means there is no previous snapshot
	width  int       // window width from tea.WindowSizeMsg

	rate, srcIn, dstOut series // operations per second, bytes per second of the source ↓ and the target ↑
	catchUp             catchUp

	sendSignal func(os.Signal) // a signal to its own process (keys Ctrl+C, Ctrl+\)
	jobControl func() bool     // whether there is job control (whether Ctrl+Z is possible)
	exitSig    os.Signal       // send after the panel exits (Ctrl+\)
}

func newPanel(status func() replicator.Status) *panel {
	return &panel{
		status: status, now: time.Now, st: status(), at: time.Now(), width: defaultWidth, jobControl: jobControl,
	}
}

func tick() tea.Cmd {
	return tea.Tick(time.Second, func(time.Time) tea.Msg { return tickMsg{} })
}

func (m *panel) Init() tea.Cmd { return tick() }

func (m *panel) snapshot() {
	m.prevSt, m.prevAt = m.st, m.at
	m.st, m.at = m.status(), m.now()
}

// addPoints adds to the graphs the difference from the previous snapshot per second. A counter that
// has decreased (a new process, a reset) gives 0.
func (m *panel) addPoints() {
	dt := m.at.Sub(m.prevAt).Seconds()
	if dt <= 0 {
		return
	}
	m.rate.push(float64(max(m.st.Applied-m.prevSt.Applied, 0)) / dt)
	m.srcIn.push(perSec(m.st.Traffic.SrcIn, m.prevSt.Traffic.SrcIn, dt))
	m.dstOut.push(perSec(m.st.Traffic.DstOut, m.prevSt.Traffic.DstOut, dt))
}

// perSec is the growth of a counter per second; the comparison is before the subtraction: uint64
// does not go below zero
func perSec(cur, prev uint64, dt float64) float64 {
	if cur < prev {
		return 0
	}
	return float64(cur-prev) / dt
}

func (m *panel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyPressMsg:
		cmd := m.key(msg)
		return m, cmd
	case tea.WindowSizeMsg:
		m.width = msg.Width
	case tickMsg:
		// the first tick gives no point: the previous snapshot was taken in newPanel, and the
		// difference over an incomplete second is noise
		first := m.prevAt.IsZero()
		m.snapshot()
		if !first {
			m.addPoints()
		}
		m.catchUp.update(m.st.Lag, m.at)
		return m, tick()
	case finalMsg:
		// replication has ended: a tick handled before the exit will not add a point, because the
		// difference from the final snapshot over a fraction of a second is noise
		m.snapshot()
		m.prevAt = time.Time{}
		return m, tea.Quit
	}
	return m, nil
}

// key translates keys into the usual actions of the terminal. The panel reads the keyboard in raw
// mode: without it the terminal itself would print the typed text and Enter over the frame and
// break the redrawing. In raw mode ISIG is off, and the signal keys arrive as key presses:
//   - Ctrl+C is SIGINT to its own process: main controls the stop, as without the panel;
//   - Ctrl+\ is SIGQUIT, but only after the panel exits (exitSig): the runtime prints a dump and
//     exits without defer, and in raw mode the dump would be unreadable and the terminal would not
//     be restored;
//   - Ctrl+Z is suspension, only with job control: in an orphaned process group the kernel discards
//     SIGTSTP, and bubbletea would wait for SIGCONT forever.
//
// The comparison is by Keystroke: it takes BaseCode, so Ctrl+C on a Russian layout in a
// kitty-compatible terminal is ctrl+c too (with ReportAlternateKeys in View).
func (m *panel) key(k tea.KeyPressMsg) tea.Cmd {
	switch k.Keystroke() {
	case "ctrl+c":
		m.sendSignal(os.Interrupt)
	case "ctrl+\\":
		m.exitSig = syscall.SIGQUIT
		return tea.Quit
	case "ctrl+z":
		if m.jobControl() {
			return tea.Suspend
		}
	}
	return nil
}

// View ends with a newline: on exit the renderer erases the screen from the last line of the frame,
// and without the newline the last line of the frame would be lost.
func (m *panel) View() tea.View {
	v := tea.NewView(renderPanel(view{
		st: m.st, at: m.at, rate: m.rate, srcIn: m.srcIn, dstOut: m.dstOut, catchUp: m.catchUp,
	}, m.width) + "\n")
	v.KeyboardEnhancements.ReportAlternateKeys = true // BaseCode for key
	return v
}

// teaWriter is the console writer of the log while the panel is shown: each write (ConsoleWriter
// writes an event with one Write) is printed above the panel. The print message is given to the
// program loop directly through Send: a tea.Println command from Update would run in its own
// goroutine, and lines would be mixed up and would be lost on exit, overtaken by tea.Quit. Send
// after the program exits is a no-op, so a write does not block; after done is closed, lines go to
// fallback. Program.Println is not suitable: it writes to an unbuffered channel without an exit by
// ctx and blocks forever after the program ends.
type teaWriter struct {
	p        *tea.Program
	done     <-chan struct{} // closed when Run of the program has returned
	fallback io.Writer
}

func (w teaWriter) Write(b []byte) (int, error) {
	select {
	case <-w.done:
		return w.fallback.Write(b)
	default:
	}
	w.p.Send(tea.Println(strings.TrimRight(string(b), "\n"))())
	return len(b), nil
}

// Start starts the status panel on the terminal. It returns the writer of the console log, stop,
// which shows the final snapshot and waits for the exit, and kill, an exit without the final
// snapshot that restores the terminal (for a panic). extra is additional options of the program.
//
// in is the terminal from which the panel reads the keyboard (raw mode while it runs, keys by
// panel.key); nil means that the keyboard is not read and the terminal is not touched. *os.File,
// not io.Reader: a nil file in an interface is not equal to nil, and bubbletea would take it as the
// input. sendSignal sends a signal to its own process and is required if in != nil.
func Start(status func() replicator.Status, out io.Writer, in *os.File, sendSignal func(os.Signal),
	extra ...tea.ProgramOption,
) (console io.Writer, stop, kill func()) {
	input := tea.WithInput(nil)
	if in != nil {
		input = tea.WithInput(in)
	}
	// default size: without a terminal (--progress tty to a file) bubbletea would keep 0×0 and
	// would not draw the panel; with a terminal the real size replaces it
	opts := append([]tea.ProgramOption{
		input, tea.WithoutSignalHandler(), tea.WithOutput(out), tea.WithWindowSize(defaultWidth, defaultHeight),
	}, extra...)
	m := newPanel(status)
	m.sendSignal = sendSignal
	p := tea.NewProgram(m, opts...)
	done := make(chan struct{})
	go func() {
		defer close(done)
		var (
			fd    int
			saved *term.State
		)
		if in != nil {
			fd = int(in.Fd()) //nolint:gosec // the terminal descriptor fits into int
			saved, _ = term.GetState(fd)
		}
		final, err := p.Run()
		// a safeguard: on an early start error bubbletea exits without restoring the terminal
		if saved != nil {
			_ = term.Restore(fd, saved)
		}
		if err != nil {
			_, _ = fmt.Fprintf(out, "status panel: %v\n", err)
		}
		// the terminal is restored, so now the signal (Ctrl+\) will not spoil it
		if pm, ok := final.(*panel); ok && pm.exitSig != nil {
			sendSignal(pm.exitSig)
		}
	}()
	// own done, not p.Wait: Run creates the channel of Wait, and before Run starts Wait hangs
	stop = func() {
		p.Send(finalMsg{})
		<-done
	}
	// Quit, not Kill: Kill restores the terminal from another goroutine, in parallel with Run (a
	// race), and before Run starts it uses up shutdownOnce, so the terminal would not be restored
	kill = func() {
		p.Quit()
		<-done
	}
	return teaWriter{p: p, done: done, fallback: out}, stop, kill
}
