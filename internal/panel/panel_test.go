package panel

import (
	"bytes"
	"fmt"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
	"github.com/sergey-frv/mongo-replicator/internal/traffic"
)

func TestPanelUpdate(t *testing.T) {
	n := 0
	m := newPanel(func() replicator.Status {
		n++
		return replicator.Status{Applied: int64(n), Traffic: traffic.Info{SrcIn: uint64(n)}}
	})
	m.now = clockSeq(clock(12, 0, 0), clock(12, 0, 1))
	assert.True(t, m.prevAt.IsZero(), "no previous snapshot before the first tick")

	_, cmd := m.Update(tickMsg{})
	require.NotNil(t, cmd, "tick schedules the next one")
	assert.Equal(t, int64(2), m.st.Applied)
	assert.Equal(t, clock(12, 0, 0), m.at, "snapshot time comes from the panel clock when the tick is handled")
	assert.Equal(t, uint64(1), m.prevSt.Traffic.SrcIn)
	assert.False(t, m.prevAt.IsZero())

	_, cmd = m.Update(finalMsg{})
	assert.Equal(t, int64(3), m.st.Applied, "final snapshot")
	assert.Equal(t, clock(12, 0, 1), m.at, "time of the final snapshot")
	require.NotNil(t, cmd)
	assert.IsType(t, tea.QuitMsg{}, cmd())
}

// statusSeq gives the statuses in turn, one per call (the first is the snapshot of newPanel), then
// the last one
func statusSeq(sts ...replicator.Status) func() replicator.Status {
	return func() replicator.Status {
		st := sts[0]
		if len(sts) > 1 {
			sts = sts[1:]
		}
		return st
	}
}

// clockSeq is the clock of the panel: the times in turn, one per snapshot, then the last one
func clockSeq(ts ...time.Time) func() time.Time {
	return func() time.Time {
		at := ts[0]
		if len(ts) > 1 {
			ts = ts[1:]
		}
		return at
	}
}

func TestPanelWindowSize(t *testing.T) {
	m := newPanel(statusSeq(replicator.Status{DB: "src", DstDB: "dst", Lag: -1}))
	before := m.width

	m.Update(tea.WindowSizeMsg{Width: 40, Height: 10})

	assert.Equal(t, 80, before, "default width before the message")
	assert.Equal(t, 40, m.width)
	assertWithin(t, 40, strings.Split(ansi.ReplaceAllString(m.View().Content, ""), "\n"))
}

func TestPanelFirstTickNoPoint(t *testing.T) {
	m := newPanel(statusSeq(
		replicator.Status{},
		replicator.Status{Applied: 100, Traffic: traffic.Info{SrcIn: 1000, DstOut: 500}},
	))
	m.now = clockSeq(clock(12, 0, 0))

	m.Update(tickMsg{})

	assert.Empty(t, m.rate.values(), "rate")
	assert.Empty(t, m.srcIn.values(), "source")
	assert.Empty(t, m.dstOut.values(), "target")
}

func TestPanelTickPoints(t *testing.T) {
	m := newPanel(statusSeq(
		replicator.Status{},
		replicator.Status{Applied: 10, Traffic: traffic.Info{SrcIn: 1000, DstOut: 500}},
		replicator.Status{Applied: 30, Traffic: traffic.Info{SrcIn: 3000, DstOut: 600}},
		replicator.Status{Applied: 35, Traffic: traffic.Info{SrcIn: 3000, DstOut: 1600}},
	))
	m.now = clockSeq(clock(12, 0, 0), clock(12, 0, 1), clock(12, 0, 2))

	m.Update(tickMsg{})
	m.Update(tickMsg{})
	m.Update(tickMsg{})

	assert.Equal(t, []float64{20, 5}, m.rate.values(), "rate")
	assert.Equal(t, []float64{2000, 0}, m.srcIn.values(), "source")
	assert.Equal(t, []float64{100, 1000}, m.dstOut.values(), "target")
}

func TestPanelTickPerSecond(t *testing.T) {
	m := newPanel(statusSeq(
		replicator.Status{},
		replicator.Status{Applied: 10, Traffic: traffic.Info{SrcIn: 1000, DstOut: 500}},
		replicator.Status{Applied: 30, Traffic: traffic.Info{SrcIn: 3000, DstOut: 600}},
	))
	m.now = clockSeq(clock(12, 0, 0), clock(12, 0, 2))

	m.Update(tickMsg{})
	m.Update(tickMsg{})

	assert.Equal(t, []float64{10}, m.rate.values(), "rate over 2 s between ticks")
	assert.Equal(t, []float64{1000}, m.srcIn.values(), "source over 2 s between ticks")
	assert.Equal(t, []float64{50}, m.dstOut.values(), "target over 2 s between ticks")
}

// after Ctrl+Z the tick that was waiting is handled 100 s later: the difference is over the time by
// the clock at handling, not over the planned second of the tick, and the catch-up spike after the
// resume is not spread over the pause
func TestPanelTickAfterSuspend(t *testing.T) {
	m := newPanel(statusSeq(
		replicator.Status{},
		replicator.Status{Applied: 10},
		replicator.Status{Applied: 20},
		replicator.Status{Applied: 25},
		replicator.Status{Applied: 225},
	))
	m.now = clockSeq(clock(12, 0, 0), clock(12, 0, 1), clock(12, 1, 41), clock(12, 1, 42))

	m.Update(tickMsg{})
	m.Update(tickMsg{})
	m.Update(tickMsg{})
	m.Update(tickMsg{})

	assert.Equal(t, []float64{10, 0.05, 200}, m.rate.values(), "rate: before the pause, over the 100 s pause, after it")
}

func TestPanelTickSameTimeNoPoint(t *testing.T) {
	m := newPanel(statusSeq(
		replicator.Status{},
		replicator.Status{Applied: 10, Traffic: traffic.Info{SrcIn: 1000, DstOut: 500}},
		replicator.Status{Applied: 30, Traffic: traffic.Info{SrcIn: 3000, DstOut: 600}},
	))
	m.now = clockSeq(clock(12, 0, 0), clock(12, 0, 0))

	m.Update(tickMsg{})
	m.Update(tickMsg{})

	assert.Empty(t, m.rate.values(), "rate")
	assert.Empty(t, m.srcIn.values(), "source")
	assert.Empty(t, m.dstOut.values(), "target")
}

func TestPanelTickCountersDecrease(t *testing.T) {
	m := newPanel(statusSeq(
		replicator.Status{},
		replicator.Status{Applied: 30, Traffic: traffic.Info{SrcIn: 3000, DstOut: 600}},
		replicator.Status{Applied: 5, Traffic: traffic.Info{SrcIn: 100, DstOut: 50}},
	))
	m.now = clockSeq(clock(12, 0, 0), clock(12, 0, 1))

	m.Update(tickMsg{})
	m.Update(tickMsg{})

	assert.Equal(t, []float64{0}, m.rate.values(), "rate")
	assert.Equal(t, []float64{0}, m.srcIn.values(), "source")
	assert.Equal(t, []float64{0}, m.dstOut.values(), "target")
}

func TestPanelFinalNoPoint(t *testing.T) {
	m := newPanel(statusSeq(
		replicator.Status{},
		replicator.Status{Applied: 10, Traffic: traffic.Info{SrcIn: 1000, DstOut: 500}},
		replicator.Status{Applied: 30, Traffic: traffic.Info{SrcIn: 3000, DstOut: 600}},
		replicator.Status{Applied: 90, Traffic: traffic.Info{SrcIn: 9000, DstOut: 900}},
	))
	m.now = clockSeq(clock(12, 0, 0), clock(12, 0, 1), clock(12, 0, 2), clock(12, 0, 3))
	m.Update(tickMsg{})
	m.Update(tickMsg{})

	m.Update(finalMsg{})
	m.Update(tickMsg{}) // a tick before the exit, a second after the final snapshot

	assert.Equal(t, []float64{20}, m.rate.values(), "rate")
	assert.Equal(t, []float64{2000}, m.srcIn.values(), "source")
	assert.Equal(t, []float64{100}, m.dstOut.values(), "target")
}

func TestPanelTickCatchUp(t *testing.T) {
	m := newPanel(statusSeq(
		replicator.Status{Lag: -1, State: replicator.StateStarting},
		replicator.Status{Lag: 2 * time.Minute, State: replicator.StateRunning},
	))
	m.now = clockSeq(clock(12, 0, 0))

	m.Update(tickMsg{})

	assert.True(t, m.catchUp.active, "lag 2m0s from the status starts catch-up")
	assert.True(t, strings.HasPrefix(ansi.ReplaceAllString(m.View().Content, ""), "◐ catching up"),
		"panel header during catch-up")
}

// cmdMsg is the message of a command, nil means there is no command
func cmdMsg(cmd tea.Cmd) tea.Msg {
	if cmd == nil {
		return nil
	}
	return cmd()
}

func TestPanelKeys(t *testing.T) {
	for _, tc := range []struct {
		name       string
		key        tea.KeyPressMsg
		jobControl bool
		wantSigs   []os.Signal
		wantMsg    tea.Msg
		wantExit   os.Signal
	}{
		{name: "ctrl+c", key: tea.KeyPressMsg{Code: 'c', Mod: tea.ModCtrl}, wantSigs: []os.Signal{os.Interrupt}},
		{name: "ctrl+c on a Russian layout", key: tea.KeyPressMsg{Code: '\u0441', BaseCode: 'c', Mod: tea.ModCtrl},
			wantSigs: []os.Signal{os.Interrupt}},
		{name: "ctrl+\\", key: tea.KeyPressMsg{Code: '\\', Mod: tea.ModCtrl}, wantMsg: tea.QuitMsg{},
			wantExit: syscall.SIGQUIT},
		{name: "ctrl+z with job control", key: tea.KeyPressMsg{Code: 'z', Mod: tea.ModCtrl}, jobControl: true,
			wantMsg: tea.SuspendMsg{}},
		{name: "ctrl+z without job control", key: tea.KeyPressMsg{Code: 'z', Mod: tea.ModCtrl}},
		{name: "letter", key: tea.KeyPressMsg{Code: 'a', Text: "a"}},
		{name: "enter", key: tea.KeyPressMsg{Code: tea.KeyEnter}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sigs []os.Signal
			m := newPanel(func() replicator.Status { return replicator.Status{} })
			m.sendSignal = func(s os.Signal) { sigs = append(sigs, s) }
			m.jobControl = func() bool { return tc.jobControl }

			_, cmd := m.Update(tc.key)

			assert.Equal(t, tc.wantSigs, sigs, "signals on key press")
			assert.Equal(t, tc.wantMsg, cmdMsg(cmd), "message of the command")
			assert.Equal(t, tc.wantExit, m.exitSig, "signal after the panel exits")
		})
	}
}

func TestPanelViewReportsAlternateKeys(t *testing.T) {
	m := newPanel(func() replicator.Status { return replicator.Status{} })

	v := m.View()

	assert.True(t, v.KeyboardEnhancements.ReportAlternateKeys, "BaseCode for Ctrl+C on a Russian layout")
}

// writeTimeout: Write to teaWriter must return, otherwise the test fails instead of hanging
func writeTimeout(t *testing.T, w teaWriter, s string) {
	t.Helper()
	res := make(chan error, 1)
	go func() {
		_, err := w.Write([]byte(s))
		res <- err
	}()
	select {
	case err := <-res:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "write to teaWriter blocked")
	}
}

func TestTeaWriterAfterExit(t *testing.T) {
	var out, fallback bytes.Buffer
	p := tea.NewProgram(newPanel(func() replicator.Status { return replicator.Status{Lag: -1} }),
		tea.WithInput(nil), tea.WithoutSignalHandler(), tea.WithOutput(&out))
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = p.Run()
	}()
	p.Quit()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "program did not finish")
	}

	// Run has returned, but the writer does not see done yet: Send after the exit is a no-op
	writeTimeout(t, teaWriter{p: p, done: make(chan struct{}), fallback: &fallback}, "before done\n")
	beforeDone := fallback.String()
	writeTimeout(t, teaWriter{p: p, done: done, fallback: &fallback}, "after done\n")

	assert.Empty(t, beforeDone, "before done a write does not go to fallback")
	assert.Equal(t, "after done\n", fallback.String(), "after done a write goes to fallback")
}

// assertInOrder checks that s has all of lines after the text after, each one after the previous one
func assertInOrder(t *testing.T, s, after string, lines []string) {
	t.Helper()
	_, rest, ok := strings.Cut(s, after)
	if !assert.True(t, ok, "%q not found", after) {
		return
	}
	for _, line := range lines {
		if _, rest, ok = strings.Cut(rest, line); !assert.True(t, ok, "%s comes after the previous line", line) {
			return
		}
	}
}

func TestStartPanel(t *testing.T) {
	var out bytes.Buffer
	lines := make([]string, 0, 20)
	for i := range 20 {
		lines = append(lines, fmt.Sprintf("WRN line %02d", i))
	}
	console, stop, kill := Start(func() replicator.Status {
		return replicator.Status{DB: "src", DstDB: "dst", Lag: -1, State: replicator.StateStopped}
	}, &out, nil, nil) // the output is not a terminal: the default size

	writeTimeout(t, console.(teaWriter), "WRN above the panel\n")
	for _, line := range lines {
		writeTimeout(t, console.(teaWriter), line+"\n")
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		stop()
		kill() // after stop it is a no-op
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "panel did not stop")
	}
	writeTimeout(t, console.(teaWriter), "after the panel\n")

	s := out.String()
	assert.Contains(t, s, "WRN above the panel")
	// the lines before stop are all there and in order: prints do not overtake each other or the exit
	assertInOrder(t, s, "WRN above the panel", lines)
	assert.Contains(t, s, "src → dst", "final panel")
	assert.Contains(t, s, "after the panel\n")
}
