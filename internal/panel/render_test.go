package panel

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"charm.land/lipgloss/v2"
	"github.com/stretchr/testify/assert"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
	"github.com/sergey-frv/mongo-replicator/internal/statefile"
	"github.com/sergey-frv/mongo-replicator/internal/traffic"
)

// ansi is the color escape sequences of ConsoleWriter
var ansi = regexp.MustCompile(`\x1b\[[0-9;]*m`)

const (
	KiB = 1 << 10
	MiB = 1 << 20
	GiB = 1 << 30
)

// panelLines are the lines of the panel v in a window of the given width without color sequences
func panelLines(v view, width int) []string {
	return strings.Split(ansi.ReplaceAllString(renderPanel(v, width), ""), "\n")
}

func clock(h, m, s int) time.Time { return time.Date(2026, 10, 15, h, m, s, 0, time.Local) }

// catchUpOf is catch-up after the given lags, taken once in 10 s; the last one is taken at the time at
func catchUpOf(at time.Time, lags ...time.Duration) catchUp {
	var c catchUp
	for i, lag := range lags {
		c.update(lag, at.Add(time.Duration(i-len(lags)+1)*10*time.Second))
	}
	return c
}

// workingView is running after catch-up: all lines of the panel are filled
func workingView() view {
	at := clock(19, 37, 20)
	return view{
		st: replicator.Status{
			DB: "marketplace", DstDB: "marketplace_v2",
			Started:   at.Add(-25 * time.Minute),
			Applied:   1727851,
			Rate:      19,
			AppliedAt: clock(19, 37, 18),
			Lag:       0,
			LastBatch: &replicator.BatchInfo{At: clock(19, 37, 18), Ops: replicator.OpCounts{Ins: 1},
				Colls: []string{"OrderEvents"}},
			LastDDL: &replicator.DDLInfo{At: clock(11, 40, 2), Op: "createIndexes", NS: "marketplace.OrderItems",
				Details: "slug_1"},
			Traffic: traffic.Info{SrcIn: 881 * MiB, SrcOut: 2*MiB + 700*KiB, DstIn: 36*MiB + 300*KiB, DstOut: 278 * MiB},
			Machine: &statefile.Machine{At: clock(19, 36, 0), Processes: 1, Active: 1,
				Traffic: traffic.Info{SrcIn: 881 * MiB, SrcOut: 2 * MiB, DstIn: 36 * MiB, DstOut: 277*MiB + 900*KiB}},
			State: replicator.StateRunning,
		},
		at:     at,
		rate:   seriesOf(numbers(60)...),
		srcIn:  seriesOf(2*KiB, 4*KiB+100),
		dstOut: seriesOf(3*KiB + 800),
	}
}

func TestRenderPanel(t *testing.T) {
	v := workingView()

	lines := panelLines(v, 100)

	assert.Equal(t, []string{
		"● running  marketplace → marketplace_v2   uptime 25m0s",
		"── replication " + strings.Repeat("─", 85),
		"  lag        0s             applied up to 19:37:18",
		"  rate       19/s           ▏▁▂▂▂▃▃▃▄▄▄▅▅▆▆▆▇▇▇██▕ 2–59/s",
		"  applied    1 727 851      batch 19:37:18: 1 (ins 1) in OrderEvents",
		"  DDL        11:40:02       createIndexes marketplace.OrderItems (slug_1)",
		"── traffic " + strings.Repeat("─", 89),
		"  source     ↓ 4.1 KiB/s    ▏                   █▕ total ↓ 881 MiB ↑ 2.7 MiB",
		"  target     ↑ 3.8 KiB/s    ▏                   █▕ total ↑ 278 MiB ↓ 36.3 MiB",
		"  machine    processes 1, active 1 · at 19:36  total ↓ 881 MiB ↑ 277.9 MiB",
	}, lines)
}

func TestRenderPanelRateThousands(t *testing.T) {
	v := workingView()
	v.st.Rate = 12000
	v.rate = seriesOf(8802, 8803, 8802.5, 12000)

	lines := panelLines(v, 100)

	assert.Equal(t, "  rate       12 000/s       ▏                  ▆█▕ 8 803–12 000/s", lines[3],
		"value and range are integers with grouped digits, without the fractions of column averages")
}

func TestRenderPanelRateClamped(t *testing.T) {
	v := workingView()
	v.st.Rate = 25
	v.rate = seriesOf(append(slices.Repeat([]float64{12000}, 45), 5, 5, 5, 10, 10, 10, 15, 15, 15, 20, 20, 20, 25, 25, 25)...)

	lines := panelLines(v, 100)

	assert.Equal(t, "  rate       25/s           ▏███████████████▂▄▅▇█▕ 5–12 000/s", lines[3],
		"old bars are capped at the top, the range is the real one for the minute")
}

func TestRenderPanelStarting(t *testing.T) {
	at := clock(12, 0, 5)
	// the lag is unknown, there are no graph points yet, no batch, DDL or summary
	v := view{st: replicator.Status{DB: "a", DstDB: "b", Started: at.Add(-5 * time.Second), Rate: 0.3, Lag: -1,
		Traffic: traffic.Info{SrcIn: 512, SrcOut: 1536}, State: replicator.StateStarting}, at: at}

	lines := panelLines(v, 100)

	assert.Equal(t, []string{
		"◌ starting  a → b   uptime 5s",
		"── replication " + strings.Repeat("─", 85),
		"  lag        unknown",
		"  rate       0.3/s          ▏                    ▕",
		"  applied    0",
		"── traffic " + strings.Repeat("─", 89),
		"  source     ↓ —            ▏                    ▕ total ↓ 512 B ↑ 1.5 KiB",
		"  target     ↑ —            ▏                    ▕ total ↑ 0 B ↓ 0 B",
	}, lines)
}

func TestRenderPanelCatchUp(t *testing.T) {
	v := workingView()
	v.st.Lag = 21 * time.Hour
	v.catchUp = catchUpOf(v.at, 50*time.Hour, 21*time.Hour)

	lines := panelLines(v, 100)

	assert.Equal(t, []string{
		"◐ catching up  marketplace → marketplace_v2   uptime 25m0s",
		"── replication " + strings.Repeat("─", 85),
		"  lag        21h0m          ███████████░░░░░░░░░ 58% · ~7s left",
		"  rate       19/s           ▏▁▂▂▂▃▃▃▄▄▄▅▅▆▆▆▇▇▇██▕ 2–59/s",
	}, lines[:4])
}

func TestRenderPanelCatchUpNoEstimate(t *testing.T) {
	v := workingView()
	v.st.Lag = 50 * time.Hour
	v.catchUp = catchUpOf(v.at, 50*time.Hour)

	lines := panelLines(v, 100)

	assert.Equal(t, "  lag        2d2h           ░░░░░░░░░░░░░░░░░░░░ 0%", lines[2], "one catch-up point gives only the percentage")
}

func TestRenderPanelCatchUpTail(t *testing.T) {
	v := workingView()
	v.st.Lag = 57 * time.Second
	v.catchUp = catchUpOf(v.at, 28*time.Hour, 57*time.Second)

	lines := panelLines(v, 100)

	assert.Equal(t, "  lag        57s            ███████████████████░ 99% · ~0s left", lines[2],
		"lag 57 s of the initial 28 h: not 100%, catch-up is still active")
}

func TestRenderPanelCatchUpFloat(t *testing.T) {
	v := workingView()
	v.st.Lag = 48 * time.Second
	v.catchUp = catchUpOf(v.at, 60*time.Second, 48*time.Second)

	lines := panelLines(v, 100)

	assert.Equal(t, "  lag        48s            ████░░░░░░░░░░░░░░░░ 20% · ~40s left", lines[2],
		"share 1-48/60 = 0.19999999999999996 is 20%, not 19%")
}

func TestRenderPanelRetryDuringCatchUp(t *testing.T) {
	v := workingView()
	v.st.Lag = 21 * time.Hour
	v.st.State, v.st.Retry, v.st.LastErr = replicator.StateRetry, 2, "connection refused"
	v.catchUp = catchUpOf(v.at, 50*time.Hour, 21*time.Hour)

	lines := panelLines(v, 100)

	assert.Equal(t, "↻ retry 2  marketplace → marketplace_v2   uptime 25m0s", lines[0])
	assert.Equal(t, "  lag        21h0m          applied up to 19:37:18", lines[2], "without the bar and the estimate")
	assert.Equal(t, "error: connection refused", lines[len(lines)-1])
}

func TestRenderPanelStopped(t *testing.T) {
	for _, tc := range []struct {
		name    string
		lastErr string
		want    []string
	}{
		{"with an error", "another process took the lease", []string{
			"✗ stopped  marketplace → marketplace_v2   uptime 25m0s",
			"error: another process took the lease",
		}},
		{"without an error", "", []string{
			"✗ stopped  marketplace → marketplace_v2   uptime 25m0s",
			"  machine    processes 1, active 1 · at 19:36  total ↓ 881 MiB ↑ 277.9 MiB",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := workingView()
			v.st.State, v.st.LastErr = replicator.StateStopped, tc.lastErr

			lines := panelLines(v, 100)

			assert.Equal(t, tc.want, []string{lines[0], lines[len(lines)-1]}, "header and last line")
		})
	}
}

func TestRenderPanelStateColors(t *testing.T) {
	at := clock(12, 0, 0)
	for _, tc := range []struct {
		name    string
		st      replicator.Status
		catchUp catchUp
		want    string
	}{
		{"running", replicator.Status{State: replicator.StateRunning}, catchUp{},
			okStyle.Render("● running")},
		{"catching up", replicator.Status{State: replicator.StateRunning, Lag: 2 * time.Minute},
			catchUpOf(at, 2*time.Minute), warnStyle.Render("◐ catching up")},
		{"retry", replicator.Status{State: replicator.StateRetry, Retry: 3}, catchUp{},
			warnStyle.Render("↻ retry 3")},
		{"starting", replicator.Status{State: replicator.StateStarting}, catchUp{},
			labelStyle.Render("◌ starting")},
		{"stopped with an error", replicator.Status{State: replicator.StateStopped, LastErr: "x"}, catchUp{},
			errStyle.Render("✗ stopped")},
		{"stopped without an error", replicator.Status{State: replicator.StateStopped}, catchUp{},
			labelStyle.Render("✗ stopped")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := view{st: tc.st, at: at, catchUp: tc.catchUp}

			head, _, _ := strings.Cut(renderPanel(v, 100), "\n")

			assert.True(t, strings.HasPrefix(head, tc.want), "header %q", head)
		})
	}
}

func TestRenderPanelLagColors(t *testing.T) {
	for _, tc := range []struct {
		lag  time.Duration
		want string
	}{
		{9 * time.Second, lagGoodStyle.Render("9s")},
		{10 * time.Second, lagSlowStyle.Render("10s")},
		{59 * time.Second, lagSlowStyle.Render("59s")},
		{time.Minute, lagBadStyle.Render("1m0s")},
	} {
		v := view{st: replicator.Status{Lag: tc.lag, State: replicator.StateRunning}, at: clock(12, 0, 0)}

		raw := renderPanel(v, 100)

		assert.Contains(t, raw, tc.want, "lag %s", tc.lag)
	}
}

func TestRenderPanelErrorColor(t *testing.T) {
	v := view{st: replicator.Status{State: replicator.StateStopped, LastErr: "connection refused"}, at: clock(12, 0, 0)}

	raw := renderPanel(v, 100)

	assert.True(t, strings.HasSuffix(raw, errStyle.Render("error: connection refused")), "error line is last")
}

func TestRenderPanelNewlines(t *testing.T) {
	v := workingView()
	v.st.LastDDL.Details = "slug_1\nunique"
	v.st.State, v.st.LastErr = replicator.StateStopped, "write failed:\r\nduplicate key"

	lines := panelLines(v, 100)

	assert.Len(t, lines, 11, "line breaks added no lines")
	assert.Equal(t, "  DDL        11:40:02       createIndexes marketplace.OrderItems (slug_1 unique)", lines[5])
	assert.Equal(t, "error: write failed: duplicate key", lines[10])
}

func TestRenderPanelControlChars(t *testing.T) {
	v := workingView()
	v.st.DB = "mar\x1b[2Jketplace"
	v.st.LastBatch.Colls = []string{"Private\x1b]52;c;aGk=\x07Urls"}
	v.st.LastDDL.NS = "marketplace.\x9b31mOrderItems"
	v.st.State, v.st.LastErr = replicator.StateStopped, "write failed: \x1b]8;;http://x\x1b\\key"

	lines := panelLines(v, 120)

	assert.Equal(t, "✗ stopped  mar�[2Jketplace → marketplace_v2   uptime 25m0s", lines[0])
	assert.Equal(t, "  applied    1 727 851      batch 19:37:18: 1 (ins 1) in Private�]52;c;aGk=�Urls", lines[4])
	assert.Equal(t, "  DDL        11:40:02       createIndexes marketplace.�31mOrderItems (slug_1)", lines[5])
	assert.Equal(t, "error: write failed: �]8;;http://x�\\key", lines[10])
}

func TestPlainText(t *testing.T) {
	for _, tc := range []struct {
		name, s, want string
	}{
		{"plain", "marketplace.OrderItems", "marketplace.OrderItems"},
		{"line breaks", "a\r\nb\nc\rd\te", "a b c d e"},
		{"ESC", "a\x1b[31mb", "a�[31mb"},
		{"BEL and DEL", "a\x07b\x7fc", "a�b�c"},
		{"C1", "a\u009b31mb", "a�31mb"},
		{"broken UTF-8", "a\x9bb", "a�b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := plainText(tc.s)

			assert.Equal(t, tc.want, got)
		})
	}
}

// assertWithin checks that no line of lines is wider than the window (width)
func assertWithin(t *testing.T, width int, lines []string) {
	t.Helper()
	for _, l := range lines {
		assert.LessOrEqual(t, lipgloss.Width(l), width, "line %q", l)
	}
}

func TestRenderPanelNarrow(t *testing.T) {
	for _, tc := range []struct {
		width int
		want  []string
	}{
		{80, []string{
			"● running  marketplace → marketplace_v2   uptime 25m0s",
			"── replication " + strings.Repeat("─", 65),
			"  lag        0s             applied up to 19:37:18",
			"  rate       19/s           ▏▁▂▂▂▃▃▃▄▄▄▅▅▆▆▆▇▇▇██▕ 2–59/s",
			"  applied    1 727 851      batch 19:37:18: 1 (ins 1) in OrderEvents",
			"  DDL        11:40:02       createIndexes marketplace.OrderItems (slug_1)",
			"── traffic " + strings.Repeat("─", 69),
			"  source     ↓ 4.1 KiB/s    ▏                   █▕ total ↓ 881 MiB ↑ 2.7 MiB",
			"  target     ↑ 3.8 KiB/s    ▏                   █▕ total ↑ 278 MiB ↓ 36.3 MiB",
			"  machine    processes 1, active 1 · at 19:36  total ↓ 881 MiB ↑ 277.9 MiB",
			"error: write failed: connection reset by peer while applying batch to collectio…",
		}},
		{60, []string{
			"● running  marketplace → marketplace_v2   uptime 25m0s",
			"── replication " + strings.Repeat("─", 45),
			"  lag        0s             applied up to 19:37:18",
			"  rate       19/s           ▏▁▂▂▂▃▃▃▄▄▄▅▅▆▆▆▇▇▇██▕ 2–59/s",
			"  applied    1 727 851      batch 19:37:18: 1 (ins 1) in Or…",
			"  DDL        11:40:02       createIndexes marketplace.Order…",
			"── traffic " + strings.Repeat("─", 49),
			"  source     ↓ 4.1 KiB/s    ▏                   █▕ total ↓ …",
			"  target     ↑ 3.8 KiB/s    ▏                   █▕ total ↑ …",
			"  machine    processes 1, active 1 · at 19:36  total ↓ 881 …",
			"error: write failed: connection reset by peer while applyin…",
		}},
		{40, []string{
			"● running  marketplace → marketplace_v2…",
			"── replication " + strings.Repeat("─", 25),
			"  lag        0s             applied up …",
			"  rate       19/s           2–59/s",
			"  applied    1 727 851      batch 19:37…",
			"  DDL        11:40:02       createIndex…",
			"── traffic " + strings.Repeat("─", 29),
			"  source     ↓ 4.1 KiB/s    total ↓ 881…",
			"  target     ↑ 3.8 KiB/s    total ↑ 278…",
			"  machine    processes 1, active 1 · at…",
			"error: write failed: connection reset b…",
		}},
	} {
		t.Run(strconv.Itoa(tc.width), func(t *testing.T) {
			v := workingView()
			v.st.LastErr = "write failed: connection reset by peer while applying batch to collection OrderEvents"

			lines := panelLines(v, tc.width)

			assert.Equal(t, tc.want, lines)
			assertWithin(t, tc.width, lines)
		})
	}
}

func TestRenderPanelNarrowCatchUp(t *testing.T) {
	for _, tc := range []struct {
		width int
		want  string
	}{
		{80, "  lag        21h0m          ███████████░░░░░░░░░ 58% · ~7s left"},
		{60, "  lag        21h0m          ███████████░░░░░░░░░ 58% · ~7s …"},
		{40, "  lag        21h0m          58% · ~7s l…"},
	} {
		t.Run(strconv.Itoa(tc.width), func(t *testing.T) {
			v := workingView()
			v.st.Lag = 21 * time.Hour
			v.catchUp = catchUpOf(v.at, 50*time.Hour, 21*time.Hour)

			lines := panelLines(v, tc.width)

			assert.Equal(t, tc.want, lines[2])
			assertWithin(t, tc.width, lines)
		})
	}
}

func TestRenderPanelNarrowMachine(t *testing.T) {
	for _, tc := range []struct {
		width int
		want  string
	}{
		{40, "  machine    processes 12, active 3 · a…"},
		{31, "  machine    processes 12"},
	} {
		t.Run(strconv.Itoa(tc.width), func(t *testing.T) {
			v := workingView()
			v.st.Machine.Processes, v.st.Machine.Active = 12, 3

			lines := panelLines(v, tc.width)

			assert.Equal(t, tc.want, lines[len(lines)-1], "processes are always shown, the rest while at least 8 columns remain")
		})
	}
}

func TestFmtBytes(t *testing.T) {
	for n, want := range map[uint64]string{
		0:                 "0 B",
		1023:              "1023 B",
		1024:              "1 KiB",
		1536:              "1.5 KiB",
		MiB - 1:           "1024 KiB",
		12 * MiB:          "12 MiB",
		GiB + GiB/10:      "1.1 GiB",
		3000 * GiB:        "3000 GiB",
		100*MiB + 512*KiB: "100.5 MiB",
	} {
		assert.Equal(t, want, fmtBytes(n), "%d", n)
	}
}

func TestFmtDuration(t *testing.T) {
	for d, want := range map[time.Duration]string{
		-time.Second:                    "0s",
		0:                               "0s",
		999 * time.Millisecond:          "0s",
		59 * time.Second:                "59s",
		time.Minute:                     "1m0s",
		3*time.Minute + 5*time.Second:   "3m5s",
		2*time.Hour + 14*time.Minute:    "2h14m",
		23*time.Hour + 59*time.Minute:   "23h59m",
		3*24*time.Hour + 2*time.Hour:    "3d2h",
		3*24*time.Hour + 59*time.Minute: "3d0h",
	} {
		assert.Equal(t, want, fmtDuration(d), "%s", d)
	}
}

func TestFmtCount(t *testing.T) {
	for n, want := range map[int64]string{0: "0", 999: "999", 1000: "1 000", 1284551: "1 284 551"} {
		assert.Equal(t, want, fmtCount(n), "%d", n)
	}
}

func TestFmtRate(t *testing.T) {
	for v, want := range map[float64]string{0: "0", 0.4: "0.4", 9.94: "9.9", 10: "10", 8802.5: "8 803", 12000: "12 000"} {
		assert.Equal(t, want, fmtRate(v), "%v", v)
	}
}

func TestSparkline(t *testing.T) {
	for _, tc := range []struct {
		name string
		s    series
		want string
	}{
		{"empty", seriesOf(), "                    "},
		{"all zeros", seriesOf(0, 0, 0, 0, 0, 0), "                  ▁▁"},
		{"fewer than 60 points, spaces on the left", seriesOf(1, 1, 1, 2, 2, 2), "                  ▅█"},
		{"60 points, 20 columns of 3", seriesOf(numbers(60)...), "▁▂▂▂▃▃▃▄▄▄▅▅▆▆▆▇▇▇██"},
		{"incomplete right column is the average of its points", seriesOf(2, 2, 2, 7), "                  ▃█"},
		{"scale from the last 15 s, old columns are capped at the top",
			seriesOf(append(slices.Repeat([]float64{12000}, 45), 5, 5, 5, 10, 10, 10, 15, 15, 15, 20, 20, 20, 25, 25, 25)...),
			"███████████████▂▄▅▇█"},
		{"last 15 s are zero, scale from the whole window",
			seriesOf(append(slices.Repeat([]float64{100}, 45), slices.Repeat([]float64{0}, 15)...)...),
			"███████████████▁▁▁▁▁"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := sparkline(tc.s)

			assert.Equal(t, tc.want, got)
		})
	}
}

func TestSparklineShift(t *testing.T) {
	before := seriesOf(numbers(60)...)
	after := seriesOf(append(numbers(60), 0)...)

	assert.Equal(t, "▁▂▂▂▃▃▃▄▄▄▅▅▆▆▆▇▇▇██", sparkline(before))
	assert.Equal(t, "▂▂▂▃▃▃▄▄▄▅▅▆▆▆▇▇▇██▁", sparkline(after),
		"full columns moved one to the left, the new point is in a new column")
}

func TestSparkColumns(t *testing.T) {
	s := seriesOf(numbers(62)...)

	cols := sparkColumns(s)

	assert.Equal(t, []float64{5, 8, 11, 14, 17, 20, 23, 26, 29, 32, 35, 38, 41, 44, 47, 50, 53, 56, 59, 61.5}, cols,
		"column of points 1–3 is incomplete after eviction and is not shown, the right one has two points")
}

func TestProgressBar(t *testing.T) {
	for _, tc := range []struct {
		frac float64
		want string
	}{
		{0, "░░░░░░░░░░░░░░░░░░░░"},
		{0.2, "████░░░░░░░░░░░░░░░░"},
		{0.58, "███████████░░░░░░░░░"},
		{0.19999999999999996, "████░░░░░░░░░░░░░░░░"}, // 1-48/60 in float: without the correction, 3 cells
		{1, "████████████████████"},
		{-0.5, "░░░░░░░░░░░░░░░░░░░░"},
		{1.5, "████████████████████"},
	} {
		assert.Equal(t, tc.want, progressBar(tc.frac, barCols), "share %v", tc.frac)
	}
}

func TestPad(t *testing.T) {
	for _, tc := range []struct {
		name string
		s    string
		want string
	}{
		{"multi-byte", "\u043b\u0430\u0433", "\u043b\u0430\u0433   "},
		{"styled", labelStyle.Render("\u043b\u0430\u0433"), labelStyle.Render("\u043b\u0430\u0433") + "   "},
		{"wider", "replication", "replication"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := pad(tc.s, 6)

			assert.Equal(t, tc.want, got)
		})
	}
}

func TestFit(t *testing.T) {
	for _, tc := range []struct {
		name string
		n    int
		want string
	}{
		{"fits", 15, "total ↓ 881 MiB"},
		{"truncated", 10, "total ↓ 8…"},
		{"minimum", 8, "total ↓…"},
		{"below the minimum", 7, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := fit("total ↓ 881 MiB", tc.n)

			assert.Equal(t, tc.want, got)
		})
	}
}

func TestFitStyled(t *testing.T) {
	s := labelStyle.Render("total ↓ ") + "881 MiB"

	got := fit(s, 10)

	assert.Equal(t, "total ↓ 8…", ansi.ReplaceAllString(got, ""))
}
