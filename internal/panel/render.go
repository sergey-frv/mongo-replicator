package panel

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode"

	"charm.land/lipgloss/v2"
	xansi "github.com/charmbracelet/x/ansi" // ansi is a regular expression in the tests of the package

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
	"github.com/sergey-frv/mongo-replicator/internal/statefile"
)

var (
	labelStyle = lipgloss.NewStyle().Faint(true) // labels, units, titles, frames of graphs
	valueStyle = lipgloss.NewStyle().Bold(true)
	okStyle    = lipgloss.NewStyle().Foreground(lipgloss.Green)
	warnStyle  = lipgloss.NewStyle().Foreground(lipgloss.Yellow)
	errStyle   = lipgloss.NewStyle().Foreground(lipgloss.Red)

	lagGoodStyle = valueStyle.Foreground(lipgloss.Green)  // lag < lagSlow
	lagSlowStyle = valueStyle.Foreground(lipgloss.Yellow) // lag < lagBad
	lagBadStyle  = valueStyle.Foreground(lipgloss.Red)

	rateStyle = lipgloss.NewStyle().Foreground(lipgloss.Cyan)    // rate graph
	srcStyle  = lipgloss.NewStyle().Foreground(lipgloss.Green)   // source graph
	dstStyle  = lipgloss.NewStyle().Foreground(lipgloss.Magenta) // target graph
	barStyle  = lipgloss.NewStyle().Foreground(lipgloss.Yellow)  // catch-up bar
)

const (
	indentCols = 2  // indent of the lines of a block
	labelCols  = 11 // label column
	valueCols  = 15 // value column: "↓ 1023.5 KiB/s" is 14

	lagSlow = 10 * time.Second
	lagBad  = time.Minute
)

// view is everything the panel shows: the snapshot st taken at the time at, the history for the
// graphs (operations/s, bytes/s from the source and to the target) and the state of catch-up.
type view struct {
	st                  replicator.Status
	at                  time.Time
	rate, srcIn, dstOut series
	catchUp             catchUp
}

// renderPanel is the text of the panel v for a window of the given width.
func renderPanel(v view, width int) string {
	st := v.st
	lines := []string{
		headLine(v, width),
		blockLine("replication", width),
		lagLine(v, width),
		rateLine(v, width),
		appliedLine(st, width),
	}
	if st.LastDDL != nil {
		lines = append(lines, ddlLine(st.LastDDL, width))
	}
	lines = append(lines,
		blockLine("traffic", width),
		trafficLine("source", "↓", v.srcIn, srcStyle, labelStyle.Render("total ↓ ")+fmtBytes(st.Traffic.SrcIn)+
			labelStyle.Render(" ↑ ")+fmtBytes(st.Traffic.SrcOut), width),
		trafficLine("target", "↑", v.dstOut, dstStyle, labelStyle.Render("total ↑ ")+fmtBytes(st.Traffic.DstOut)+
			labelStyle.Render(" ↓ ")+fmtBytes(st.Traffic.DstIn), width))
	if st.Machine != nil {
		lines = append(lines, machineLine(st.Machine, width))
	}
	if st.LastErr != "" {
		lines = append(lines, errLine(st.LastErr, width))
	}
	return strings.Join(lines, "\n")
}

// headLine is the header: icon and state, the pair of databases and the time since the start
func headLine(v view, width int) string {
	st := v.st
	var state string
	switch {
	case st.State == replicator.StateRunning && v.catchUp.active:
		state = warnStyle.Render("◐ catching up")
	case st.State == replicator.StateRunning:
		state = okStyle.Render("● " + st.State)
	case st.State == replicator.StateRetry:
		state = warnStyle.Render(fmt.Sprintf("↻ %s %d", st.State, st.Retry))
	case st.State == replicator.StateStopped && st.LastErr != "":
		state = errStyle.Render("✗ " + st.State)
	case st.State == replicator.StateStopped:
		state = labelStyle.Render("✗ " + st.State)
	default:
		state = labelStyle.Render("◌ " + st.State)
	}
	extra := plainText(st.DB+" → "+st.DstDB) + labelStyle.Render("   uptime ") + valueStyle.Render(fmtDuration(v.at.Sub(st.Started)))
	return withExtra(state, lipgloss.Width(state)+2, extra, width)
}

// blockLine is the title of a block with a line up to the window width
func blockLine(name string, width int) string {
	s := "── " + name + " "
	return labelStyle.Render(s + strings.Repeat("─", max(width-lipgloss.Width(s), 0)))
}

// lagLine is the lag; during catch-up (only while running and with a known lag) also a bar, a
// percentage and an estimate, otherwise the source time up to which everything is applied. The
// share of catch-up is no more than 99%: at the tail the lag is still seconds, and against a
// starting lag of hours this would already round to 100%; the end of catch-up is the disappearance
// of the bar. The percentage is rounded down, +1e-9 corrects the float error (0.58*100 =
// 57.99999999999999).
func lagLine(v view, width int) string {
	st := v.st
	if st.Lag < 0 {
		return row("lag", labelStyle.Render("unknown"), "", "", width)
	}
	value := lagStyle(st.Lag).Render(fmtDuration(st.Lag))
	if st.State == replicator.StateRunning && v.catchUp.active {
		frac := min(v.catchUp.frac(), 0.99)
		extra := valueStyle.Render(fmt.Sprintf("%d%%", int(math.Floor(frac*100+1e-9))))
		if e := v.catchUp.estimate(v.at); e != "" {
			extra += labelStyle.Render(" · " + e)
		}
		return row("lag", value, barStyle.Render(progressBar(frac, barCols)), extra, width)
	}
	extra := ""
	if !st.AppliedAt.IsZero() {
		extra = labelStyle.Render("applied up to ") + st.AppliedAt.Local().Format(time.TimeOnly)
	}
	return row("lag", value, "", extra, width)
}

// lagStyle is the color of the lag by the thresholds lagSlow and lagBad
func lagStyle(lag time.Duration) lipgloss.Style {
	switch {
	case lag < lagSlow:
		return lagGoodStyle
	case lag < lagBad:
		return lagSlowStyle
	default:
		return lagBadStyle
	}
}

// rateLine is the rate: the number is Status.Rate (over the progress interval, it does not jump
// because of batches), the graph is by the difference of Applied between ticks, the range is by the
// averages of the graph columns.
func rateLine(v view, width int) string {
	value := valueStyle.Render(fmtRate(v.st.Rate)) + labelStyle.Render("/s")
	extra := ""
	if cols := sparkColumns(v.rate); len(cols) > 0 {
		lo, hi := cols[0], cols[0]
		for _, c := range cols {
			lo, hi = min(lo, c), max(hi, c)
		}
		extra = fmtRate(lo) + "–" + fmtRate(hi) + labelStyle.Render("/s")
	}
	return row("rate", value, framed(sparkline(v.rate), rateStyle), extra, width)
}

// appliedLine is the total applied and the last batch
func appliedLine(st replicator.Status, width int) string {
	extra := ""
	if b := st.LastBatch; b != nil {
		extra = labelStyle.Render("batch ") + b.At.Local().Format(time.TimeOnly) + labelStyle.Render(": ") + fmtBatch(b)
	}
	return row("applied", valueStyle.Render(fmtCount(st.Applied)), "", extra, width)
}

// ddlLine is the last DDL: the time in the value column, then the operation and the namespace
func ddlLine(d *replicator.DDLInfo, width int) string {
	extra := plainText(d.Op + " " + d.NS)
	if d.Details != "" {
		extra += labelStyle.Render(" (") + plainText(d.Details) + labelStyle.Render(")")
	}
	return row("DDL", valueStyle.Render(d.At.Local().Format(time.TimeOnly)), "", extra, width)
}

// trafficLine is the traffic of the process with one side: the speed by the last point of s (arrow
// is the direction), the graph of s and the total bytes. While there are no points, it is "—".
func trafficLine(name, arrow string, s series, style lipgloss.Style, extra string, width int) string {
	speed := "—"
	if vals := s.values(); len(vals) > 0 {
		speed = fmtBytes(uint64(vals[len(vals)-1]))
	}
	value := labelStyle.Render(arrow+" ") + valueStyle.Render(speed)
	if speed != "—" {
		value += labelStyle.Render("/s")
	}
	return row(name, value, framed(sparkline(s), style), extra, width)
}

// machineLine is the summary by the state files of the machine: the number of processes always
// stays, the rest is as much as fits.
func machineLine(m *statefile.Machine, width int) string {
	s := strings.Repeat(" ", indentCols) + pad(labelStyle.Render("machine"), labelCols) +
		labelStyle.Render("processes ") + valueStyle.Render(strconv.Itoa(m.Processes))
	extra := labelStyle.Render(", active ") + valueStyle.Render(strconv.Itoa(m.Active)) +
		labelStyle.Render(" · at "+m.At.Local().Format("15:04")+"  total ↓ ") + fmtBytes(m.Traffic.SrcIn) +
		labelStyle.Render(" ↑ ") + fmtBytes(m.Traffic.DstOut)
	return withExtra(s, lipgloss.Width(s), extra, width)
}

// errLine is the error because of which Run returned, truncated to the window width
func errLine(msg string, width int) string {
	return errStyle.Render(xansi.Truncate("error: "+plainText(msg), width, "…"))
}

// framed is a graph in a faint frame ▏…▕
func framed(graph string, style lipgloss.Style) string {
	return labelStyle.Render("▏") + style.Render(graph) + labelStyle.Render("▕")
}

// row is a line of a block: the label and the value in their columns, then the graph if it fits as
// a whole, and the extra part truncated to the remaining width.
func row(name, value, graph, extra string, width int) string {
	s := strings.Repeat(" ", indentCols) + pad(labelStyle.Render(name), labelCols) + value
	at := indentCols + labelCols + valueCols
	if graph != "" && at+lipgloss.Width(graph) <= width {
		s = pad(s, at) + graph
		at = lipgloss.Width(s) + 1
	}
	return withExtra(s, at, extra, width)
}

// withExtra is s and, from the column at, the extra part extra truncated to width; if it is empty
// or does not fit (fit), s stays without trailing spaces.
func withExtra(s string, at int, extra string, width int) string {
	if extra == "" {
		return s
	}
	e := fit(extra, width-at)
	if e == "" {
		return s
	}
	return pad(s, at) + e
}

// plainText prepares external text (names of databases and collections, DDL details, errors) for
// output: newlines and tabs become spaces (multi-line text would break the layout), other control
// characters and broken UTF-8 become "�". Otherwise ESC from a collection name or a server error
// would reach the terminal: xansi.Truncate keeps escape sequences.
func plainText(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r == '\n' || r == '\r' || r == '\t':
			return ' '
		case unicode.IsControl(r):
			return unicode.ReplacementChar
		}
		return r
	}, strings.ReplaceAll(s, "\r\n", "\n"))
}

const (
	sparkCols  = 20 // graph columns: a minute with seriesLen points
	sparkPer   = 3  // points per column
	sparkScale = 5  // the last columns (15 s) that set the scale of the graph
	barCols    = 20 // columns of the progress bar
	fitMin     = 8  // below this width the extra part of a line is not printed
)

// sparkLevels are the heights of the graph bars from zero to the maximum
var sparkLevels = []rune("▁▂▃▄▅▆▇█")

// sparkColumns are the averages of the points of s by graph columns, from old to new, no more than
// sparkCols. A column is sparkPer points by the absolute number (count), so on a new point full
// columns are not recalculated but shift; the right column can be incomplete.
func sparkColumns(s series) []float64 {
	vals := s.values()
	if len(vals) == 0 {
		return nil
	}
	first := s.count - len(vals) // absolute number of vals[0]
	last := (s.count - 1) / sparkPer
	from := max(first/sparkPer, last-sparkCols+1)
	sums := make([]float64, last-from+1)
	ns := make([]int, len(sums))
	for i, v := range vals {
		c := (first+i)/sparkPer - from
		if c < 0 {
			continue
		}
		sums[c] += v
		ns[c]++
	}
	for i := range sums {
		sums[i] /= float64(ns[i])
	}
	return sums
}

// sparkline is the graph of s in sparkCols columns: the height of a bar is the average of the
// column relative to the largest average of the last sparkScale columns (15 s), so that after a
// spike (catch-up) the graph does not stay flat for a minute; old columns above the scale stop at
// the top level. If the last columns are zero (retry, stop), the scale is by the whole window.
// Columns without points (on the left, while there is less than a minute of data) are spaces.
func sparkline(s series) string {
	avgs := sparkColumns(s)
	top := 0.0
	for _, v := range avgs[max(len(avgs)-sparkScale, 0):] {
		top = max(top, v)
	}
	if top == 0 {
		for _, v := range avgs {
			top = max(top, v)
		}
	}
	var b strings.Builder
	b.WriteString(strings.Repeat(" ", sparkCols-len(avgs)))
	for _, v := range avgs {
		idx := 0
		if top > 0 {
			// the limit is before int: otherwise a huge ratio would go beyond sparkLevels
			idx = int(math.Round(min(v/top, 1) * float64(len(sparkLevels)-1)))
		}
		b.WriteRune(sparkLevels[idx])
	}
	return b.String()
}

// progressBar is a bar of cols columns filled by the share frac (limited to 0–1). The number of
// cells is rounded down (+1e-9 corrects the float error): a cell is filled only when the share has
// covered it.
func progressBar(frac float64, cols int) string {
	n := int(math.Floor(min(max(frac, 0), 1)*float64(cols) + 1e-9))
	return strings.Repeat("█", n) + strings.Repeat("░", cols-n)
}

// pad pads s with spaces to the width n. The width is by lipgloss.Width: fmt %-Ns would count the
// runes of escape sequences, and Style.Width wraps long text to a new line.
func pad(s string, n int) string {
	return s + strings.Repeat(" ", max(n-lipgloss.Width(s), 0))
}

// fit truncates the extra part of a line to the width n with "…"; if n < fitMin, it is empty.
func fit(s string, n int) string {
	if n < fitMin {
		return ""
	}
	return xansi.Truncate(s, n, "…")
}

// fmtBatch is the contents of a batch: "48 (ins 30 · upd 15 · del 3) in links, clicks and 2 more".
func fmtBatch(b *replicator.BatchInfo) string {
	o := b.Ops
	var kinds []string
	for _, k := range []struct {
		name string
		n    int
	}{{"ins", o.Ins}, {"upd", o.Upd}, {"rep", o.Rep}, {"del", o.Del}} {
		if k.n > 0 {
			kinds = append(kinds, fmt.Sprintf("%s %d", k.name, k.n))
		}
	}
	s := fmtCount(int64(o.Ins+o.Upd+o.Rep+o.Del)) + " (" + strings.Join(kinds, " · ") + ") in " + plainText(strings.Join(b.Colls, ", "))
	if b.More > 0 {
		s += fmt.Sprintf(" and %d more", b.More)
	}
	return s
}

// fmtBytes is bytes in binary units up to GiB: 512 B, 1.5 KiB, 40 MiB, 3.1 GiB.
func fmtBytes(n uint64) string {
	if n < 1024 {
		return strconv.FormatUint(n, 10) + " B"
	}
	v := float64(n) / 1024
	unit := "KiB"
	for _, u := range []string{"MiB", "GiB"} {
		if v < 1024 {
			break
		}
		v /= 1024
		unit = u
	}
	return fmtFloat(v) + " " + unit
}

// fmtFloat is a number with one digit after the point, without ".0".
func fmtFloat(v float64) string {
	return strings.TrimSuffix(strconv.FormatFloat(v, 'f', 1, 64), ".0")
}

// fmtRate is the rate of operations: from 10/s an integer with digit groups (8 803), below that one
// digit after the point (9.9).
func fmtRate(v float64) string {
	if v >= 10 {
		return fmtCount(int64(math.Round(v)))
	}
	return fmtFloat(v)
}

// fmtCount is an integer with digit groups separated by a space: 1 284 551.
func fmtCount(n int64) string {
	s := strconv.FormatInt(n, 10)
	var b strings.Builder
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(' ')
		}
		b.WriteRune(c)
	}
	return b.String()
}

// fmtDuration is a duration of up to two units, rounded down: 45s, 3m5s, 2h14m, 3d2h.
func fmtDuration(d time.Duration) string {
	d = max(d, 0)
	switch s := int64(d / time.Second); {
	case s < 60:
		return fmt.Sprintf("%ds", s)
	case s < 3600:
		return fmt.Sprintf("%dm%ds", s/60, s%60)
	case s < 86400:
		return fmt.Sprintf("%dh%dm", s/3600, s%3600/60)
	default:
		return fmt.Sprintf("%dd%dh", s/86400, s%86400/3600)
	}
}
