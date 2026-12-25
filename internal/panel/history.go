package panel

import "time"

// seriesLen is how many points series keeps: a minute with one tick per second
const seriesLen = 60

// series is the last seriesLen values for a graph. count is how many values have been added in
// total: by it the graph columns are tied to the absolute number of a point and shift together with
// the data instead of being recalculated on every tick.
type series struct {
	vals  []float64
	count int
}

func (s *series) push(v float64) {
	if len(s.vals) == seriesLen {
		copy(s.vals, s.vals[1:])
		s.vals = s.vals[:seriesLen-1]
	}
	s.vals = append(s.vals, v)
	s.count++
}

// values are the values from old to new, no more than seriesLen
func (s *series) values() []float64 { return s.vals }

const (
	catchUpEnter  = time.Minute      // lag from which catch-up begins
	catchUpExit   = 10 * time.Second // lag below which catch-up is over
	catchUpWindow = 30 * time.Second // how long points are kept for the estimate
	catchUpMaxETA = 99 * 24 * time.Hour
)

type lagPoint struct {
	at  time.Time
	lag time.Duration
}

// catchUp is the catch-up mode: the lag has grown to catchUpEnter and has not yet fallen below
// catchUpExit. Between the thresholds the mode does not change, so that the bar does not flicker.
// Points are added only when the lag changes: the replicator updates it once in 10 s, and points
// every second would give steps and a jumping estimate.
type catchUp struct {
	active bool
	start  time.Duration // the largest lag since the start of catch-up, 0% of the bar
	points []lagPoint    // over catchUpWindow, but at least the last two
}

// update takes into account the lag from the snapshot taken at the time at; lag < 0 (unknown) does
// not change the mode.
func (c *catchUp) update(lag time.Duration, at time.Time) {
	switch {
	case lag < 0:
		return
	case !c.active:
		if lag >= catchUpEnter {
			c.active, c.start, c.points = true, lag, []lagPoint{{at, lag}}
		}
		return
	case lag < catchUpExit:
		c.active, c.points = false, nil
		return
	}
	c.start = max(c.start, lag)
	if c.points[len(c.points)-1].lag != lag {
		c.points = append(c.points, lagPoint{at, lag})
	}
	for len(c.points) > 2 && at.Sub(c.points[0].at) > catchUpWindow {
		c.points = c.points[1:]
	}
}

// frac is the completed share of catch-up by the last point, 0–1
func (c *catchUp) frac() float64 {
	if !c.active {
		return 0
	}
	f := 1 - float64(c.points[len(c.points)-1].lag)/float64(c.start)
	return min(max(f, 0), 1)
}

// estimate is the estimate, at the time at, of the time until the lag is zero, by the first and the
// last point of the window: "~1m0s left", "lag is not decreasing", or empty while there are fewer
// than two points. A lag that has not changed for longer than catchUpWindow (three updates) is not
// decreasing: the slope by the old points would show the previous estimate.
func (c *catchUp) estimate(at time.Time) string {
	if !c.active || len(c.points) < 2 {
		return ""
	}
	first, last := c.points[0], c.points[len(c.points)-1]
	if at.Sub(last.at) > catchUpWindow {
		return "lag is not decreasing"
	}
	dt := last.at.Sub(first.at).Seconds()
	if dt <= 0 {
		return ""
	}
	drop := (first.lag - last.lag).Seconds() / dt // seconds of lag per second
	if drop <= 0 {
		return "lag is not decreasing"
	}
	eta := last.lag.Seconds() / drop
	if eta > catchUpMaxETA.Seconds() {
		return "lag is not decreasing"
	}
	return "~" + fmtDuration(time.Duration(eta*float64(time.Second))) + " left"
}
