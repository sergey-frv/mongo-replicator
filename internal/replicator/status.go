package replicator

import (
	"context"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sergey-frv/mongo-replicator/internal/statefile"
	"github.com/sergey-frv/mongo-replicator/internal/traffic"
)

// Replicator states for Status.State.
const (
	StateStarting = "starting" // New: Run has not opened the stream yet
	StateRunning  = "running"  // the stream is open
	StateRetry    = "retry"    // Run returned a temporary error, main waits for a retry (SetRetry)
	StateStopped  = "stopped"  // Run returned: cancellation or a permanent error
)

// maxBatchColls is how many collections of a batch BatchInfo lists, the rest are given as a number.
const maxBatchColls = 3

// OpCounts holds the operations of a batch by event kind.
type OpCounts struct{ Ins, Upd, Rep, Del int }

// BatchInfo is the last batch written on the target.
type BatchInfo struct {
	At    time.Time
	Ops   OpCounts
	Colls []string // the first maxBatchColls collections in order of appearance
	More  int      // how many collections did not fit into Colls
}

// DDLInfo is the last processed schema change.
type DDLInfo struct {
	At      time.Time
	Op      string
	NS      string // source namespace
	Details string // rename target, index names, "skipped"
}

// Status is a snapshot of the state for the panel. On an update LastBatch, LastDDL and Machine are
// replaced with new values and are not modified: a copy can be read without a lock.
type Status struct {
	DB, DstDB string
	Started   time.Time
	Applied   int64
	Rate      float64       // operations/s over the last progress interval
	AppliedAt time.Time     // source time up to which everything is applied; zero: unknown
	Lag       time.Duration // -1: unknown
	LastBatch *BatchInfo
	LastDDL   *DDLInfo
	Traffic   traffic.Info       // bytes of the process
	Machine   *statefile.Machine // last summary of the state files of the machine; nil: none yet
	State     string
	Retry     int    // number of the retry in a row; 0: after the stream is opened
	LastErr   string // the error that made Run return
}

// Status is the current snapshot; safe to call from another goroutine.
func (r *Replicator) Status() Status {
	r.mu.Lock()
	s := r.st
	r.mu.Unlock()
	s.Applied = r.applied.Load()
	s.Traffic = r.cfg.Traffic.Snapshot()
	return s
}

// SetRetry records that Run returned a temporary error and will be repeated: it is called from the
// retry loop before the pause. The retry counter is reset by Run when it opens the stream.
func (r *Replicator) SetRetry(err error) {
	r.update(func(s *Status) {
		s.State = StateRetry
		s.Retry++
		s.LastErr = errText(err)
	})
}

func (r *Replicator) update(f func(s *Status)) {
	r.mu.Lock()
	f(&r.st)
	r.mu.Unlock()
}

// streamOpened means that the stream is open: the replicator is running again.
func (r *Replicator) streamOpened() {
	r.update(func(s *Status) {
		s.State, s.Retry, s.LastErr = StateRunning, 0, ""
	})
}

// stopped means that Run returned. Cancellation by the caller is not counted as an error.
func (r *Replicator) stopped(ctx context.Context, err error) {
	r.update(func(s *Status) {
		s.State = StateStopped
		if err != nil && ctx.Err() == nil {
			s.LastErr = errText(err)
		}
	})
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// batchInfo describes a batch; nil means an empty one.
func batchInfo(b *batch, at time.Time) *BatchInfo {
	if b.n == 0 {
		return nil
	}
	bi := &BatchInfo{At: at, Ops: b.counts}
	for i, ns := range b.order {
		if i == maxBatchColls {
			bi.More = len(b.order) - maxBatchColls
			break
		}
		bi.Colls = append(bi.Colls, ns.Coll)
	}
	return bi
}

// noteDDL remembers a processed schema event.
func (r *Replicator) noteDDL(ev *event, details string) {
	d := &DDLInfo{At: time.Now(), Op: ev.OperationType, NS: ev.NS.String(), Details: details}
	r.update(func(s *Status) { s.LastDDL = d })
}

// ddlDetails gives the DDL details for the panel: the rename target or the index names.
func ddlDetails(ev *event) string {
	switch ev.OperationType {
	case "rename":
		if ev.To != nil {
			return "→ " + ev.To.String()
		}
	case "createIndexes", "dropIndexes":
		return descIndexNames(ev.OpDesc)
	}
	return ""
}

// descIndexNames gives the index names from operationDescription, separated by commas; empty on
// parse errors.
func descIndexNames(desc bson.Raw) string {
	arr, ok := desc.Lookup("indexes").ArrayOK()
	if !ok {
		return ""
	}
	vals, err := arr.Values()
	if err != nil {
		return ""
	}
	var names []string
	for _, v := range vals {
		doc, ok := v.DocumentOK()
		if !ok {
			continue
		}
		if name, ok := doc.Lookup("name").StringValueOK(); ok {
			names = append(names, name)
		}
	}
	return strings.Join(names, ", ")
}
