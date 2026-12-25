package verify

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/sergey-frv/mongo-replicator/internal/replicator"
	"github.com/sergey-frv/mongo-replicator/internal/statefile"
)

const (
	// maxInflight is the number of batches being checked at the same time: while some wait for the
	// checkpoint, the limiter gives out tokens for S1 to the next ones.
	maxInflight = 8
	pollEvery   = time.Second      // polling of the checkpoint
	logEvery    = 10 * time.Second // progress log and source time for the lag
	saveEvery   = 10 * time.Second // writing of the position file
	warnEvery   = time.Minute      // WARN "no checkpoint" and errors of reading it
	retryPause  = 5 * time.Second  // pause in giving out batches after a read error
	readTimeout = 30 * time.Second // one read of a batch or of the checkpoint
	// finalTimeout is for the final schema check, including the wait for the checkpoint when there
	// is a mismatch, also after Run is canceled
	finalTimeout = 30 * time.Second
)

var (
	// ErrNoSince means that there is no position file and the start of the verification is not set.
	ErrNoSince = errors.New("no position file and --since is not set")
	// ErrHistoryLost means that the position of the verification stream has fallen out of the oplog
	// window of the source.
	ErrHistoryLost = errors.New("verification stream fell out of the oplog window")
)

// maxTS is a time later than any event: it marks a stream that has ended.
var maxTS = bson.Timestamp{T: math.MaxUint32, I: math.MaxUint32}

// Config holds the parameters of the verification.
type Config struct {
	DB            string  // source database
	DstDB         string  // target database
	Since         uint32  // unix seconds, start of the verification when there is no position file; 0 means not set
	Rate          int     // maximum reads of source documents per second, >= 1
	Sample        float64 // share of keys (0, 1]
	UntilCaughtUp bool    // finish when everything before the checkpoint position that the stream has caught up with is checked
	// StateDir is the directory of the state files: the position, the lock and the reports are in
	// its subdirectory verify/; empty means without them
	StateDir   string
	SrcURI     string // source URI as written: the cluster key in the position file
	DstURI     string // target URI as written: the name of the position file and the cluster key
	IDs        string // report file: recheck its keys and exit, without the position file
	SchemaOnly bool   // check only the schema and exit
}

// Report is the result of the verification. The counters are accumulated over all runs with the
// same position.
type Report struct {
	counts
	Queue          int          // keys left unchecked in the queue
	Schema         []SchemaDiff // schema mismatches at exit
	DefectsFile    string       // path of the report on defects, also if writing it failed; empty means no StateDir or SchemaOnly
	UnverifiedFile string       // path of the report on unverified keys; the same
}

// Clean reports whether there are no defects either in the documents or in the schema (known
// limitations and unverified keys are allowed).
func (r Report) Clean() bool {
	return r.Defects == 0 && !slices.ContainsFunc(r.Schema, func(d SchemaDiff) bool { return !d.Known })
}

// Verifier checks the documents changed on the source, and the database schema, against the target.
// It does not write to the target and does not take the lease: it only reads the checkpoint of the
// replicator.
type Verifier struct {
	src, dst *mongo.Client
	cfg      Config
	lim      *limiter

	ckpt   *mark                          // checkpoint position: everything strictly before it is applied
	stream *mark                          // verification stream: all events strictly before it are delivered
	srcNow atomic.Pointer[bson.Timestamp] // source time, for the lag in the log; nil means not read yet
	wake   chan struct{}

	// state of the loop: owned by the goroutine of Run
	files      paths
	ident      ident
	since      uint32
	q          *queue
	counts     counts
	created    map[string]bool
	defects    report
	unverified report
	reported   int            // entries in the reports at the last write; -1 means they have not been written
	token      bson.Raw       // stream token for the position file
	streamTime bson.Timestamp // stream time for the position file
	ended      bool           // the stream has ended (dropDatabase, invalidate)
	target     bson.Timestamp // --until-caught-up: check the keys strictly before it; zero means not set yet

	mu   sync.Mutex
	stat status
}

// status is a snapshot of the loop for tests.
type status struct {
	counts
	queue       int
	inflight    int // batches being checked
	ckptWaiting int // of them, those that have read S1 and are waiting for the checkpoint
}

// New returns a verification of the source src against the target dst; one Run per instance.
func New(src, dst *mongo.Client, cfg Config) *Verifier {
	wake := make(chan struct{}, 1)
	return &Verifier{
		src: src, dst: dst, cfg: cfg,
		lim:  newLimiter(cfg.Rate, time.Now, time.After),
		ckpt: newMark(wake), stream: newMark(wake), wake: wake,
		q:        newQueue(cfg.Rate),
		created:  map[string]bool{},
		reported: -1,
	}
}

// Run performs the verification in the mode from Config. Canceling ctx after the verification loop
// has started is a normal finish: the position and the reports are written, there is no error,
// unless the final schema check fails; before the loop (schema, opening the stream) there is no
// result, so it is an error. The exception is --ids with unverified keys: it has no position, and no
// result either, so it is an error, and the keys are in the unverified report with the reason
// stopped.
func (v *Verifier) Run(ctx context.Context) (Report, error) {
	switch {
	case v.cfg.SchemaOnly:
		return v.runSchema(ctx)
	case v.cfg.IDs != "":
		return v.runIDs(ctx)
	}
	return v.runStream(ctx)
}

// runSchema does only the schema check.
func (v *Verifier) runSchema(ctx context.Context) (Report, error) {
	diffs, err := checkSchema(ctx, v.src, v.dst, v.cfg.DB, v.cfg.DstDB, nil)
	if err != nil {
		return Report{}, err
	}
	logSchema(diffs)
	rep := Report{Schema: diffs}
	logReport(rep)
	return rep, nil
}

// runStream checks the keys from the change stream, with a position file.
func (v *Verifier) runStream(ctx context.Context) (Report, error) {
	pos, unlock, err := v.openPosition()
	if err != nil {
		return Report{}, err
	}
	defer unlock()
	if pos == nil {
		if v.cfg.Since == 0 {
			return Report{}, ErrNoSince
		}
		pos = &position{ident: v.ident, Since: int64(v.cfg.Since)}
	}
	v.restore(pos)

	diffs, err := checkSchema(ctx, v.src, v.dst, v.cfg.DB, v.cfg.DstDB, v.created)
	if err != nil {
		return Report{}, err
	}
	logSchema(diffs)

	cs, err := v.openStream(ctx, v.token, v.since)
	if err != nil {
		return Report{}, err
	}
	err = v.loop(ctx, cs)
	v.save()
	if err != nil {
		return v.report(diffs), err
	}

	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalTimeout)
	defer cancel()
	// the final schema was not read: an error, without it code 0 would be based on the schema at the start
	final, err := v.finalSchema(fctx)
	if err == nil {
		diffs = final
		logSchema(diffs)
	} else {
		err = fmt.Errorf("final schema check: %w", err)
	}
	rep := v.report(diffs)
	logReport(rep)
	return rep, err
}

// openPosition takes the lock and reads the position file; without StateDir, neither of them. nil
// means that there is no position.
func (v *Verifier) openPosition() (_ *position, unlock func(), err error) {
	v.ident = ident{DB: v.cfg.DB, DstDB: v.cfg.DstDB, SrcCluster: statefile.ClusterKey(v.cfg.SrcURI)}
	if v.cfg.StateDir == "" {
		return nil, func() {}, nil
	}
	if v.files, v.ident.Cluster, err = positionPaths(v.cfg.StateDir, v.cfg.DstDB, v.cfg.DstURI); err != nil {
		return nil, nil, err
	}
	if unlock, err = lock(v.files.lock); err != nil {
		return nil, nil, err
	}
	pos, err := loadPosition(v.files, v.ident, v.cfg.Since != 0)
	if err != nil {
		unlock()
		return nil, nil, err
	}
	if pos == nil {
		return nil, unlock, nil
	}
	if v.cfg.Since != 0 {
		log.Warn().Str("file", v.files.position).Msg("--since is ignored: verification resumes from the position file")
	}
	// the reports are written as a whole: the previous entries go to the beginning
	if v.defects, err = loadReport(v.files.defects, pos.Counts.Defects, v.files.position); err == nil {
		v.unverified, err = loadReport(v.files.unverified, pos.Counts.Unverified, v.files.position)
	}
	if err != nil {
		unlock()
		return nil, nil, err
	}
	log.Info().Str("file", v.files.position).Int("pending", len(pos.Pending)).Msg("resuming verification from the position file")
	return pos, unlock, nil
}

// loadReport returns the report of the previous run; counted is the number of its entries by the
// counter of the position posPath. The reports are written before the position, so the file has at
// least min(counted, reportLimit) entries; fewer (there is no file, it is corrupt or truncated, or
// an entry was not added: report.add failed, only a WARN) is the error errReportIncomplete, and the
// file is not touched: a new report without these entries would leave their keys without --ids
// forever. A corrupt one with counted == 0 (the position has not counted its entries) is moved aside
// (statefile.MoveAside) with a WARN and is considered empty. One that was not read for another
// reason, or was not moved aside, is an error.
func loadReport(path string, counted int64, posPath string) (report, error) {
	r, err := readReport(path)
	switch {
	case errors.Is(err, errReportCorrupt) && counted == 0:
		to, mvErr := statefile.MoveAside(path, "corrupt")
		if mvErr != nil {
			return nil, fmt.Errorf("%w, but not moved aside: %w", err, mvErr)
		}
		log.Warn().Err(err).Str("file", path).Str("moved_to", to).
			Msg("verification report of the previous run is corrupt: moved aside, the new one starts empty")
		return nil, nil
	case err == nil:
		err = fmt.Errorf("%s: entries: %d", path, len(r))
	case !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, errReportCorrupt):
		return nil, err
	}
	if want := min(counted, reportLimit); int64(len(r)) < want {
		return nil, fmt.Errorf("%w (%d): %w; restore the file or start over by deleting %s",
			errReportIncomplete, want, err, posPath)
	}
	return r, nil
}

// restore transfers the position to the state of the loop.
func (v *Verifier) restore(pos *position) {
	v.since = uint32(pos.Since) //nolint:gosec // written from uint32
	v.token = pos.Token
	v.streamTime = pos.StreamTime
	if v.streamTime.IsZero() {
		v.streamTime = bson.Timestamp{T: v.since}
	}
	v.stream.set(v.streamTime)
	v.counts = pos.Counts
	for _, it := range pos.Pending {
		v.q.requeue(keyOf(it.ns, it.id), it)
	}
	for _, c := range pos.Created {
		v.created[c] = true
	}
}

// runIDs rechecks the keys from a report file. The stream is opened from the current moment and
// takes into account the events of these keys only: without them the verdict would not see the
// changes in the window (ABA) and would give a false defect.
func (v *Verifier) runIDs(ctx context.Context) (Report, error) {
	entries, err := readReport(v.cfg.IDs)
	if err != nil {
		return Report{}, err
	}
	for _, e := range entries {
		id, idErr := e.id()
		if idErr != nil {
			return Report{}, idErr
		}
		if !strings.HasPrefix(e.NS, v.cfg.DB+".") {
			return Report{}, fmt.Errorf("key %s in %s is not from database %s", e.NS, v.cfg.IDs, v.cfg.DB)
		}
		v.q.add(e.NS, id, bson.Timestamp{})
	}
	if v.cfg.StateDir != "" {
		// separate report files: the reports of the main verification are not overwritten
		if v.files, _, err = positionPaths(v.cfg.StateDir, v.cfg.DstDB, v.cfg.DstURI); err != nil {
			return Report{}, err
		}
		v.files.defects = strings.TrimSuffix(v.files.defects, ".defects.json") + ".ids.defects.json"
		v.files.unverified = strings.TrimSuffix(v.files.unverified, ".unverified.json") + ".ids.unverified.json"
	}
	log.Info().Str("file", v.cfg.IDs).Int("keys", v.q.len()).Msg("rechecking keys from the file")

	cs, err := v.openStream(ctx, nil, 0)
	if err != nil {
		return Report{}, err
	}
	err = v.loop(ctx, cs)
	left := v.q.len()
	if left > 0 && (err != nil || ctx.Err() != nil) {
		// --ids has no position file: the unverified keys go to the report both on cancellation and
		// on an error, otherwise they would be lost (the --ids file could itself be a previous .ids
		// report, and the write will overwrite it)
		v.stopped()
		if err == nil {
			err = fmt.Errorf("recheck stopped, unverified keys: %d: %w", left, ctx.Err())
		}
	}
	v.writeReports()
	rep := v.report(nil)
	if err == nil {
		logReport(rep)
	}
	return rep, err
}

// stopped makes the keys of the queue unverified with the reason reasonStopped: one log line instead
// of a WARN per key.
func (v *Verifier) stopped() {
	items := v.q.snapshot()
	for _, it := range items {
		v.counts.Unverified++
		if err := v.unverified.add(it.ns, it.id, reasonStopped, nil, nil); err != nil {
			log.Warn().Err(err).Msg("unverified key not added to the report")
		}
	}
	log.Warn().Int("keys", len(items)).Str("reason", reasonStopped).Msg("unverified")
}

// loop is the verification loop: stream events → queue, ready batches → check, verdicts → counters
// and reports. It exits on cancellation of ctx (without an error), at the end of the mode, or on a
// permanent error.
func (v *Verifier) loop(ctx context.Context, cs *mongo.ChangeStream) error {
	sctx, stopStream := context.WithCancel(ctx)
	events := make(chan streamMsg)
	streamDone := make(chan struct{})
	go func() {
		defer close(streamDone)
		readStream(sctx, cs, events)
	}()
	pollErr := make(chan error, 1)
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		v.pollCkpt(sctx, pollErr)
	}()
	defer func() {
		stopStream()
		<-streamDone
		<-pollDone
		_ = cs.Close(context.Background())
	}()

	wctx, stopWork := context.WithCancel(ctx)
	results := make(chan checked, maxInflight)
	inflight := 0
	defer func() {
		stopWork()
		for ; inflight > 0; inflight-- {
			v.drained(<-results)
		}
		v.publish(0)
	}()

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var pauseUntil time.Time
	lastLog, lastSave := time.Now(), time.Now()
	for {
		if pos, ok := v.ckpt.get(); ok && !time.Now().Before(pauseUntil) {
			for inflight < maxInflight {
				b, ready := v.q.next(pos)
				if !ready {
					break
				}
				inflight++
				go func() { results <- v.check(wctx, b) }()
			}
		}
		if v.finished(inflight) {
			return nil
		}
		v.publish(inflight)

		// when the queue is full, the stream is not read as long as no check needs its time
		var in <-chan streamMsg
		if !v.ended && (!v.q.full() || v.stream.waiting() > 0) {
			in = events
		}
		select {
		case <-ctx.Done():
			return nil
		case err := <-pollErr:
			return err
		case m := <-in:
			if err := v.onStream(m); err != nil {
				if ctx.Err() != nil {
					return nil // a stream error caused by the cancellation is a stop, not a failure
				}
				return err
			}
		case r := <-results:
			inflight--
			if r.err != nil {
				log.Warn().Err(r.err).Str("ns", r.b.ns).Msg("verification batch not checked, retrying")
				pauseUntil = time.Now().Add(retryPause)
				v.retry(r.b)
				continue
			}
			v.judge(r)
		case <-v.wake:
		case now := <-tick.C:
			if now.Sub(lastLog) >= logEvery {
				v.logProgress()
				lastLog = now
			}
			if now.Sub(lastSave) >= saveEvery {
				v.save()
				lastSave = now
			}
		}
	}
}

// finished reports whether the mode is complete: in --ids and after the end of the stream, the
// queue is empty; in --until-caught-up, all keys strictly before the checkpoint position that the
// verification stream has caught up with are checked.
func (v *Verifier) finished(inflight int) bool {
	ids := v.cfg.IDs != ""
	if (ids || v.ended) && v.q.len() == 0 && inflight == 0 {
		return true
	}
	if !v.cfg.UntilCaughtUp || ids {
		return false
	}
	if v.target.IsZero() {
		ck, ok := v.ckpt.get()
		if !ok || v.streamTime.Before(ck) {
			return false
		}
		v.target = ck
		log.Info().Uint32("ckpt_t", ck.T).Uint32("ckpt_i", ck.I).
			Msg("verification stream caught up with the checkpoint: waiting until the keys before it are checked")
	}
	return !v.q.anyBefore(v.target)
}

// checked is the result of checking a batch.
type checked struct {
	b         batch
	s1, d, s2 map[string]bson.Raw // by idKey
	t1, t2    bson.Timestamp
	err       error
}

// check checks a batch: S1 → checkpoint strictly past T1 → D → S2 → verification stream strictly
// past T2. The verdict is given by the loop: it needs the events of the keys from the stream.
func (v *Verifier) check(ctx context.Context, b batch) checked {
	r := checked{b: b}
	coll := strings.TrimPrefix(b.ns, v.cfg.DB+".")
	ids := make([]bson.RawValue, len(b.items))
	for i, it := range b.items {
		ids[i] = it.id
	}
	if r.err = v.lim.wait(ctx, len(ids)); r.err != nil {
		return r
	}
	if r.s1, r.t1, r.err = readDocs(ctx, v.src, v.cfg.DB, coll, ids); r.err != nil {
		r.err = fmt.Errorf("read source: %w", r.err)
		return r
	}
	if r.err = v.ckpt.waitAfter(ctx, r.t1); r.err != nil {
		return r
	}
	if r.d, _, r.err = readDocs(ctx, v.dst, v.cfg.DstDB, coll, ids); r.err != nil {
		r.err = fmt.Errorf("read target: %w", r.err)
		return r
	}
	if r.err = v.lim.wait(ctx, len(ids)); r.err != nil {
		return r
	}
	if r.s2, r.t2, r.err = readDocs(ctx, v.src, v.cfg.DB, coll, ids); r.err != nil {
		r.err = fmt.Errorf("read source: %w", r.err)
		return r
	}
	r.err = v.stream.waitAfter(ctx, r.t2)
	return r
}

// readDocs reads the documents ids of the collection db.coll from the primary with read concern
// majority. The documents are keyed by idKey: if the collation of the collection is not simple, $in
// on a string also returns documents with "equal" _id values, so matching is by exact bytes. The
// time is operationTime of the last response (a session without causal consistency).
func readDocs(ctx context.Context, c *mongo.Client, db, coll string, ids []bson.RawValue) (map[string]bson.Raw, bson.Timestamp, error) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	sess, err := c.StartSession(options.Session().SetCausalConsistency(false))
	if err != nil {
		return nil, bson.Timestamp{}, err
	}
	defer sess.EndSession(context.WithoutCancel(ctx))
	sctx := mongo.NewSessionContext(ctx, sess)
	cl := c.Database(db).Collection(coll, options.Collection().
		SetReadPreference(readpref.Primary()).
		SetReadConcern(readconcern.Majority()))
	cur, err := cl.Find(sctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}})
	if err != nil {
		return nil, bson.Timestamp{}, err
	}
	defer cur.Close(context.WithoutCancel(ctx)) //nolint:errcheck // the cursor has been read to the end, or the read already has an error
	docs := make(map[string]bson.Raw, len(ids))
	for cur.Next(sctx) {
		doc := bson.Raw(bytes.Clone(cur.Current))
		docs[idKey(doc.Lookup("_id"))] = doc
	}
	if err := cur.Err(); err != nil {
		return nil, bson.Timestamp{}, err
	}
	ot := sess.OperationTime()
	if ot == nil {
		return nil, bson.Timestamp{}, errors.New("no operationTime in the response")
	}
	return docs, *ot, nil
}

// judge gives the verdicts of a batch.
func (v *Verifier) judge(r checked) {
	for _, it := range r.b.items {
		if it.dropped {
			v.addUnverified(it.ns, it.id, v.q.done(it, hot, r.t1), nil, nil)
			continue
		}
		k := idKey(it.id)
		s1, d, s2 := r.s1[k], r.d[k], r.s2[k]
		res := verdict(s1, d, s2, v.q.eventIn(it, r.t1, r.t2))
		v.counts.Checked++
		switch res {
		case matched:
			v.counts.Matched++
		case defect:
			v.addDefect(r.b.ns, it.id, s1, d)
		case hot:
		}
		if reason := v.q.done(it, res, r.t1); reason != "" {
			v.addUnverified(it.ns, it.id, reason, s2, d)
		}
	}
}

// retry returns the keys of a batch that was not checked because of an error to the queue.
func (v *Verifier) retry(b batch) {
	for _, it := range b.items {
		if reason := v.q.back(it); reason != "" {
			v.addUnverified(it.ns, it.id, reason, nil, nil)
		}
	}
}

// drained handles a batch interrupted by the exit from the loop: its keys stay in the queue
// (snapshot will save them as waiting), the keys of a dropped collection are unverified.
func (v *Verifier) drained(r checked) {
	for _, it := range r.b.items {
		if it.dropped {
			v.addUnverified(it.ns, it.id, reasonDrop, nil, nil)
		}
	}
}

func (v *Verifier) addDefect(ns string, id bson.RawValue, src, dst bson.Raw) {
	v.counts.Defects++
	reason, diff := defectReason(src, dst)
	log.Error().Str("ns", ns).Str("id", idString(id)).Strs("diff", diff).Str("reason", reason).Msg("defect")
	if err := v.defects.add(ns, id, reason, src, dst); err != nil {
		log.Warn().Err(err).Msg("defect not added to the report")
	}
}

func (v *Verifier) addUnverified(ns string, id bson.RawValue, reason string, src, dst bson.Raw) {
	v.counts.Unverified++
	log.Warn().Str("ns", ns).Str("id", idString(id)).Str("reason", reason).Msg("unverified")
	if err := v.unverified.add(ns, id, reason, src, dst); err != nil {
		log.Warn().Err(err).Msg("unverified key not added to the report")
	}
}

// defectReason returns the reason of the defect for the report and the differing fields for the log.
func defectReason(src, dst bson.Raw) (reason string, diff []string) {
	switch {
	case dst == nil:
		return "missing on the target", nil
	case src == nil:
		return "extra on the target", nil
	}
	diff = diffFields(src, dst)
	if len(diff) == 0 {
		return "field order differs", nil
	}
	return "differs: " + strings.Join(diff, ", "), diff
}

// idString is _id in canonical extended JSON for the log.
func idString(id bson.RawValue) string {
	b, err := valueJSON(id)
	if err != nil {
		return id.String()
	}
	return string(b)
}

// save writes the reports, then the position file: the position must not count entries that are not
// in the reports (otherwise after a kill they would remain only in the counters, and --ids would
// not recheck them). In --ids it writes nothing: --ids has no position file, and a report without
// the keys of the queue would overwrite the --ids file (a previous .ids report), and after a kill
// those keys would be lost; the --ids reports are written by runIDs at the end.
func (v *Verifier) save() {
	if v.cfg.IDs != "" {
		return
	}
	if v.writeReports() {
		v.savePosition()
	}
}

// savePosition writes the position file; an error is a WARN: losing the position means going
// through the changes again, not losing defects.
func (v *Verifier) savePosition() {
	if v.files.position == "" {
		return
	}
	p := &position{
		ident: v.ident, Since: int64(v.since), Token: v.token, StreamTime: v.streamTime,
		Pending: v.q.snapshot(), Created: slices.Sorted(maps.Keys(v.created)), Counts: v.counts,
	}
	if err := writePosition(v.files.position, p); err != nil {
		log.Warn().Err(err).Msg("position file not written")
	}
}

// writeReports writes the reports if entries have been added since the last write; the first write
// is always done: it replaces the reports of the previous run. false means that a report was not
// written: the position file must not be written, the next write will repeat both files.
func (v *Verifier) writeReports() bool {
	n := len(v.defects) + len(v.unverified)
	if v.files.defects == "" || n == v.reported {
		return true
	}
	ok := true
	for path, r := range map[string]report{v.files.defects: v.defects, v.files.unverified: v.unverified} {
		if err := writeReport(path, r); err != nil {
			log.Warn().Err(err).Msg("verification report not written")
			ok = false
		}
	}
	if ok {
		v.reported = n
	}
	return ok
}

func (v *Verifier) report(schema []SchemaDiff) Report {
	return Report{
		counts: v.counts, Queue: v.q.len(), Schema: schema,
		DefectsFile: v.files.defects, UnverifiedFile: v.files.unverified,
	}
}

// publish updates the snapshot for tests.
func (v *Verifier) publish(inflight int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.stat = status{counts: v.counts, queue: v.q.len(), inflight: inflight}
}

func (v *Verifier) status() status {
	v.mu.Lock()
	s := v.stat
	v.mu.Unlock()
	s.ckptWaiting = v.ckpt.waiting()
	return s
}

// pollCkpt reads the checkpoint position every pollEvery and the source time every logEvery, until
// ctx is canceled. A checkpoint of another pair of databases is a permanent error in errc.
func (v *Verifier) pollCkpt(ctx context.Context, errc chan<- error) {
	t := time.NewTicker(pollEvery)
	defer t.Stop()
	var lastWarn, lastSrc time.Time
	for {
		pos, ok, err := v.readCkpt(ctx)
		now := time.Now()
		switch {
		case errors.Is(err, replicator.ErrDBMismatch):
			errc <- err
			return
		case err != nil && ctx.Err() == nil && now.Sub(lastWarn) >= warnEvery:
			log.Warn().Err(err).Msg("checkpoint not read, retrying")
			lastWarn = now
		case err == nil && !ok && now.Sub(lastWarn) >= warnEvery:
			log.Warn().Str("db", v.cfg.DstDB).
				Msg("no checkpoint on the target yet: waiting for the replicator (check that it is running for this target database)")
			lastWarn = now
		case ok:
			v.ckpt.set(pos)
		}
		if now.Sub(lastSrc) >= logEvery {
			if ts, srcErr := srcTime(ctx, v.src); srcErr == nil {
				v.srcNow.Store(&ts)
				lastSrc = now
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (v *Verifier) readCkpt(ctx context.Context) (bson.Timestamp, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	return replicator.AppliedPosition(ctx, v.dst, v.cfg.DB, v.cfg.DstDB)
}

// srcTime is the current time of the cluster: operationTime of the response to ping (no privileges needed).
func srcTime(ctx context.Context, c *mongo.Client) (bson.Timestamp, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	raw, err := c.Database("admin").RunCommand(ctx, bson.D{{Key: "ping", Value: 1}}).Raw()
	if err != nil {
		return bson.Timestamp{}, err
	}
	t, i, ok := raw.Lookup("operationTime").TimestampOK()
	if !ok {
		return bson.Timestamp{}, errors.New("no operationTime in the ping response")
	}
	return bson.Timestamp{T: t, I: i}, nil
}

func (v *Verifier) logProgress() {
	e := log.Info().
		Int64("checked", v.counts.Checked).Int64("matched", v.counts.Matched).
		Int64("defects", v.counts.Defects).Int64("unverified", v.counts.Unverified).
		Int("queue", v.q.len())
	if now := v.srcNow.Load(); now != nil {
		e = e.Dur("stream_lag", lagOf(*now, v.streamTime))
	}
	if ck, ok := v.ckpt.get(); ok {
		e = e.Dur("ckpt_lag", lagOf(v.streamTime, ck))
	}
	e.Msg("verification")
}

// lagOf returns by how many seconds behind lags behind ahead; if it does not lag, 0.
func lagOf(ahead, behind bson.Timestamp) time.Duration {
	if ahead.T <= behind.T {
		return 0
	}
	return time.Duration(ahead.T-behind.T) * time.Second
}

// logSchema logs the schema mismatches: defects as ERROR, known limitations as WARN.
func logSchema(diffs []SchemaDiff) {
	for _, d := range diffs {
		if d.Known {
			log.Warn().Str("ns", d.NS).Str("reason", d.Reason).Msg("schema: known limitation")
			continue
		}
		log.Error().Str("ns", d.NS).Str("reason", d.Reason).Msg("schema: mismatch")
	}
}

func logReport(r Report) {
	schema := 0
	for _, d := range r.Schema {
		if !d.Known {
			schema++
		}
	}
	log.Info().
		Int64("checked", r.Checked).Int64("matched", r.Matched).Int64("defects", r.Defects).
		Int64("unverified", r.Unverified).Int64("sampled_out", r.SampledOut).Int("queue", r.Queue).
		Int("schema_defects", schema).
		Str("defects_file", r.DefectsFile).Str("unverified_file", r.UnverifiedFile).
		Msg("verification result")
	if r.Defects > 0 && r.DefectsFile != "" {
		log.Error().Msg("defects found, recheck them with the option --ids and this report file: " + r.DefectsFile)
	}
}

// mark is a monotonic time mark that can be waited for.
type mark struct {
	mu      sync.Mutex
	ts      bson.Timestamp
	ok      bool
	ch      chan struct{} // closed when the mark advances
	waiters atomic.Int32
	wake    chan<- struct{} // wakes the loop when the mark advances and when there is a new waiter
}

func newMark(wake chan<- struct{}) *mark { return &mark{ch: make(chan struct{}), wake: wake} }

// set moves the mark forward; it does not move it back.
func (m *mark) set(ts bson.Timestamp) {
	m.mu.Lock()
	if m.ok && !ts.After(m.ts) {
		m.mu.Unlock()
		return
	}
	m.ts, m.ok = ts, true
	close(m.ch)
	m.ch = make(chan struct{})
	m.mu.Unlock()
	m.poke()
}

func (m *mark) get() (bson.Timestamp, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ts, m.ok
}

// waitAfter waits until the mark becomes strictly later than t.
func (m *mark) waitAfter(ctx context.Context, t bson.Timestamp) error {
	m.waiters.Add(1)
	defer m.waiters.Add(-1)
	m.poke()
	for {
		m.mu.Lock()
		if m.ok && m.ts.After(t) {
			m.mu.Unlock()
			return nil
		}
		ch := m.ch
		m.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// waiting returns how many goroutines are waiting for the mark.
func (m *mark) waiting() int { return int(m.waiters.Load()) }

func (m *mark) poke() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}
