package verify

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sergey-frv/mongo-replicator/internal/statefile"
)

var (
	// ErrLocked means that the position file is held by another verification process.
	ErrLocked = errors.New("verification of this database is already running")
	// ErrPositionMismatch means that the position file was written for another pair of databases or
	// other clusters, and --since is not set: the file is not moved aside.
	ErrPositionMismatch = errors.New("position file belongs to another pair of databases or to other clusters")
	// errReportCorrupt means that the report file cannot be parsed as JSON.
	errReportCorrupt = errors.New("verification report is corrupt")
	// errReportIncomplete means that the report (no file, corrupt, truncated) has fewer entries
	// than the counters of the position have counted.
	errReportIncomplete = errors.New("verification report has fewer entries than the position has counted")
)

const (
	// reportLimit is the limit of entries in a report file; the counter in the position is complete.
	reportLimit = 10_000
	// reportDocMax is the limit of the extended JSON of a document in a report, in bytes.
	reportDocMax = 4 << 10
	// filePerm is the mode of the verification files: the reports contain documents of the
	// databases, and the summary of the replicator does not read the files of verify/, so the group
	// of a shared --state-dir does not need them.
	filePerm = 0o600
)

// paths holds the verification files of one target database in <state-dir>/verify/. A subdirectory,
// not the root of --state-dir: a file with the name of the state file would be loaded and
// overwritten by the replicator, and statefile.Summary would count it as a process (it skips
// directories).
type paths struct {
	position   string // <name>.json
	lock       string // <name>.lock
	defects    string // <name>.defects.json
	unverified string // <name>.unverified.json
}

// positionPaths returns the verification files of the database dstDB of the target dstURI and the
// key of the target cluster; the directory is created. The name is statefile.Name without ".json".
func positionPaths(stateDir, dstDB, dstURI string) (paths, string, error) {
	dir := filepath.Join(stateDir, "verify")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return paths{}, "", fmt.Errorf("verification directory: %w", err)
	}
	name, cluster := statefile.Name(dstDB, dstURI)
	base := filepath.Join(dir, strings.TrimSuffix(name, ".json"))
	return paths{
		position:   base + ".json",
		lock:       base + ".lock",
		defects:    base + ".defects.json",
		unverified: base + ".unverified.json",
	}, cluster, nil
}

// ident is the pair of databases and the clusters the position was written for. The stream token
// belongs to the source, so its cluster matters too.
type ident struct {
	DB         string `json:"db"`
	DstDB      string `json:"dst_db"`
	Cluster    string `json:"cluster"`
	SrcCluster string `json:"src_cluster"`
}

// counts holds the verification counters accumulated over all runs.
type counts struct {
	Checked    int64 `json:"checked"`
	Matched    int64 `json:"matched"`
	Defects    int64 `json:"defects"`
	Unverified int64 `json:"unverified"`
	SampledOut int64 `json:"sampled_out"`
}

// position is the state of the verification for resuming after a restart.
type position struct {
	ident
	Since      int64          // --since of the first run, unix seconds
	Token      bson.Raw       // token of the verification stream; nil means the stream has not been started
	StreamTime bson.Timestamp // time of the last stream token; it advances without events too
	Pending    []*item        // unchecked keys
	Created    []string       // collections created in the stream (schema check)
	Counts     counts
}

// jsonTS is a bson.Timestamp in the position file.
type jsonTS struct {
	T uint32 `json:"t"`
	I uint32 `json:"i"`
}

func tsJSON(t bson.Timestamp) jsonTS { return jsonTS{T: t.T, I: t.I} }
func (t jsonTS) ts() bson.Timestamp  { return bson.Timestamp{T: t.T, I: t.I} }

// pendingJSON is an unchecked key in the position file.
type pendingJSON struct {
	NS    string          `json:"ns"`
	ID    json.RawMessage `json:"id"`
	First jsonTS          `json:"first"`
	Last  jsonTS          `json:"last"`
	Tries int             `json:"tries"`
}

// positionJSON is the position file.
type positionJSON struct {
	ident
	Since      int64           `json:"since"`
	Token      json.RawMessage `json:"token,omitempty"`
	StreamTime jsonTS          `json:"stream_time"`
	Pending    []pendingJSON   `json:"pending"`
	Created    []string        `json:"created,omitempty"`
	Counts     counts          `json:"counts"`
}

// valueJSON is a value in canonical extended JSON: the type is preserved ($numberInt, $numberLong,
// $oid…), and after reading with valueFromJSON the key matches byte for byte.
func valueJSON(v bson.RawValue) (json.RawMessage, error) {
	b, err := bson.MarshalExtJSON(bson.D{{Key: "v", Value: v}}, true, false)
	if err != nil {
		return nil, err
	}
	var w struct {
		V json.RawMessage `json:"v"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return nil, err
	}
	return w.V, nil
}

// valueFromJSON is a value from canonical extended JSON (valueJSON).
func valueFromJSON(m json.RawMessage) (bson.RawValue, error) {
	var doc bson.Raw
	if err := bson.UnmarshalExtJSON([]byte(`{"v":`+string(m)+`}`), true, &doc); err != nil {
		return bson.RawValue{}, err
	}
	return doc.LookupErr("v")
}

// writePosition replaces the whole position file (statefile.WriteJSON).
func writePosition(path string, p *position) error {
	f := positionJSON{
		ident: p.ident, Since: p.Since, StreamTime: tsJSON(p.StreamTime),
		Pending: make([]pendingJSON, 0, len(p.Pending)), Created: p.Created, Counts: p.Counts,
	}
	if p.Token != nil {
		tok, err := bson.MarshalExtJSON(p.Token, true, false)
		if err != nil {
			return fmt.Errorf("position file: token: %w", err)
		}
		f.Token = tok
	}
	for _, it := range p.Pending {
		id, err := valueJSON(it.id)
		if err != nil {
			return fmt.Errorf("position file: _id: %w", err)
		}
		f.Pending = append(f.Pending, pendingJSON{
			NS: it.ns, ID: id, First: tsJSON(it.first), Last: tsJSON(it.last), Tries: it.tries,
		})
	}
	if err := statefile.WriteJSON(path, f, filePerm); err != nil {
		return fmt.Errorf("position file: %w", err)
	}
	return nil
}

// parsePosition parses the position file; an error means that the file is corrupt.
func parsePosition(b []byte) (*position, error) {
	var f positionJSON
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, err
	}
	p := &position{
		ident: f.ident, Since: f.Since, StreamTime: f.StreamTime.ts(),
		Pending: make([]*item, 0, len(f.Pending)), Created: f.Created, Counts: f.Counts,
	}
	if f.Token != nil {
		if err := bson.UnmarshalExtJSON(f.Token, true, &p.Token); err != nil {
			return nil, fmt.Errorf("token: %w", err)
		}
	}
	for _, pj := range f.Pending {
		id, err := valueFromJSON(pj.ID)
		if err != nil {
			return nil, fmt.Errorf("_id of key %s: %w", pj.NS, err)
		}
		p.Pending = append(p.Pending, &item{
			ns: pj.NS, id: id, first: pj.First.ts(), last: pj.Last.ts(), tries: pj.Tries,
		})
	}
	return p, nil
}

// loadPosition reads the verification position files.position for want. nil without an error means
// that there is no position: there is no file, or it is corrupt, or (with fresh: --since is set) it
// was written for another pair of databases or other clusters; then it is moved aside
// (statefile.MoveAside) with a WARN, and the verification starts from --since; without --since the
// run then ends with ErrNoSince. Without fresh, a file of another verification is
// ErrPositionMismatch, and the file stays: a typo in the options does not detach the position. A
// file that was not moved aside is an error: the next write would overwrite it. Starting over (the
// position was moved aside, or there is none with fresh) also moves the reports of the previous
// verification aside (moveReportsAside).
func loadPosition(files paths, want ident, fresh bool) (*position, error) {
	b, err := os.ReadFile(files.position)
	if errors.Is(err, fs.ErrNotExist) {
		if !fresh {
			return nil, nil // without --since the verification will not start (ErrNoSince): do not touch the reports
		}
		return nil, moveReportsAside(files, "previous")
	}
	if err != nil {
		return nil, fmt.Errorf("position file: %w", err)
	}
	p, err := parsePosition(b)
	var reason, msg string
	switch {
	case err != nil:
		reason, msg = "corrupt", "position file is corrupt"
	case p.ident != want && !fresh:
		return nil, fmt.Errorf("%w: %s: %q → %q (target %s, source %s)",
			ErrPositionMismatch, files.position, p.DB, p.DstDB, p.Cluster, p.SrcCluster)
	case p.ident != want:
		reason, msg = "mismatch", fmt.Sprintf("position file belongs to %q → %q (target %s, source %s)",
			p.DB, p.DstDB, p.Cluster, p.SrcCluster)
	default:
		return p, nil
	}
	// the reports are moved before the position: a report that was not moved aside leaves the
	// position in place, and the next run will repeat the move
	if mvErr := moveReportsAside(files, reason); mvErr != nil {
		return nil, mvErr
	}
	to, mvErr := statefile.MoveAside(files.position, reason)
	if mvErr != nil {
		return nil, fmt.Errorf("%s, but not moved aside: %w", msg, mvErr)
	}
	log.Warn().Err(err).Str("file", files.position).Str("moved_to", to).Msg(msg + ": moved aside, the verification starts over and needs --since")
	return nil, nil
}

// moveReportsAside moves the reports of the previous verification aside with the given reason: a
// new verification writes the reports from scratch, and the first write would overwrite entries
// that are nowhere else (their keys are only for --ids). If there is no report, it is skipped; one
// that was not moved aside is an error.
func moveReportsAside(files paths, reason string) error {
	for _, path := range []string{files.defects, files.unverified} {
		to, err := statefile.MoveAside(path, reason)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("previous verification report not moved aside: %w", err)
		}
		log.Warn().Str("file", path).Str("moved_to", to).Msg("previous verification report moved aside")
	}
	return nil
}

// reportEntry is an entry of a report file (defects or unverified keys). The documents are in canonical
// extended JSON (the difference in types is visible), truncated to reportDocMax; null means that
// there is no document.
type reportEntry struct {
	NS     string          `json:"ns"`
	ID     json.RawMessage `json:"id"`
	Reason string          `json:"reason"`
	Src    *string         `json:"src"`
	Dst    *string         `json:"dst"`
}

// report holds the entries of one report file, at most reportLimit.
type report []reportEntry

// add adds an entry if the limit has not been reached.
func (r *report) add(ns string, id bson.RawValue, reason string, src, dst bson.Raw) error {
	if len(*r) >= reportLimit {
		return nil
	}
	idJSON, err := valueJSON(id)
	if err != nil {
		return fmt.Errorf("verification report: _id: %w", err)
	}
	e := reportEntry{NS: ns, ID: idJSON, Reason: reason}
	if e.Src, err = docJSON(src); err != nil {
		return fmt.Errorf("verification report: source document: %w", err)
	}
	if e.Dst, err = docJSON(dst); err != nil {
		return fmt.Errorf("verification report: target document: %w", err)
	}
	*r = append(*r, e)
	return nil
}

// docJSON is a document in canonical extended JSON, truncated to reportDocMax bytes; nil means that
// there is no document.
func docJSON(d bson.Raw) (*string, error) {
	if d == nil {
		return nil, nil
	}
	b, err := bson.MarshalExtJSON(d, true, false)
	if err != nil {
		return nil, err
	}
	s := truncate(string(b), reportDocMax)
	return &s, nil
}

// truncate cuts s to n bytes at a rune boundary, with "…" at the end.
func truncate(s string, n int) string {
	const more = "…"
	if len(s) <= n {
		return s
	}
	cut := n - len(more)
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + more
}

// writeReport replaces the whole report file; an empty report is "[]", so that the report of the
// previous run does not remain.
func writeReport(path string, r report) error {
	if r == nil {
		r = report{}
	}
	if err := statefile.WriteJSON(path, r, filePerm); err != nil {
		return fmt.Errorf("verification report: %w", err)
	}
	return nil
}

// readReport reads a report file (for --ids).
func readReport(path string) (report, error) {
	b, err := os.ReadFile(path) //nolint:gosec // the path comes from --ids
	if err != nil {
		return nil, fmt.Errorf("verification report: %w", err)
	}
	var r report
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, fmt.Errorf("%w %s: %v", errReportCorrupt, path, err)
	}
	return r, nil
}

// id is the _id of the report entry.
func (e reportEntry) id() (bson.RawValue, error) {
	id, err := valueFromJSON(e.ID)
	if err != nil {
		return bson.RawValue{}, fmt.Errorf("verification report: _id of key %s: %w", e.NS, err)
	}
	return id, nil
}
