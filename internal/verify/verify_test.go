package verify

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sergey-frv/mongo-replicator/internal/statefile"
)

// A mark equal to T1 does not end the wait: a group of events with the same time may be applied only in part.
func TestMarkWaitAfterEqual(t *testing.T) {
	m := newMark(make(chan struct{}, 1))
	m.set(at(10))
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err := m.waitAfter(ctx, at(10))

	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestMarkWaitAfterLater(t *testing.T) {
	m := newMark(make(chan struct{}, 1))
	m.set(at(11))

	err := m.waitAfter(context.Background(), at(10))

	assert.NoError(t, err)
}

func TestMarkSetBackward(t *testing.T) {
	m := newMark(make(chan struct{}, 1))
	m.set(at(11))

	m.set(at(5))

	got, ok := m.get()
	assert.True(t, ok, "the mark is set")
	assert.Equal(t, at(11), got)
}

// A waiter is visible in waiting and wakes the loop; an advance of the mark past T1 lets it go.
func TestMarkWaiting(t *testing.T) {
	wake := make(chan struct{}, 1)
	m := newMark(wake)
	done := make(chan error, 1)
	go func() { done <- m.waitAfter(context.Background(), at(10)) }()
	require.Eventually(t, func() bool { return m.waiting() == 1 }, time.Second, 10*time.Millisecond, "the waiter is counted")

	m.set(at(11))

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		require.FailNow(t, "the wait was not released when the mark moved")
	}
	assert.Len(t, wake, 1, "the loop is woken up")
	assert.Equal(t, 0, m.waiting())
}

// writeIDs is a report file with an entry of ns and _id in the form of the extended JSON idJSON.
func writeIDs(t *testing.T, ns, idJSON string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "defects.json")
	require.NoError(t, writeReport(path, report{{NS: ns, ID: json.RawMessage(idJSON), Reason: "missing on the target"}}))
	return path
}

// A key from the --ids file is from another database: an error before connecting to the stream.
func TestRunIDsOtherDB(t *testing.T) {
	v := unitVerifier(Config{IDs: writeIDs(t, "other.items", `1`)})

	_, err := v.Run(context.Background())

	assert.ErrorContains(t, err, "is not from database db")
}

func TestRunIDsBadID(t *testing.T) {
	v := unitVerifier(Config{IDs: writeIDs(t, "db.items", `{"$oid":"zz"}`)})

	_, err := v.Run(context.Background())

	assert.ErrorContains(t, err, "_id of key db.items")
}

// Resuming from the position file: the reports of the previous run are loaded, and writing the
// position adds the new entries to them instead of overwriting them.
func TestOpenPositionKeepsReports(t *testing.T) {
	const dstURI = "mongodb://mongo-dst:27017"
	cfg := Config{SrcURI: "mongodb://mongo-src:27017", DstURI: dstURI, StateDir: t.TempDir()}
	v := unitVerifier(cfg)
	files, cluster, err := positionPaths(cfg.StateDir, "db", dstURI)
	require.NoError(t, err)
	written := ident{DB: "db", DstDB: "db", Cluster: cluster, SrcCluster: statefile.ClusterKey(cfg.SrcURI)}
	require.NoError(t, writePosition(files.position, &position{ident: written, Since: 1791900000}))
	require.NoError(t, writeReport(files.defects, report{{NS: "db.items", ID: json.RawMessage(`{"$numberInt":"1"}`), Reason: "missing on the target"}}))
	pos, unlock, err := v.openPosition()
	require.NoError(t, err)
	defer unlock()
	require.NotNil(t, pos, "position of the previous run")

	v.addDefect("db.items", rawID(t, int32(2)), nil, rawDoc(t, bson.D{{Key: "_id", Value: int32(2)}}))
	v.save()

	got, err := readReport(files.defects)
	require.NoError(t, err)
	assert.Equal(t, []string{`{"$numberInt":"1"}`, `{"$numberInt":"2"}`}, []string{string(got[0].ID), string(got[1].ID)})
}

// A corrupt report of the previous run whose entries the position has not counted is moved aside,
// not overwritten.
func TestOpenPositionCorruptReport(t *testing.T) {
	const dstURI = "mongodb://mongo-dst:27017"
	cfg := Config{SrcURI: "mongodb://mongo-src:27017", DstURI: dstURI, StateDir: t.TempDir()}
	v := unitVerifier(cfg)
	files, cluster, err := positionPaths(cfg.StateDir, "db", dstURI)
	require.NoError(t, err)
	written := ident{DB: "db", DstDB: "db", Cluster: cluster, SrcCluster: statefile.ClusterKey(cfg.SrcURI)}
	require.NoError(t, writePosition(files.position, &position{ident: written, Since: 1791900000}))
	require.NoError(t, os.WriteFile(files.defects, []byte(`[{"ns":`), 0o600))

	pos, unlock, err := v.openPosition()

	require.NoError(t, err)
	defer unlock()
	assert.NotNil(t, pos, "position of the previous run")
	assert.Empty(t, v.defects)
	assert.NoFileExists(t, files.defects)
	moved, _ := filepath.Glob(files.defects + ".corrupt-*")
	require.Len(t, moved, 1, "report moved aside")
	b, err := os.ReadFile(moved[0]) //nolint:gosec // the path comes from t.TempDir
	require.NoError(t, err)
	assert.Equal(t, `[{"ns":`, string(b))
}

// There is no report, but the counters of the position have counted its entries (the reports are
// written before the position, the file was deleted): an error, a new empty report would leave them
// without --ids forever.
func TestOpenPositionMissingReport(t *testing.T) {
	const dstURI = "mongodb://mongo-dst:27017"
	cfg := Config{SrcURI: "mongodb://mongo-src:27017", DstURI: dstURI, StateDir: t.TempDir()}
	v := unitVerifier(cfg)
	files, cluster, err := positionPaths(cfg.StateDir, "db", dstURI)
	require.NoError(t, err)
	written := ident{DB: "db", DstDB: "db", Cluster: cluster, SrcCluster: statefile.ClusterKey(cfg.SrcURI)}
	require.NoError(t, writePosition(files.position, &position{ident: written, Since: 1791900000, Counts: counts{Defects: 1}}))
	require.NoError(t, writeReport(files.unverified, nil))

	_, _, err = v.openPosition()

	require.ErrorIs(t, err, errReportIncomplete)
	assert.FileExists(t, files.position, "position is not touched")
}

// The report has fewer entries than the counters of the position have counted: an error, the file
// is not touched: moving it aside or overwriting it would leave the counted keys without --ids.
func TestOpenPositionIncompleteReport(t *testing.T) {
	for _, tc := range []struct {
		name, content string
	}{
		{name: "corrupt", content: `[{"ns":`},
		{name: "shorter than the counter", content: `[{"ns":"db.items","id":{"$numberInt":"1"},"reason":"missing on the target","src":null,"dst":null}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const dstURI = "mongodb://mongo-dst:27017"
			cfg := Config{SrcURI: "mongodb://mongo-src:27017", DstURI: dstURI, StateDir: t.TempDir()}
			v := unitVerifier(cfg)
			files, cluster, err := positionPaths(cfg.StateDir, "db", dstURI)
			require.NoError(t, err)
			written := ident{DB: "db", DstDB: "db", Cluster: cluster, SrcCluster: statefile.ClusterKey(cfg.SrcURI)}
			require.NoError(t, writePosition(files.position, &position{ident: written, Since: 1791900000, Counts: counts{Defects: 2}}))
			require.NoError(t, os.WriteFile(files.defects, []byte(tc.content), 0o600))

			_, _, err = v.openPosition()

			require.ErrorIs(t, err, errReportIncomplete)
			b, err := os.ReadFile(files.defects)
			require.NoError(t, err)
			assert.Equal(t, tc.content, string(b), "report is not touched")
		})
	}
}

// The counter of the position is greater than the report limit: a report that is full by its limit is enough.
func TestLoadReportAtLimit(t *testing.T) {
	const entry = `{"ns":"db.items","id":{"$numberInt":"1"},"reason":"missing on the target","src":null,"dst":null}`
	path := filepath.Join(t.TempDir(), "dst.defects.json")
	require.NoError(t, os.WriteFile(path, []byte("["+strings.Repeat(entry+",", reportLimit-1)+entry+"]"), 0o600))

	r, err := loadReport(path, reportLimit+5, "dst.json")

	require.NoError(t, err)
	assert.Len(t, r, 10_000)
}

// A report that could not be read for a reason other than its content is an error: the file is not
// overwritten.
func TestOpenPositionUnreadableReport(t *testing.T) {
	const dstURI = "mongodb://mongo-dst:27017"
	cfg := Config{SrcURI: "mongodb://mongo-src:27017", DstURI: dstURI, StateDir: t.TempDir()}
	v := unitVerifier(cfg)
	files, cluster, err := positionPaths(cfg.StateDir, "db", dstURI)
	require.NoError(t, err)
	written := ident{DB: "db", DstDB: "db", Cluster: cluster, SrcCluster: statefile.ClusterKey(cfg.SrcURI)}
	require.NoError(t, writePosition(files.position, &position{ident: written, Since: 1791900000}))
	require.NoError(t, os.Mkdir(files.unverified, 0o750), "a directory instead of a file: reading fails")

	_, _, err = v.openPosition()

	require.Error(t, err)
	assert.DirExists(t, files.unverified)
}

// reportFailVerifier is a verification with a defect whose report cannot be written: the directory
// of the defects report does not exist. It also returns this directory.
func reportFailVerifier(t *testing.T) (v *Verifier, missing string) {
	t.Helper()
	dir := t.TempDir()
	missing = filepath.Join(dir, "missing")
	v = unitVerifier(Config{})
	v.files = paths{
		position:   filepath.Join(dir, "p.json"),
		defects:    filepath.Join(missing, "p.defects.json"),
		unverified: filepath.Join(dir, "p.unverified.json"),
	}
	v.addDefect("db.items", rawID(t, int32(1)), nil, rawDoc(t, bson.D{{Key: "_id", Value: int32(1)}}))
	return v, missing
}

// The report was not written, so the position file is not written: it would count entries that are
// not in the reports.
func TestSaveReportFailed(t *testing.T) {
	v, _ := reportFailVerifier(t)

	v.save()

	assert.NoFileExists(t, v.files.position)
}

// After a failed write the next one repeats the reports, although there are no new entries.
func TestSaveRetriesReports(t *testing.T) {
	v, missing := reportFailVerifier(t)
	v.save()
	require.NoError(t, os.Mkdir(missing, 0o700))

	v.save()

	assert.FileExists(t, v.files.defects)
	assert.FileExists(t, v.files.position)
}

// In --ids the write by the timer does not touch the reports: the --ids file could be a previous
// .ids report, and a report without the keys of the queue would overwrite them before the end of
// the recheck.
func TestSaveIDsKeepsReports(t *testing.T) {
	dir := t.TempDir()
	v := unitVerifier(Config{IDs: filepath.Join(dir, "p.ids.defects.json")})
	v.files = paths{defects: v.cfg.IDs, unverified: filepath.Join(dir, "p.ids.unverified.json")}
	require.NoError(t, writeReport(v.files.defects, report{{NS: "db.items", ID: json.RawMessage(`{"$numberInt":"1"}`), Reason: "missing on the target"}}))
	v.addDefect("db.items", rawID(t, int32(2)), nil, rawDoc(t, bson.D{{Key: "_id", Value: int32(2)}}))

	v.save()

	got, err := readReport(v.files.defects)
	require.NoError(t, err)
	assert.Equal(t, []string{`{"$numberInt":"1"}`}, []string{string(got[0].ID)}, "--ids file before the write at the end of runIDs")
	assert.NoFileExists(t, v.files.unverified)
}
