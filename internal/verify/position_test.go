package verify

import (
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

// testIdent is the pair of databases and the clusters of the position in tests.
var testIdent = ident{DB: "src", DstDB: "dst", Cluster: "mongo-dst:27017", SrcCluster: "mongo-src:27017"}

// objectID is an ObjectId from a hex literal.
func objectID(t *testing.T, hex string) bson.ObjectID {
	t.Helper()
	id, err := bson.ObjectIDFromHex(hex)
	require.NoError(t, err, "bson.ObjectIDFromHex")
	return id
}

func decimal(t *testing.T, s string) bson.Decimal128 {
	t.Helper()
	d, err := bson.ParseDecimal128(s)
	require.NoError(t, err, "bson.ParseDecimal128")
	return d
}

// fillReport is a report after adding n entries with an int32 _id.
func fillReport(t *testing.T, n int) report {
	t.Helper()
	var r report
	for i := range n {
		require.NoError(t, r.add("src.c", rawID(t, int32(i)), "defect", nil, nil)) //nolint:gosec // n is within int32
	}
	return r
}

// testPaths returns the verification files in a temporary directory.
func testPaths(t *testing.T) paths {
	t.Helper()
	base := filepath.Join(t.TempDir(), "dst")
	return paths{position: base + ".json", lock: base + ".lock", defects: base + ".defects.json", unverified: base + ".unverified.json"}
}

// writeTestReports writes both reports of files with one entry.
func writeTestReports(t *testing.T, files paths) {
	t.Helper()
	require.NoError(t, writeReport(files.defects, fillReport(t, 1)), "defects")
	require.NoError(t, writeReport(files.unverified, fillReport(t, 1)), "unverified")
}

// assertMovedAside checks that each of files was moved aside exactly once with the given reason.
func assertMovedAside(t *testing.T, reason string, files ...string) {
	t.Helper()
	for _, path := range files {
		assert.NoFileExists(t, path)
		moved, _ := filepath.Glob(path + "." + reason + "-*")
		assert.Len(t, moved, 1, "files moved aside from %s", path)
	}
}

func TestPositionPaths(t *testing.T) {
	dir := t.TempDir()

	p, cluster, err := positionPaths(dir, "dst", "mongodb://mongo-dst:27017/?replicaSet=rs")

	require.NoError(t, err)
	assert.Equal(t, paths{
		position:   filepath.Join(dir, "verify", "dst.475b7295.json"),
		lock:       filepath.Join(dir, "verify", "dst.475b7295.lock"),
		defects:    filepath.Join(dir, "verify", "dst.475b7295.defects.json"),
		unverified: filepath.Join(dir, "verify", "dst.475b7295.unverified.json"),
	}, p)
	assert.Equal(t, "mongo-dst:27017", cluster)
	assert.DirExists(t, filepath.Join(dir, "verify"))
}

// After writing and reading, the keys match byte for byte: the type of _id is preserved, and so is
// the field order of a nested document.
func TestPositionRoundTrip(t *testing.T) {
	files := testPaths(t)
	want := &position{
		ident:      testIdent,
		Since:      1791900000,
		Token:      rawDoc(t, bson.D{{Key: "_data", Value: "8268F1A2B3000000012B042C0100296E5A1004"}}),
		StreamTime: bson.Timestamp{T: 1791900100, I: 3},
		Pending: []*item{
			{ns: "c1", id: rawID(t, objectID(t, "65a1b2c3d4e5f60718293a4b")), first: at(10), last: at(20), tries: 2},
			{ns: "c1", id: rawID(t, "\u0441\u0442\u0440\u043e\u043a\u0430"), first: at(11), last: at(11)},
			{ns: "c2", id: rawID(t, bson.D{{Key: "b", Value: int64(1)}, {Key: "a", Value: "x"}}), first: at(12), last: at(15)},
			{ns: "c2", id: rawID(t, decimal(t, "1.10")), first: at(13), last: at(13)},
		},
		Created: []string{"log"},
		Counts:  counts{Checked: 7, Matched: 4, Defects: 1, Unverified: 2, SampledOut: 3},
	}

	require.NoError(t, writePosition(files.position, want))
	got, err := loadPosition(files, testIdent, false)

	require.NoError(t, err)
	assert.Equal(t, want, got)
}

// A position without a token (the stream has not been started) and without keys.
func TestPositionRoundTripEmpty(t *testing.T) {
	files := testPaths(t)
	want := &position{ident: testIdent, Since: 1791900000, Pending: []*item{}}

	require.NoError(t, writePosition(files.position, want))
	got, err := loadPosition(files, testIdent, false)

	require.NoError(t, err)
	assert.Equal(t, want, got)
}

// Without --since the verification will not start (ErrNoSince): the reports of the previous
// verification stay.
func TestLoadPositionMissing(t *testing.T) {
	files := testPaths(t)
	writeTestReports(t, files)

	got, err := loadPosition(files, testIdent, false)

	require.NoError(t, err)
	assert.Nil(t, got)
	assert.FileExists(t, files.defects)
	assert.FileExists(t, files.unverified)
}

// Starting over with --since without a position (it was deleted) moves the reports of the previous
// verification aside: the first write of the new one would overwrite them.
func TestLoadPositionMissingFresh(t *testing.T) {
	files := testPaths(t)
	writeTestReports(t, files)

	got, err := loadPosition(files, testIdent, true)

	require.NoError(t, err)
	assert.Nil(t, got)
	assertMovedAside(t, "previous", files.defects, files.unverified)
}

// A corrupt file is moved aside together with the reports even without --since: the run then ends
// with ErrNoSince.
func TestLoadPositionCorrupt(t *testing.T) {
	for name, content := range map[string]string{
		"not JSON":      `{"db":`,
		"corrupt _id":   `{"pending":[{"ns":"c","id":{"$oid":"zz"}}]}`,
		"no _id":        `{"pending":[{"ns":"c"}]}`,
		"corrupt token": `{"token":{"_data":{"$numberInt":"x"}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			files := testPaths(t)
			require.NoError(t, os.WriteFile(files.position, []byte(content), 0o600))
			writeTestReports(t, files)

			got, err := loadPosition(files, testIdent, false)

			require.NoError(t, err)
			assert.Nil(t, got)
			assertMovedAside(t, "corrupt", files.position, files.defects, files.unverified)
		})
	}
}

// A position of another pair of databases or other clusters, with --since set, is moved aside
// together with the reports.
func TestLoadPositionMismatch(t *testing.T) {
	for name, written := range map[string]ident{
		"source database": {DB: "other", DstDB: "dst", Cluster: "mongo-dst:27017", SrcCluster: "mongo-src:27017"},
		"target database": {DB: "src", DstDB: "other", Cluster: "mongo-dst:27017", SrcCluster: "mongo-src:27017"},
		"target cluster":  {DB: "src", DstDB: "dst", Cluster: "other:27017", SrcCluster: "mongo-src:27017"},
		"source cluster":  {DB: "src", DstDB: "dst", Cluster: "mongo-dst:27017", SrcCluster: "other:27017"},
	} {
		t.Run(name, func(t *testing.T) {
			files := testPaths(t)
			require.NoError(t, writePosition(files.position, &position{ident: written, Since: 1791900000}))
			writeTestReports(t, files)

			got, err := loadPosition(files, testIdent, true)

			require.NoError(t, err)
			assert.Nil(t, got)
			assertMovedAside(t, "mismatch", files.position, files.defects, files.unverified)
		})
	}
}

// Without --since a position of another verification is an error, the files stay in place: a typo
// in --db or in a URI does not detach the real position.
func TestLoadPositionMismatchNoSince(t *testing.T) {
	files := testPaths(t)
	written := ident{DB: "other", DstDB: "dst", Cluster: "mongo-dst:27017", SrcCluster: "mongo-src:27017"}
	require.NoError(t, writePosition(files.position, &position{ident: written, Since: 1791900000}))
	writeTestReports(t, files)

	got, err := loadPosition(files, testIdent, false)

	require.ErrorIs(t, err, ErrPositionMismatch)
	assert.Nil(t, got)
	assert.FileExists(t, files.position)
	assert.FileExists(t, files.defects)
	assert.FileExists(t, files.unverified)
	moved, _ := filepath.Glob(files.position + ".mismatch-*")
	assert.Empty(t, moved, "files moved aside")
}

// A report entry is read back: _id byte for byte, the documents are canonical extended JSON, null
// means that there is no document.
func TestReportRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dst.defects.json")
	id := rawID(t, int64(42))
	var r report
	require.NoError(t, r.add("src.c", id, "defect", rawDoc(t, bson.D{{Key: "_id", Value: int64(42)}, {Key: "n", Value: int32(1)}}), nil))

	require.NoError(t, writeReport(path, r))
	got, err := readReport(path)

	require.NoError(t, err)
	require.Len(t, got, 1)
	src := `{"_id":{"$numberLong":"42"},"n":{"$numberInt":"1"}}`
	assert.Equal(t, reportEntry{NS: "src.c", ID: []byte(`{"$numberLong":"42"}`), Reason: "defect", Src: &src}, got[0])
	gotID, err := got[0].id()
	require.NoError(t, err)
	assert.Equal(t, id, gotID)
}

// The verification files are for the owner only: the reports contain documents of the databases.
func TestWriteReportPrivate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dst.defects.json")

	require.NoError(t, writeReport(path, nil))

	fi, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
}

// An empty report is "[]": the report of the previous run does not remain.
func TestWriteReportEmpty(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dst.defects.json")
	require.NoError(t, os.WriteFile(path, []byte(`[{"ns":"old"}]`), 0o600))

	require.NoError(t, writeReport(path, nil))

	b, err := os.ReadFile(path) //nolint:gosec // the path comes from t.TempDir
	require.NoError(t, err)
	assert.Equal(t, "[]", string(b))
}

// A document longer than reportDocMax is truncated to it, with "…" at the end.
func TestReportTruncatesDocument(t *testing.T) {
	var r report

	require.NoError(t, r.add("src.c", rawID(t, int32(1)), "defect",
		rawDoc(t, bson.D{{Key: "s", Value: strings.Repeat("a", 5000)}}), nil))

	require.Len(t, r, 1)
	require.NotNil(t, r[0].Src)
	assert.Len(t, *r[0].Src, reportDocMax)
	assert.Equal(t, `{"s":"aaa`, (*r[0].Src)[:9])
	assert.Equal(t, "a…", (*r[0].Src)[reportDocMax-4:])
}

func TestReportLimit(t *testing.T) {
	r := fillReport(t, reportLimit+5)

	assert.Len(t, r, reportLimit)
}

func TestTruncate(t *testing.T) {
	for name, tc := range map[string]struct {
		s    string
		n    int
		want string
	}{
		"shorter than the limit":        {s: "abc", n: 4, want: "abc"},
		"exactly the limit":             {s: "\u0430\u0431\u0432", n: 6, want: "\u0430\u0431\u0432"},
		"cut at a rune boundary":        {s: "\u0430\u0431\u0432", n: 5, want: "\u0430…"},
		"cut in the middle of a letter": {s: "\u0430\u0431\u0432\u0433", n: 6, want: "\u0430…"},
		"ASCII":                         {s: "abcdef", n: 5, want: "ab…"},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, truncate(tc.s, tc.n))
		})
	}
}

// The verification files are in the subdirectory verify/: the traffic summary counts only the state
// file of the replicator.
func TestSummarySkipsVerifyDir(t *testing.T) {
	dir := t.TempDir()
	statePath, _ := statefile.Path(dir, "dst", "mongodb://mongo-dst:27017")
	require.NoError(t, statefile.Write(statePath, statefile.State{DB: "src", DstDB: "dst", UpdatedAt: time.Now()}))
	p, _, err := positionPaths(dir, "dst", "mongodb://mongo-dst:27017")
	require.NoError(t, err)
	require.NoError(t, writePosition(p.position, &position{ident: testIdent, Since: 1791900000}))
	require.NoError(t, writeReport(p.defects, nil))

	m, err := statefile.Summary(dir, time.Now(), time.Minute)

	require.NoError(t, err)
	assert.Equal(t, 1, m.Processes, "state files in the summary")
}
