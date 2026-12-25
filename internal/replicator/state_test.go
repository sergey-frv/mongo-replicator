package replicator

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sergey-frv/mongo-replicator/internal/statefile"
	"github.com/sergey-frv/mongo-replicator/internal/traffic"
)

// newState is a replicator with a state file in dir (without clusters: startState does not touch them).
func newState(t *testing.T, dir string, tr *traffic.Counters) *Replicator {
	t.Helper()
	quietLog(t)
	path, cluster := statefile.Path(dir, "app", "mongodb://h1")
	r := New(nil, nil, Config{DB: "src", DstDB: "app", Traffic: tr, StateFile: path, StateDir: dir, Cluster: cluster})
	now := time.Now()
	r.leaseOK.Store(&now)
	t.Cleanup(func() { r.stopState() })
	return r
}

func TestStartStateNoFile(t *testing.T) {
	dir := t.TempDir()
	tr := &traffic.Counters{}
	tr.SrcIn.Store(5)
	r := newState(t, dir, tr)

	r.startState()
	s, err := statefile.Load(r.cfg.StateFile)

	require.NoError(t, err, "the first write comes right after loading")
	assert.Equal(t, statefile.State{DB: "src", DstDB: "app", Cluster: "h1:27017", Owner: r.owner,
		StartedAt: r.Status().Started.UTC(), UpdatedAt: s.UpdatedAt, Traffic: traffic.Info{SrcIn: 5}},
		s)
	assert.WithinDuration(t, time.Now(), s.UpdatedAt, 5*time.Second)
	assert.True(t, r.stopState(), "the writer is running")
	assert.False(t, r.stopState(), "a repeated stop is harmless")
}

func TestStartStateContinues(t *testing.T) {
	dir := t.TempDir()
	tr := &traffic.Counters{}
	r := newState(t, dir, tr)
	require.NoError(t, statefile.Write(r.cfg.StateFile, statefile.State{DB: "src", DstDB: "app", Cluster: "h1:27017",
		Owner: "old:1:00000000", Traffic: traffic.Info{SrcIn: 100, SrcOut: 200, DstIn: 300, DstOut: 400}}))

	r.startState()
	tr.DstOut.Store(7)
	r.stopState()
	r.writeStateFile()
	s, err := statefile.Load(r.cfg.StateFile)

	require.NoError(t, err)
	assert.Equal(t, traffic.Info{SrcIn: 100, SrcOut: 200, DstIn: 300, DstOut: 407}, s.Traffic, "counting continues from the previous value")
	assert.Equal(t, r.owner, s.Owner)
}

// The writer updates the file by itself, without Run, while the lease is fresh.
func TestStartStateWriter(t *testing.T) {
	tr := &traffic.Counters{}
	r := newState(t, t.TempDir(), tr)
	r.stateEvery = 10 * time.Millisecond
	path := r.cfg.StateFile

	r.startState()
	tr.SrcIn.Store(42)

	require.Eventually(t, func() bool {
		s, err := statefile.Load(path)
		return err == nil && s.Traffic.SrcIn == 42
	}, 5*time.Second, 10*time.Millisecond, "the writer wrote the counters to the file")
}

// With a stale lease the writer does not touch the file: another process on this machine could have
// taken the database and be writing to the same file.
func TestStartStateWriterStaleLease(t *testing.T) {
	tr := &traffic.Counters{}
	r := newState(t, t.TempDir(), tr)
	r.stateEvery = 10 * time.Millisecond
	path := r.cfg.StateFile
	r.startState()
	stale := time.Now().Add(-r.leaseTTL)
	r.leaseOK.Store(&stale)
	require.NoError(t, statefile.Write(path, statefile.State{DB: "src", DstDB: "app", Cluster: "h1:27017",
		Owner: "other:1:00000000", Traffic: traffic.Info{SrcIn: 1000}}))

	tr.SrcIn.Store(42)

	assert.Never(t, func() bool {
		s, err := statefile.Load(path)
		return err != nil || s.Owner != "other:1:00000000"
	}, 100*time.Millisecond, 10*time.Millisecond, "the file of another process is not overwritten")
	s, err := statefile.Load(path)
	require.NoError(t, err)
	assert.Equal(t, "other:1:00000000", s.Owner, "the file of another process is not overwritten")
}

// The lease is stale by the time of the load (the process stood still after the acquisition): the
// file is neither read nor written, the load happens on the next call with a fresh lease.
func TestStartStateStaleLease(t *testing.T) {
	r := newState(t, t.TempDir(), &traffic.Counters{})
	other := statefile.State{DB: "src", DstDB: "app", Cluster: "h1:27017", Owner: "other:1:00000000",
		Traffic: traffic.Info{SrcIn: 1000}}
	require.NoError(t, statefile.Write(r.cfg.StateFile, other))
	stale := time.Now().Add(-r.leaseTTL)
	r.leaseOK.Store(&stale)

	r.startState()
	s, err := statefile.Load(r.cfg.StateFile)

	assert.Nil(t, r.stateStop, "the writer is not running")
	require.NoError(t, err)
	assert.Equal(t, other.Owner, s.Owner, "the file of another process is not overwritten")

	now := time.Now()
	r.leaseOK.Store(&now)

	r.startState()

	assert.NotNil(t, r.stateStop, "the writer is running")
	assert.Equal(t, other.Traffic, r.stateBase)
}

// The base is loaded once per process: a repeated Run does not read the file again.
func TestStartStateOnce(t *testing.T) {
	tr := &traffic.Counters{}
	r := newState(t, t.TempDir(), tr)
	r.startState()
	r.stopState()
	require.NoError(t, statefile.Write(r.cfg.StateFile, statefile.State{DB: "src", DstDB: "app", Cluster: "h1:27017",
		Traffic: traffic.Info{SrcIn: 1000}}))

	r.startState()

	assert.Nil(t, r.stateStop, "the writer is not restarted")
	assert.Equal(t, traffic.Info{}, r.stateBase)
}

// Between repeated Runs the lease was taken by another process on this machine, and it added its
// traffic to the file: after retakeState the file is read again, and only the traffic of the
// process after its last successful write is added to it.
func TestStartStateRetaken(t *testing.T) {
	tr := &traffic.Counters{}
	r := newState(t, t.TempDir(), tr)
	tr.SrcIn.Store(100)
	r.startState()
	// the other process loaded our 100 and added its own 500
	require.NoError(t, statefile.Write(r.cfg.StateFile, statefile.State{DB: "src", DstDB: "app", Cluster: "h1:27017",
		Owner: "other:1:00000000", Traffic: traffic.Info{SrcIn: 600}}))
	tr.SrcIn.Store(107)

	r.retakeState()
	r.startState()
	s, err := statefile.Load(r.cfg.StateFile)

	require.NoError(t, err)
	assert.Equal(t, traffic.Info{SrcIn: 607}, s.Traffic, "traffic of the other process is kept, ours is not counted twice")
	assert.Equal(t, r.owner, s.Owner)
	assert.NotNil(t, r.stateStop, "the writer is restarted")
}

// Without a load retakeState changes nothing: the load is still ahead anyway.
func TestRetakeStateNotLoaded(t *testing.T) {
	tr := &traffic.Counters{}
	r := newState(t, t.TempDir(), tr)
	r.stateSaved = traffic.Info{SrcIn: 5}

	r.retakeState()

	assert.False(t, r.stateLoaded)
	assert.Equal(t, traffic.Info{}, r.stateFrom, "the starting point of the process traffic did not move")
}

// A failed write does not move the snapshot of the last write: the file does not have it, and after
// retakeState this traffic is added again.
func TestWriteStateFileFailKeepsSaved(t *testing.T) {
	tr := &traffic.Counters{}
	r := newState(t, t.TempDir(), tr)
	r.cfg.StateFile = filepath.Join(t.TempDir(), "missing", "app.json")
	tr.SrcIn.Store(5)

	r.writeStateFile()

	assert.Equal(t, traffic.Info{}, r.stateSaved)
}

func TestStartStateMovesAside(t *testing.T) {
	for _, tc := range []struct {
		name, content, reason string
	}{
		{"corrupt", `{"traffic": `, "corrupt"},
		{"other source database", `{"db":"other","dst_db":"app","cluster":"h1:27017","traffic":{"src_in":9}}`, "mismatch"},
		{"other target database", `{"db":"src","dst_db":"other","cluster":"h1:27017","traffic":{"src_in":9}}`, "mismatch"},
		{"other cluster", `{"db":"src","dst_db":"app","cluster":"h9:27017","traffic":{"src_in":9}}`, "mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			r := newState(t, dir, &traffic.Counters{})
			require.NoError(t, os.WriteFile(r.cfg.StateFile, []byte(tc.content), 0o600))

			r.startState()
			s, err := statefile.Load(r.cfg.StateFile)

			require.NoError(t, err)
			assert.Equal(t, traffic.Info{}, s.Traffic, "counting from zero")
			aside, err := filepath.Glob(r.cfg.StateFile + "." + tc.reason + "-*")
			require.NoError(t, err)
			require.Len(t, aside, 1, "the old file is moved aside")
			b, err := os.ReadFile(aside[0])
			require.NoError(t, err)
			assert.Equal(t, tc.content, string(b), "history is not erased")
		})
	}
}

// A corrupt file is not moved aside (the name for moving it aside is taken by a directory), so it
// must not be written to: the writer does not start, the file is untouched.
func TestStartStateMoveAsideFails(t *testing.T) {
	r := newState(t, t.TempDir(), &traffic.Counters{})
	const content = `{"traffic": `
	require.NoError(t, os.WriteFile(r.cfg.StateFile, []byte(content), 0o600))
	now := time.Now().UTC()
	for i := range 3 { // the name of a moved file is accurate to a second
		at := now.Add(time.Duration(i) * time.Second).Format("20060102T150405Z")
		require.NoError(t, os.Mkdir(r.cfg.StateFile+".corrupt-"+at, 0o750))
	}

	r.startState()

	assert.Nil(t, r.stateStop, "the writer is not running")
	b, err := os.ReadFile(r.cfg.StateFile)
	require.NoError(t, err)
	assert.Equal(t, content, string(b), "the file is untouched")
}

// The file is not read (it is a directory, not a file), so it must not be written to: the writer
// does not start.
func TestStartStateUnreadable(t *testing.T) {
	r := newState(t, t.TempDir(), &traffic.Counters{})
	require.NoError(t, os.Mkdir(r.cfg.StateFile, 0o750))

	r.startState()

	assert.Nil(t, r.stateStop)
	assert.DirExists(t, r.cfg.StateFile)
}
