//go:build integration

package replicator

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// A second process for the same target database does not start while the first one works, and does
// not touch the shared state file; after the first one stops (and releases the lease), it starts at
// once, without waiting for the lease to expire.
func TestIntegrationLeaseHeld(t *testing.T) {
	db := prepare(t)
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	rA := newIT(dstClient, withState(Config{StartTS: srcNow(t), BatchSize: 1000, DB: db}, dir))
	rA.stateEvery = time.Hour // while A works, only the second process can change the file
	rnA := startOn(t, rA)
	items := srcClient.Database(db).Collection("items")
	_, err := items.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
	require.NoError(t, err)
	rnA.waitSame(db)
	rnA.waitQuiet()
	before, err := os.ReadFile(rnA.r.cfg.StateFile)
	require.NoError(t, err)

	_, err = runErr(t, withState(Config{BatchSize: 1000, DB: db}, dir))

	require.ErrorIs(t, err, ErrLeaseHeld)
	assert.ErrorContains(t, err, rnA.r.owner)
	after, err := os.ReadFile(rnA.r.cfg.StateFile)
	require.NoError(t, err)
	assert.Equal(t, string(before), string(after), "the second process did not touch the file")
	files, err := filepath.Glob(filepath.Join(dir, "*"))
	require.NoError(t, err)
	assert.Equal(t, []string{rnA.r.cfg.StateFile}, files, "nothing moved aside")
	st, _ := readLease(t, db)
	assert.Equal(t, rnA.r.owner, st.Owner, "failed acquire and Release of the second do not touch the lease of the first")

	rnA.stop()

	st, found := readLease(t, db)
	require.True(t, found, "document with a position stays")
	assert.Empty(t, st.Owner, "lease is released")
	assert.True(t, st.LeaseUntil.IsZero())
	assert.NotNil(t, st.Token)

	// without StartTS: B continues from the checkpoint of A
	rnB := start(t, withState(Config{BatchSize: 1000, DB: db}, dir))
	_, err = items.InsertOne(ctx, bson.D{{Key: "_id", Value: int32(2)}})
	require.NoError(t, err)
	rnB.waitSame(db)

	st, _ = readLease(t, db)
	assert.Equal(t, rnB.r.owner, st.Owner)
}

// A document with an expired lease of another process (it crashed without releasing the lease): the
// acquisition succeeds.
func TestIntegrationLeaseExpired(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	_, err := ckptOf(db).InsertOne(ctx, bson.M{
		"_id": ckptID, "owner": "crashed:1:deadbeef", "lease_until": time.Now().Add(-time.Minute),
	})
	require.NoError(t, err)

	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})
	_, err = srcClient.Database(db).Collection("items").InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
	require.NoError(t, err)
	rn.waitSame(db)

	st, _ := readLease(t, db)
	assert.Equal(t, rn.r.owner, st.Owner)
}

// acquireLease reports whether the lease was ours before the acquisition: only then has nobody else
// owned the database since the previous acquisition (the state file is not read again).
func TestIntegrationAcquireLeaseOurs(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	r := newIT(dstClient, Config{BatchSize: 1000, DB: db})
	defer release(t, r)
	set := func(fields bson.M) {
		t.Helper()
		_, err := ckptOf(db).UpdateOne(ctx, bson.M{"_id": ckptID}, fields)
		require.NoError(t, err)
	}
	past := time.Now().Add(-time.Minute)

	first, err := r.acquireLease(ctx)
	require.NoError(t, err)
	again, err := r.acquireLease(ctx)
	require.NoError(t, err)
	set(bson.M{"$set": bson.M{"lease_until": past}})
	ownExpired, err := r.acquireLease(ctx)
	require.NoError(t, err)
	set(bson.M{"$set": bson.M{"owner": "crashed:1:deadbeef", "lease_until": past}})
	foreignExpired, err := r.acquireLease(ctx)
	require.NoError(t, err)
	set(bson.M{"$unset": bson.M{"owner": "", "lease_until": ""}})
	released, err := r.acquireLease(ctx)
	require.NoError(t, err)

	assert.False(t, first, "there was no document")
	assert.True(t, again, "own live lease")
	assert.True(t, ownExpired, "own expired lease, nobody took it")
	assert.False(t, foreignExpired, "expired lease of another process")
	assert.False(t, released, "lease was released (another process ended)")
}

// Release of a process that did not get the lease does not delete the document of the owner that
// has not saved a position yet.
func TestIntegrationLeaseHeldNoToken(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	const holder = "starting:1:00000000"
	_, err := ckptOf(db).InsertOne(ctx, bson.M{
		"_id": ckptID, "owner": holder, "lease_until": time.Now().Add(time.Minute),
	})
	require.NoError(t, err)

	_, err = runErr(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})

	require.ErrorIs(t, err, ErrLeaseHeld)
	st, found := readLease(t, db)
	require.True(t, found, "document of the owner is not deleted")
	assert.Equal(t, holder, st.Owner)
}

// Without the lease saveToken neither creates nor advances the checkpoint: ErrLeaseLost, the
// position in the replicator does not change.
func TestIntegrationSaveTokenNotOwner(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	token, err := bson.Marshal(bson.M{"_data": "00"})
	require.NoError(t, err)
	r := newIT(dstClient, Config{BatchSize: 1000, DB: db})

	err = r.saveToken(ctx, token)

	require.ErrorIs(t, err, ErrLeaseLost, "without acquiring the lease")
	_, found := readLease(t, db)
	assert.False(t, found, "without acquiring the document is not created")

	_, err = r.acquireLease(ctx)
	require.NoError(t, err)
	const intruder = "intruder:1:00000000"
	_, err = ckptOf(db).UpdateOne(ctx,
		bson.M{"_id": ckptID}, bson.M{"$set": bson.M{"owner": intruder}})
	require.NoError(t, err)

	err = r.saveToken(ctx, token)

	require.ErrorIs(t, err, ErrLeaseLost, "lease was taken")
	st, _ := readLease(t, db)
	assert.Equal(t, intruder, st.Owner)
	assert.Nil(t, st.Token, "position in the other owner's document did not move")
	assert.Nil(t, r.saved)
	assert.True(t, r.appliedTS.IsZero())
}

// There has been no renewal for a long time (the process stood still for longer than the lease):
// nothing is written to the target, Run ends with the temporary errLeaseExpiring, even if the
// renewal goroutine has not fired yet.
func TestIntegrationLeaseExpiringStopsWrites(t *testing.T) {
	db := prepare(t)
	r := newIT(dstClient, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})
	r.leaseRenew = time.Hour // the renewal will not come: the check before the write fires

	rn := startOn(t, r)

	require.ErrorIs(t, rn.waitExit(), errLeaseExpiring)
}

// The lease was taken during work: Run ends with ErrLeaseLost, and Release does not release the
// lease of another process.
func TestIntegrationLeaseLost(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	rn := start(t, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})
	owner := rn.r.owner
	rn.waitUntil(func(c *assert.CollectT) error {
		st, _, err := findLease(db)
		if err != nil {
			return err
		}
		assert.Equal(c, owner, st.Owner, "lease owner")
		return nil
	}, "the replicator did not acquire the lease within %s", waitTimeout)

	const intruder = "intruder:1:00000000"
	_, err := ckptOf(db).UpdateOne(ctx,
		bson.M{"_id": ckptID}, bson.M{"$set": bson.M{"owner": intruder}})
	require.NoError(t, err)

	require.ErrorIs(t, rn.waitExit(), ErrLeaseLost)
	rn.stop()

	st, _ := readLease(t, db)
	assert.Equal(t, intruder, st.Owner)
}

// A repeated Run of the same replicator after a temporary error acquires its own lease, and another
// process does not get it between the runs.
func TestIntegrationLeaseRerun(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	// stub token: Run acquires the lease and fails on opening the stream
	writeCkpt(t, dbPair{src: db, dst: db})

	r := newIT(dstClient, Config{BatchSize: 1000, DB: db})
	r.leaseTTL = time.Minute // will not expire between the runs
	t.Cleanup(func() { release(t, r) })

	require.ErrorContains(t, r.Run(ctx), "open change stream")

	st, _ := readLease(t, db)
	assert.Equal(t, r.owner, st.Owner, "the replicator keeps the lease after Run returns")

	_, err := runErr(t, Config{BatchSize: 1000, DB: db})

	require.ErrorIs(t, err, ErrLeaseHeld)

	require.ErrorContains(t, r.Run(ctx), "open change stream", "own lease is acquired again")
}

// The lease is renewed while the main loop is held up in a long DDL (createIndexes with w:majority
// waits for the index build): another process does not get it even after the lease term.
func TestIntegrationLeaseRenewDuringLongDDL(t *testing.T) {
	db := prepare(t)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	r := newIT(dstClient, Config{StartTS: srcNow(t), BatchSize: 1000, DB: db})
	inDDL := make(chan struct{})
	var once sync.Once
	r.ddlHook = func() {
		once.Do(func() {
			close(inDDL)
			// duration of the action: the DDL holds the main loop for three lease terms, which is
			// enough to check the renewal and an acquisition attempt by the second process
			time.Sleep(3 * itLeaseTTL)
		})
	}
	rn := startOn(t, r)
	require.NoError(t, srcClient.Database(db).CreateCollection(ctx, "c"))
	select {
	case <-inDDL:
	case <-ctx.Done():
		require.FailNow(t, "the DDL did not get as far as being applied")
	}
	before, _ := readLease(t, db)

	// server time of the lease: without a renewal it would already have expired in this interval
	time.Sleep(itLeaseTTL + itLeaseRenew)

	after, _ := readLease(t, db)
	assert.Equal(t, r.owner, after.Owner)
	assert.True(t, after.LeaseUntil.After(before.LeaseUntil), "lease is renewed: %v → %v",
		before.LeaseUntil, after.LeaseUntil)

	_, err := runErr(t, Config{BatchSize: 1000, DB: db})

	require.ErrorIs(t, err, ErrLeaseHeld)

	// the DDL has finished, replication continues
	_, err = srcClient.Database(db).Collection("c").InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
	require.NoError(t, err)
	rn.waitSame(db)
}
