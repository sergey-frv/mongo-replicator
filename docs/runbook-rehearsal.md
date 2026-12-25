# Runbook: migration rehearsal

The replicator runs on the machine of the future migration, reads the **production** source with live writes, and writes to an **empty** mongo 4.4 in Docker: the stand `deploy/rehearsal/` with the schema of the source. There is no dump: the rehearsal tests the replicator itself. Readiness has two criteria: **the data matches** (`mongo-replicator verify`) and **the process is stable** (scenarios F1–F7).

Below, `$DB` is the source database and `$DST_DB` is the target database (it can be the same as `$DB`). Run the commands from the root of the repository.

## 1. Preflight

- Go through README "Checks before the first run" as the user of the replicator on the source: check 1, the stream on the database opens (`showExpandedEvents`), with your `$DB` in place of `shop`. Check 2 (`START_TS`) is done in section 3, check 3 (writing to the target) in section 2, as `repl`.
- On the machine:
  - Docker with compose;
  - `mongosh` on the host: the package `mongodb-mongosh` (Node.js, AVX is not needed, servers 4.2+). The scripts of the stand run through it, the image `mongo:4.4` has no `mongosh`;
  - the binary: `make build` (needs Go 1.26), or build it on a development machine with `CGO_ENABLED=0 make build` (static, does not depend on the glibc of the machine) and copy `bin/mongo-replicator`;
  - `tmux`, and `jq` for the journal.
- The rehearsal target is `mongo:4.4`: mongo 5.0+ does not start on the migration machine. We assume that the features of 8.0 that 4.4 does not have (clustered, time series, `changeStreamPreAndPostImages` and so on) are used neither by the source, nor by the replicator, nor by `verify`. If `copy-schema.js` or `verify --schema-only` runs into such a feature, that is a finding of the rehearsal: write it in the journal.
- Free space on the Docker volume: the target gets only the documents changed during the rehearsal. Estimate it after the first minutes of catch-up (section 3): `rate` from the log message `progress` (operations/s) × average document size (`db.getSiblingDB(process.env.DB).stats().avgObjSize` on the source) × duration of the rehearsal in seconds, with a margin of 2 times. If there is not enough space, stop the replicator (Ctrl+C) before the disk is full.

## 2. Stand

The rehearsal directory and the common variables, one file for all windows:

```sh
mkdir -p ~/rehearsal
cat > ~/rehearsal/env <<'EOF'
R=$HOME/rehearsal
SRC_URI='mongodb://<user>@<host1>:27017,<host2>:27017/?replicaSet=<rs>&authSource=admin'
DST_URI='mongodb://repl@127.0.0.1:27117/?directConnection=true'
DB='<source database>'
DST_DB='<target database>'
STATE_DIR=$HOME/rehearsal/state
EOF
set -a; . ~/rehearsal/env; set +a     # in every new tmux window
```

Keep the single quotes: inside double quotes the shell would run or replace parts of a value. If a database name has a `'`, write it as `'\''`. The URIs are without passwords: the terminal will ask for the passwords (README "Passwords"). The target has `directConnection=true` **everywhere**: in the replicator, `verify` and `mongosh`. Without it the driver goes to `localhost:27017` from the replica set configuration of the stand, and another mongod may be running there.

1. The root password of the stand, and the start:

   ```sh
   install -m 600 deploy/rehearsal/.env.example deploy/rehearsal/.env   # set MONGO_INITDB_ROOT_PASSWORD
   docker compose -f deploy/rehearsal/docker-compose.yml up -d --wait
   ```

   `--wait` returns when the healthcheck sees a primary (the first start takes up to a minute: keyfile, root, `rs.initiate`).

2. The user `repl` with `readWrite` only on `$DST_DB`: this way the rehearsal confirms that these permissions are enough. `mongosh` asks for the root password, the script for the password of `repl`:

   ```sh
   mongosh "mongodb://root@127.0.0.1:27117/admin?directConnection=true" deploy/rehearsal/create-user.js
   ```

   A repeated run is the error `user repl already exists` with the command to recreate the user.

3. The test write to the target as `repl`: README "Checks before the first run", check 3 (`mongosh "$DST_URI"`), with your `$DST_DB` in place of `shop_new`.

4. The schema of the source: collections with options, indexes, views; data is not read. The target must be empty, otherwise the script does nothing:

   ```sh
   mongosh --nodb --quiet deploy/rehearsal/copy-schema.js
   ```

   The script itself asks for the passwords of the source and the target. A creation error (an option that 4.4 does not know) stops it with the name of the collection. What was created before the error stays: before a retry, drop the target database as root, **on the stand**:

   ```sh
   mongosh "mongodb://root@127.0.0.1:27117/admin?directConnection=true" --eval 'db.getSiblingDB(process.env.DST_DB).dropDatabase()'
   ```

5. The schema check:

   ```sh
   ./bin/mongo-replicator verify --schema-only
   ```

   Code `0`: the schemas match. Code `1`: ERROR `schema: mismatch` (`ns`, `reason`). Investigate **every** mismatch before the start and write it in the journal. A mismatch that server 4.4 creates differently from the source (a field that the server itself adds) is a candidate for the normalization list in `internal/verify/schema.go`, not a reason to skip the check.

## 3. Start

1. `START_TS` is an hour ago, with a test of the oplog window of the source:

   ```sh
   export START_TS=$(( $(date +%s) - 3600 )); echo "START_TS=$START_TS" >> "$R/env"
   mongosh "$SRC_URI" --quiet --eval '
     const cs = db.getSiblingDB(process.env.DB).watch([], {startAtOperationTime: Timestamp({t: Number(process.env.START_TS), i: 0})});
     cs.tryNext(); cs.close(); print("inside the oplog window")'
   ```

   Code 286 `ChangeStreamHistoryLost`: the window is shorter than an hour. Take a later `START_TS` (half an hour ago) and write the length of the window in the journal. `START_TS` gets into `env`: the replicator reads it itself (`START_TS` is the env of the option `--start-ts`); when a checkpoint is found, it is ignored. If the checkpoint is lost, the next start begins from this old time without an error: do not use this target any more, a new rehearsal from scratch is needed (section 8, cleanup).

2. The `tmux` windows (in each one, `set -a; . ~/rehearsal/env; set +a`); every process has its own log:

   | Window | Command |
   |---|---|
   | 1: replicator | `./bin/mongo-replicator --log-file "$R/repl.log"` |
   | 2: verification | `./bin/mongo-replicator verify --since "$START_TS" --rate 200 --log-file "$R/verify.log"` |
   | 3: operator | journal, `mongosh`, `docker`, `ps` |

   Window 1 has the status panel (lag, rate, errors). Window 2 has INFO `verification` every 10 s: `checked`, `matched`, `defects`, `unverified`, `queue`, `stream_lag` (the verification stream behind the source time), `ckpt_lag` (the checkpoint behind the verification stream). Both lags are in milliseconds, in steps of a second. `checked` includes the repeated checks of hot keys, so it can be greater than `matched` even without defects. While the target has no checkpoint, `verify` waits for it with WARN `no checkpoint on the target yet` once a minute: this is not an error.

   If collections or views of the source were created after `START_TS`, the replicator repeats their `create` at the start and writes WARN `collection created without the source options, check it manually` / `view is not created automatically`. Here this is expected: the collections have already been created by `copy-schema.js` with their options (a repeated `create` is tolerated), and the options have been checked by `verify --schema-only`.

3. The first minutes: the load of the verification. A key is checked only when the checkpoint of the replicator has passed the time of its event, so while the replicator is catching up with an hour of history, `queue` grows. This is expected. After catch-up (lag < 10 s) watch the trend:
   - `queue` and `stream_lag` stand still or fall: `--rate` is enough;
   - they grow for several minutes in a row: the verification does not keep up with the changes of the source. Every key is two reads (S1 and S2), so `--rate 200` is up to ~100 keys/s. Stop `verify` (Ctrl+C: the position is written, unless there is a WARN `position file not written` or `verification report not written`) and start it again with a higher `--rate`. Do not use `--sample`: later runs do not check the skipped changes either. If the source cannot take the `--rate` that is needed, the verification of the real migration will not finish either: write this finding in the journal. When resuming, `--since` is not needed: the position is in `$STATE_DIR/verify/`.

   Write the chosen `--rate` in the journal. The position file does not store it: set it again on every resume (F6, the final verification), otherwise `--rate 200` comes back.

4. Catch-up: wait for lag < 10 s and write down the time and the rate of catch-up:

   ```sh
   jq -r 'select(.m == "progress") | [.t, .lag_sec, .rate, .applied] | @tsv' "$R/repl.log" | less
   ```

   The catch-up rate is `applied` over the time from the start to the first line with `lag_sec` < 10, divided by this time.

## 4. Failure scenarios

After **every** scenario, before you go to the next one: lag < 10 s (the panel in window 1); in window 2 `defects` has not grown and there is no ERROR `defect`. The outcome is a line in the journal.

| | Action | Expected |
|---|---|---|
| F1 | window 1: Ctrl+C, then the same command | exit with code `0`, INFO `stopped by signal; the next start continues from the checkpoint, if one was saved`; the new start logs `resuming from the checkpoint`, the lag returns to < 10 s. The verification continues without intervention |
| F2 | window 3: `pgrep -af mongo-replicator`, set `PID` to the pid of the replicator (not `verify`), `kill -9 "${PID:?}"`; window 1: `stty sane` (the panel did not bring the terminal back from raw mode), the same command at once; after ≥ 60 s once more | the first restart: code `1`, ERROR `another process replicates this database; if it no longer runs, its lease expires in ≤60 s` (`e`: `target database lease is held: …`); after ≥ 60 s it works from the checkpoint. The events after the checkpoint are applied again (at-least-once), this gives no defects. The traffic in the state file loses the last ≤ 10 s |
| F3 | `docker restart mongo-rehearsal-mongo-target-1` | the replicator does not exit: WARN `replication failed, retrying` / `lease renewal failed, retrying`; once there is a primary again, it continues by itself (the lease is its own). `verify` does not exit: WARN `checkpoint not read, retrying` / `verification batch not checked, retrying` |
| F4 | `docker pause mongo-rehearsal-mongo-target-1`, 90 s, `docker unpause …` | WARN `lease renewal failed, retrying` every 10 s; after 40 s without a renewal, WARN `replication failed, retrying` with `lease is not being renewed and expires soon` (writing to the target stops before the lease expires), then retries every 5 s. After `unpause` it takes its own expired lease and continues from the checkpoint, without an exit. `verify`: as in F3 |
| F5 | window 3: a second replicator with the same `env` and its own log (`--log-file "$R/repl2.log" --progress plain`) | the second one: code `1`, ERROR `another process replicates this database…`, the state file is not touched; the first one works without WARN |
| F6 | window 2: Ctrl+C, 5 minutes, then `verify` without `--since` (with the chosen `--rate`) | code `0` (no defects), the position is written; the replicator does not notice it. The new start logs `resuming verification from the position file`, the verification stream catches up (`stream_lag` falls), the queue is worked off |
| F7 | 1–2 h of steady work; every 15 min `ps -o rss= -p "${PID:?}"` in the journal, with `PID` set to the pid of the replicator, then of `verify` | the lag is < 10 s all the time, RSS does not grow steadily, there is no ERROR in `repl.log` (except F2/F5), `defects` = 0 |

ERROR in the logs of the period: `jq -c 'select(.l == "error")' "$R/repl.log" "$R/verify.log"`.

Checked against the code and the lease tests:
- F2: the lease is 60 s by the server time of the target, `kill -9` does not release it (README "Several processes"). Taking an expired lease of another process: `TestIntegrationLeaseExpired`; a refusal while the lease is live: `TestIntegrationLeaseHeld`. A new process is a new owner (`hostname:pid:hex`), so right after `kill -9` there is `ErrLeaseHeld` with a hint and code `1`, not retries.
- F4: writing stops after 2/3 of the lease term without a renewal: `errLeaseExpiring`, a temporary error (`TestIntegrationLeaseExpiringStopsWrites`, the network test `TestIntegrationNetDstHangLease`). After `unpause` its own expired lease is taken again (`TestIntegrationAcquireLeaseOurs`, "own expired lease, nobody took it"). If the target stood still for longer than the driver waits for a response, the first retries after `unpause` can still fail on the old connections: these are the same WARN.
- F5: the second process does not touch the state file and the lease of the first one: `TestIntegrationLeaseHeld`.

## 5. Known situations

- **E11000 on a unique index**: WARN `replication failed, retrying` with `E11000 duplicate key`, repeated every 5 s. A repeat of an old version of a document has run into a newer state of another document on the target (README "Unique indexes"). Drop this index on the target (the error text has its name; as `repl` or root), do not delete the document. The replicator continues by itself. When the lag is < 10 s, create the index again as it is on the source, and check it with `verify --schema-only`. If the error begins with `createIndexes`, there is no index to drop: a new rehearsal from scratch is needed (section 8, cleanup). Write it in the journal; it does not affect readiness if the verification is clean after that.
- **DDL between `START_TS` and the copy of the schema**: a window like the dump window in a real migration:
  - `create` of a collection that `copy-schema.js` has already created is tolerated (code 48);
  - `drop` of a collection that is on the target: the replicator stops with code `1`; the solution is in README "After a stop on drop" (run `unset START_TS` in window 1 before the restart). The rehearsal has no dump, but `drop` + recreation in the window still leads to limitation (b) of README "Limitations": write it in the journal;
  - a collection that was dropped before the copy of the schema: if its `create`, `createIndexes`, inserts or replaces are after `START_TS`, they create it on the target again, and its `drop` stops the replicator, as above. Until the `drop` is applied, `verify` shows ERROR `schema: mismatch` with the reason `extra on the target`. Otherwise the collection does not appear on the target: the replicator skips the `drop` with WARN `no such collection on the target`, and there is no mismatch;
  - a collection that was dropped and created again with options before the copy of the schema: after the `drop` is applied, the replicator creates it **without options** (README "Not supported"). The schema check at the end of the verification shows WARN `schema: known limitation`, `verify --schema-only` shows ERROR `schema: mismatch`.
- **TTL index**: each cluster deletes expired documents by itself, so a document can be a defect `missing on the target` for up to a minute, until the source deletes it too: check it later with `verify --ids`. If this keeps `defects` above 0 in section 7, drop the TTL indexes on the target and start the verification over (README "Complete verification"); when only their schema mismatches are left, create them again as described there and repeat section 7. For a changed TTL, a dropped TTL index or a changed validator, see README "Not supported".
- **rename/drop during the rehearsal**: write it in the journal. A rename can lose the updates made just before it, even at a lag of `0s` (README "Limitations", (a)): `verify` is right to report this as a defect: the data on the target really differs. `drop` makes the keys of the collection that are not checked yet unverified with the reason `drop`.

## 6. Emergency stop of the load

If the source complains about the load:

1. First stop `verify` (window 2, Ctrl+C): this does not affect the replicator. Its main cost is the second change stream, which repeats the scan of the oplog (without `updateLookup`), and the document reads (`--rate`). To resume, use the same command without `--since`, as long as the position of the verification is inside the oplog window; otherwise there is the ERROR `verification aborted` with `verification stream fell out of the oplog window`: `START_TS` is outside the window too, so a new rehearsal from scratch is needed (section 8, cleanup).
2. If this is not enough, stop the replicator (window 1, Ctrl+C). It continues from the checkpoint as long as the position is inside the oplog window; if it has fallen out, a new rehearsal from scratch is needed (section 8, cleanup).

Write both stops in the journal, with the time.

## 7. Final

1. Window 2: Ctrl+C (the position is written). The replicator **keeps running**: the final verification waits for its checkpoint.
2. Make sure that the position of the replicator has passed the last writes you are interested in (lag < 10 s with live writes on the source), set `RATE` to the `--rate` from the journal, and run:

   ```sh
   ./bin/mongo-replicator verify --until-caught-up --rate "${RATE:?}" --log-file "$R/verify.log"
   ```

   The verification resumes from the position, catches up with the checkpoint, checks all keys with an event time strictly before it, and exits. Do not press Ctrl+C: it would also exit with code `0` when there are no defects, although not everything is checked. If the source has gone quiet, the last event can coincide with the checkpoint position and is then not included in the goal (the position is compared strictly, `>`): wait for the next write or for a no-op of the server (every 10 s).

   The result is INFO `verification result`: `checked`, `matched`, `defects`, `unverified`, `sampled_out`, `queue`, `schema_defects`, and the paths `defects_file` and `unverified_file`.

   On a schema mismatch the final verification waits until the checkpoint passes the schema of the source (up to 30 s) and compares again: this way a mismatch caused by lag (DDL of the source that is not applied yet) does not count as a defect. WARN `schema: mismatches may be caused by the replicator lag, recheck: mongo-replicator verify --schema-only` means that the wait did not succeed: repeat this step with the replicator running; only a persistent mismatch is a defect. ERROR `verification aborted` after the result (code `1`) means that the final schema was not read, and `schema_defects` is from the start of the run: repeat this step too.
3. Look at the unverified keys: every WARN `unverified` has the reason, `hot` (the document kept changing) or `drop` (the collection was dropped). To look at the hot keys again, set `REPORT` to the path in `unverified_file`:

   ```sh
   ./bin/mongo-replicator verify --ids "${REPORT:?}" --log-file "$R/verify.log"
   ```

   With defects, do the same with `defects_file` (the hint `defects found, recheck them with the option --ids and this report file: …` in the log). `--ids` only helps to investigate: the report can be incomplete, and after a rename it looks under the old name. The reports of the recheck are next to them, `<…>.ids.defects.json`/`<…>.ids.unverified.json`; the reports and the counters of the main verification do not change. When the cause of the defects is clear, or if there are hot keys, start the verification over from `START_TS` (README "Complete verification") and repeat this section. If `START_TS` is already outside the oplog window, a new rehearsal is needed.
4. Stop the replicator (Ctrl+C).

### Readiness criteria

**Ready** if all of these are true:
- `verify --schema-only` before the start: code `0`, or every mismatch is investigated and written down;
- the verification began with `--since "$START_TS"`, and its final run `--until-caught-up` ended by itself with code `0`, with `defects`, `schema_defects` and `sampled_out` = 0, and the replicator was running with lag < 10 s during it. `queue` > 0 is normal with live writes: these keys changed after the checkpoint position;
- `unverified` = 0, except for keys with the reason `drop` and for documents that change many times a second and stay `hot` after the verification was started over. **These hot documents are not checked**, and `--ids` does not change this: write their collections and number in the journal. The real migration checks them after the writes stop (README "Switching to the target");
- F1–F7 went as expected, with lag < 10 s and no defects after each one;
- F7: lag < 10 s, RSS does not grow, the logs have only the expected ERROR (F2, F5);
- E11000, rename, drop and WARN `schema: known limitation`, if there were any, are investigated and written down.

**Not ready** if at least one of these is true:
- a defect that is still there after the verification was started over;
- an unexpected exit of the replicator with code `1`, or retries that do not stop by themselves (except E11000 from section 5);
- the lag does not get down to < 10 s, or grows in F7;
- RSS grows in F7.

Investigate defects before the real migration: `defects.json` has `ns`, `id`, `reason` and the documents `src` and `dst`. The time `t` of ERROR `defect` in `verify.log` is when the verification found the defect; the change itself was earlier, and no log has its time. Look in `repl.log` before `t` for WARN, ERROR and changes of this collection (`rename`, `drop`).

### Rehearsal journal

| Item | Value |
|---|---|
| date, machine, version (`revision` in the log) | |
| `START_TS`, oplog window (if shorter than an hour) | |
| `verify --schema-only`: code, mismatches | |
| catch-up time, catch-up rate (operations/s) | |
| `--rate` of the verification | |
| F1 … F7: outcome, deviations from the expected | |
| F7: lag, RSS of the replicator and `verify` over time | |
| final verification: code, `verification result` (counters), hot documents not checked | |
| unexpected events: rename, drop, E11000, emergency stop | |
| decision: ready / not ready, reason | |

## 8. Cleanup

```sh
docker compose -f deploy/rehearsal/docker-compose.yml down -v   # the target and its volumes (data, keyfile)
rm "${STATE_DIR:?}/${DST_DB:?}".*.json                           # state file of the replicator (traffic)
rm -r "${STATE_DIR:?}/verify"                                    # position, lock and reports of the verification: after the results are in the journal
rm deploy/rehearsal/.env                                         # root password of the stand
```

Keep the logs `$R/*.log` and the journal. Close the `tmux` windows of the rehearsal: their variables (`DST_URI`, `DST_DB`, `START_TS`, `STATE_DIR`) would also apply to a real migration started there.
