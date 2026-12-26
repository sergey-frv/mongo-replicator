# mongo-replicator

[![ci](https://github.com/sergey-frv/mongo-replicator/actions/workflows/ci.yml/badge.svg)](https://github.com/sergey-frv/mongo-replicator/actions/workflows/ci.yml)
[![Go 1.26](https://img.shields.io/badge/go-1.26-00ADD8)](go.mod)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

Moves one MongoDB database to another cluster while the application keeps using the source. You load a dump into the target, the replicator applies all later changes, and you switch the application when ready.

![The status panel: the lag goes from one day to zero, then a steady stream](docs/panel.gif)

*The status panel with demo data, 5 times faster than real time.*

- **Little access needed:** only the `read` role on the source database.
- **Continues after failures:** the position is saved on the target, and temporary errors are retried.
- **One writer at a time:** a second process for the same target database stops with an error.
- **Checks the result:** `verify` compares the changed documents and the schema while both databases are in use.
- **Careful with deletions:** a collection dropped on the source stays on the target until you allow the drop.

## Scope

The tool is built for one case: moving a single database from MongoDB 8.0 to 8.0 when you do not fully control the source cluster, for example when you only have the `read` role on that database.

Real-world use covers only these versions. Other versions may work but are not tested.

With full control of the source, use `mongosync` or MongoDB's own replication.

## What it does

It replicates inserts, updates, replaces and deletes, the creation and renaming of collections, and the creation and removal of indexes. It [stops on a drop](#deletions) and [skips some changes](#not-supported). `mongo-replicator verify` [compares the target with the source](#verification).

One process replicates one source database (`--db`) to one target database (`--dst-db`), which can have another name. It saves its position, the checkpoint, in the collection `_replicator_checkpoint` of the target database and continues from it after a restart.

## Requirements

- Source: a replica set, MongoDB 6.0 or later. Target: a replica set, MongoDB 4.4 or later. This is the technical minimum, see [Scope](#scope).
- A full dump of the source database is restored on the target before the first run.
- `--start-ts` is a moment **before** the dump started, still inside the oplog window of the source: the period for which the source keeps its log of changes.
- **Only the replicator writes to the target database until the [switch](#switching-to-the-target).** The only exceptions are the manual changes in [Complete verification](#complete-verification), [Unique indexes](#unique-indexes) and [Not supported](#not-supported). Other databases of the target cluster can be used freely.
- Go 1.26 to install or build.

| Command | Role on the source | Role on the target |
|---|---|---|
| `mongo-replicator` | `read` on `--db` | `readWrite` on `--dst-db` |
| `mongo-replicator verify` | `read` on `--db` | `read` on `--dst-db` |

## Quick start

The examples use the source `shop` and the target `shop_new`. To try it on a test target first, follow the [rehearsal runbook](docs/runbook-rehearsal.md).

1. Install the program. This puts it into `bin` of the current directory, as in the examples below:

   ```sh
   GOBIN="$PWD/bin" go install github.com/sergey-frv/mongo-replicator/cmd/mongo-replicator@latest
   ```

   Or download a binary from [Releases](https://github.com/sergey-frv/mongo-replicator/releases) and save it as `bin/mongo-replicator`, or clone the repository and run `make build`.

2. Set the connection strings. Keep the single quotes: without them the shell cuts the string at `&`. Do not write passwords here: other users could see them in `ps`. All programs below [ask for them](#passwords).

   ```sh
   export SRC_URI='mongodb://repl@src1:27017,src2:27017/?replicaSet=rs-src&authSource=admin'
   export DST_URI='mongodb://repl@dst1:27017,dst2:27017/?replicaSet=rs-dst&authSource=admin'
   ```

3. **At least two minutes before the dump, stop everything on the source that renames or drops collections of `shop`, or runs `$out` or `mapReduce` in the mode `replace` (the default).** Otherwise the target can [lose documents without an error](#limitations). `$out` and `mapReduce` can run again when the dump is finished, except those that replace a [collection with options](#not-supported). **Jobs that rename or drop collections must [stay off until the switch](#limitations).**

   Then save the start time and take the dump **while all source nodes are up and in sync**: if they lag by a minute, it can miss changes without an error. The start time is 60 seconds back, in case the clocks differ slightly. Keep the printed number.

   ```sh
   START_TS=$(( $(date +%s) - 60 )); echo "START_TS=$START_TS"
   (umask 077; mongodump --uri "$SRC_URI&readConcernLevel=majority" --db shop --excludeCollection _replicator_checkpoint --out "dump-$START_TS")
   ```

   **Keep `readConcernLevel=majority`**: without it the dump can miss documents whose deletion the source rolls back later, and they are **lost without an error**. If `SRC_URI` has no options, end it with `/?`. `umask 077` keeps the dump private. Use a new directory for every dump: `mongodump` leaves old files in an existing one, and they would be restored too. If there are time series collections, [leave them out](#not-supported).

   **Keep `--excludeCollection`.** If the source was once a replication target itself, its old checkpoint would get to the target. The replicator can then ignore `--start-ts`, continue from the wrong position and **silently skip changes**. Use the same option when you dump a target database to load it somewhere else.

4. Restore the dump into a target database that is empty or does not exist: in `mongosh "$DST_URI"`, `db.getSiblingDB("shop_new").getCollectionNames()` must print `[]`. Here it gets another name, `shop_new`. To keep the name, leave out `--nsFrom` and `--nsTo`, but not `--nsInclude`: without it, all databases found in the directory are restored.

   ```sh
   mongorestore --uri "$DST_URI" --nsInclude 'shop.*' --nsFrom 'shop.*' --nsTo 'shop_new.*' --stopOnError --maintainInsertionOrder "dump-$START_TS"
   ```

   **Go on only if both the dump and the restore ended without an error (exit code `0`).** Without `--stopOnError`, `mongorestore` leaves out documents that the target rejects, for example old ones that do not match a newer validator, and still exits with `0`. `verify` does not notice that they are missing. After an error, fix its cause and repeat from step 3 with another empty target database. `--maintainInsertionOrder` keeps the order of the documents: a capped collection deletes the oldest first.

5. Do the [checks before the first run](#checks-before-the-first-run).

6. Start the replicator, best inside `tmux`: it runs for hours or days. Leave out `--dst-db` if the name is the same.

   ```sh
   ./bin/mongo-replicator --db shop --dst-db shop_new --start-ts "$START_TS" --log-file shop.log
   ```

7. Start [`verify`](#verification) in another window. Set `SRC_URI`, `DST_URI` and `START_TS` there too. When the lag is close to zero, plan the [switch](#switching-to-the-target).

**Restart.** Stop with Ctrl+C, run `unset START_TS`, and start the same command without `--start-ts`: the replicator continues from the checkpoint. **If the checkpoint is lost, never start again with the old `START_TS`**: after a rename this can [lose documents without an error](#limitations). Do a new full load, also after a stop longer than the oplog window.

**New full load.** Needed when the replicator [cannot continue](#exit-codes-and-recovery) or `verify` [cannot check everything](#complete-verification). **Never do it after the [switch](#switching-to-the-target)**: the source does not have the new data.

1. Stop the replicator and `verify` for this database.
2. Choose a new target database name, for example `shop_new2`. The replicator needs `readWrite` on it. **Never load into the old database**, even with `mongorestore --drop`: its checkpoint stays, so `--start-ts` is ignored, and old collections can mix with the new data, which `verify` does not notice.
3. Repeat the quick start from step 3 with a new `START_TS` and the new name everywhere: `--nsTo`, the checks, `--dst-db`, `verify`, later the application.

If the old name must stay, the administrator of the target cluster has to drop the whole old database before step 3. This cannot be undone: check the cluster and the name first. Then also [start `verify` over](#complete-verification).

## Checks before the first run

Run them in `mongosh` as the user of the replicator. No error means that the check passed; `tryNext()` may print `null` or a change.

On the source (`mongosh "$SRC_URI"`):

```js
// 1. the change stream opens; error 13 means that the role is missing
const stream = db.getSiblingDB("shop").watch([], {showExpandedEvents: true});
stream.tryNext(); stream.close();

// 2. the start time is inside the oplog window: put your START_TS in place of the number;
//    error 286 ChangeStreamHistoryLost means that it is too old, take a new dump
const fromStart = db.getSiblingDB("shop").watch([], {startAtOperationTime: Timestamp({t: 1791900000, i: 0})});
fromStart.tryNext(); fromStart.close();
```

On the target (`mongosh "$DST_URI"`):

```js
// 3. writing works; the collection gets a new name every time, so your data is not touched
const d = db.getSiblingDB("shop_new");
const probe = d.getCollection("probe_" + new ObjectId());
probe.insertOne({_id: 1}, {writeConcern: {w: "majority"}});
probe.drop();

// 4. there is no checkpoint yet: must print 0
d.getCollection("_replicator_checkpoint").countDocuments();
```

## Options

There are two forms, each with its own `--help`: `mongo-replicator [options]` and `mongo-replicator verify [options]`. `verify` must be the first argument.

| Option | Env | Default | Form | Meaning |
|---|---|---|---|---|
| `--src` | `SRC_URI` | required | both | source URI |
| `--dst` | `DST_URI` | required | both | target URI |
| `--db` | `DB` | required | both | source database |
| `--dst-db` | `DST_DB` | same as `--db` | both | target database |
| `--start-ts` | `START_TS` | `0` | replicator | unix seconds to start from; only for the first run after a full load, ignored if there is a checkpoint |
| `--batch` | `BATCH_SIZE` | `1000` | replicator | maximum number of operations in one write batch |
| `--apply-drop` | `APPLY_DROP` | none | replicator | allow the drop of `<db>.<collection>` once per run; repeat the flag, or separate by commas in env; the flag replaces the env value. See [After a stop on drop](#after-a-stop-on-drop) |
| `--progress` | `PROGRESS` | `auto` | replicator | `tty`: status panel; `plain`: log lines; `auto`: panel if stdout is a terminal and `TERM` is not `dumb` |
| `--no-clear` | `NO_CLEAR` | off | replicator | do not clear the screen before the panel |
| `--log-level` | `LOG_LEVEL` | `info` | both | console log level: `debug`, `info`, `warn`, `error` |
| `--log-file` | `LOG_FILE` | none | both | also write a JSON log to this file; its directory must exist |
| `--log-file-level` | `LOG_FILE_LEVEL` | `info` | both | log level of the file, same values; only with `--log-file` |
| `--state-dir` | `STATE_DIR` | `$XDG_STATE_HOME/mongo-replicator` or `~/.local/state/mongo-replicator` | both | directory for [traffic totals](#traffic) and [`verify` files](#complete-verification) |
| `--since` | `VERIFY_SINCE` | none | `verify` | unix seconds; check documents changed from this moment; required on the first run |
| `--rate` | `VERIFY_RATE` | `200` | `verify` | maximum number of documents read from the source per second |
| `--sample` | `VERIFY_SAMPLE` | `1` | `verify` | share of documents to check, above 0 and up to 1; the switch [needs 1](#complete-verification) |
| `--until-caught-up` | `VERIFY_UNTIL_CAUGHT_UP` | off | `verify` | finish when `verify` has caught up with the checkpoint and all changes before that point are checked |
| `--ids` | none | none | `verify` | recheck (check again) the documents of a report file and exit |
| `--schema-only` | none | off | `verify` | compare only the schema and exit |

`--ids` and `--schema-only` cannot be combined with each other or with `--since`, `--sample` and `--until-caught-up`.

## Passwords

Put only the user name into `SRC_URI` and `DST_URI`. `mongodump`, `mongorestore`, `mongosh` and the replicator then ask for the password in the terminal. The replicator asks first for the source, then for the target, and only if both stdin and stderr are a terminal.

**Without a terminal** (`nohup`, a service), the replicator and `verify` need URIs with passwords in their environment. Paste this block, then the source URI and the target URI with their passwords (`mongodb://repl:password@...`), and press Enter after each. They are not shown:

```sh
(
  read -rs SRC_URI
  read -rs DST_URI
  export SRC_URI DST_URI
  nohup ./bin/mongo-replicator --db shop --dst-db shop_new --log-file shop.log >/dev/null 2>>shop.stderr &
)
```

**Keep the parentheses**: they keep the passwords out of your shell variables. Other commands, `--src` and `--dst` would show them in `ps`. For the first run, add `--start-ts "$START_TS"`. Keep the stderr file: errors in the options and crashes are written there.

**From a file.** Run `touch ~/repl.env; chmod 600 ~/repl.env`, then write `SRC_URI='...'` and `DST_URI='...'` into it, with the single quotes. In the block, put `set -a; . ~/repl.env; set +a` in place of the `read` and `export` lines.

In a password inside a URI, percent-encode special characters: `%` is `%25`, `/` is `%2F`, `:` is `%3A`, `@` is `%40`, `'` is `%27`. `GSSAPI` (Kerberos) is not supported.

## Several processes

Run one process per target database, each with its own log file.

A running process reserves its target database (a lease). A second process for the same database exits with code `1` and `target database lease is held`. A lease can last up to 60 seconds longer than its process: if no other replicator is running, wait and start again.

**Do not pause the process** (Ctrl+Z, `kill -STOP`, a suspended machine) for longer than 40 seconds: stop it and start it again. After a long pause another process may own the database, and the resumed one can still send **one late write** over its data before it notices.

A write that was already sent can also finish on the target **after the process has stopped**, and overwrite newer data of the next process. If the target was slow or did not respond, start again only when it works normally.

Do not delete `_replicator_checkpoint` while the replicator runs: its position is lost, and only a [new full load](#quick-start) helps. The process usually exits, but if it was started with `--start-ts` or `START_TS`, it can start again from that old time: then stop it.

## Status and logs

In a terminal the replicator shows a panel, with warnings and errors above it.

```
● running  shop → shop_new   uptime 1m13s
── replication ───────────────────────────────────────────────────────────────────────────
  lag        0s             applied up to 11:34:50
  rate       24/s           ▏▆▅▅▄█▇▆▅▅▅▆▇▇▆▅▅▆█▆▆▕ 15–30/s
  applied    1 437          batch 11:34:53: 1 (ins 1) in orders
  DDL        11:33:49       createIndexes shop.orders (v_1)
── traffic ───────────────────────────────────────────────────────────────────────────────
  source     ↓ 21.8 KiB/s   ▏▆▅▅▅█▇▆▆▅▅▇▇▇▆▅▅▆█▆▆▕ total ↓ 1.5 MiB ↑ 370.3 KiB
  target     ↑ 24.3 KiB/s   ▏▆▅▅▄█▇▆▆▅▅▆▇▇▆▅▅▆█▆▆▕ total ↑ 1.7 MiB ↓ 755.4 KiB
  machine    processes 1, active 1 · at 11:34  total ↓ 1.2 MiB ↑ 1.4 MiB
```

`lag` is how far the target is behind the source. Everything before `applied up to` is on the target.

Ctrl+C stops normally. Ctrl+Z pauses replication too; continue with `fg`, not `bg`, and see [Several processes](#several-processes). Ctrl+\\ is an emergency exit.

**Use `--log-file` together with the panel**: with the panel, `info` messages go only to the file. Rotate the log file with `logrotate` and `copytruncate`.

Every 10 seconds the JSON log has a message `progress` (field `m`). **Watch the lag and the warnings.** The replicator retries all errors forever, without exiting, except the permanent ones in [Exit codes and recovery](#exit-codes-and-recovery). Alert when `lag_sec` grows or is missing.

## Traffic

The replicator counts its traffic with both clusters, without network overhead and `verify`: a network bill will be higher.

The panel and `progress` show the traffic since the start. One file per target database in `--state-dir` keeps the total of all runs. To reset it, stop the process and delete the file. The `machine` line of the panel adds up all these files.

For one total of several users, create a common directory and start all replicators with `--state-dir /var/lib/mongo-replicator`. All users must be in the group `repl`. Only one of them can run `verify` with this directory: its files are private.

```sh
sudo install -d -m 2770 -g repl /var/lib/mongo-replicator
```

## Verification

`verify` compares the target with the source while both are in use. It never writes to the target, and stopping it does not affect the replicator.

```sh
./bin/mongo-replicator verify --db shop --dst-db shop_new --since "$START_TS" --log-file shop.verify.log
```

**What it checks:** every document changed on the source after `--since`, byte by byte, and the schema: collections with their options, indexes and views.

**What it does not prove:**

- It does not check documents that have not changed since `--since` (they come from the dump), stored functions (`system.js`), or the documents and indexes of time series collections. It does not compare the number of documents.
- Exit code `0` means "no defects found". It allows documents that were not checked, see [Complete verification](#complete-verification).

Without a mode option, `verify` runs until you press Ctrl+C or the source database is dropped. Except for `--schema-only`, it needs a running replicator: a document is checked only after the checkpoint has moved past its change. If there is no checkpoint yet, `verify` waits and warns once a minute.

Give the first run the same time as `--start-ts`. Later runs continue from the saved position and ignore `--since`. After a stop longer than the oplog window `verify` cannot continue.

### Results

`verify` logs `verification` with the current counters every 10 seconds, and `verification result` at the end.

| Field | Meaning | What to do |
|---|---|---|
| `defects` | the target document is different, missing or extra | see below |
| `unverified` | no answer; reason `hot`: the document changed during all 5 attempts; `drop`: its collection was dropped or moved to another database; `stopped`: `--ids` was stopped | see below |
| `queue` | changed documents that were not checked before the exit | run `verify` again |
| `sampled_out` | changes skipped because of `--sample`; later runs do not check them either. Only in `verification result` | [start over](#complete-verification) before the switch |
| `schema_defects` | collections, options, indexes or views are different | see the messages `schema: mismatch`. It can be lag, so repeat with `--schema-only`. If a mismatch stays, see [Not supported](#not-supported) |

- `schema: known limitation` is not counted in `schema_defects`: the replicator does not carry over [the options of new collections and new views](#not-supported). `--schema-only` reports them as `schema: mismatch`.
- `defects`, `unverified` and `sampled_out` add up over all runs that continue from the same saved position (`--ids` and `--schema-only` do not). After one defect, each of these runs exits with code `1`, even if the defect is gone. A TTL index can cause [false defects](#complete-verification).
- To see whether a defect is still there, run `verify --ids` with the file from `defects_file` or `unverified_file`. **Its result is not enough for the switch**: a report can be incomplete, and after a rename `--ids` looks under the old name and finds no defects.
- If a defect remains, the target document is wrong: do a [new full load](#quick-start).

### Complete verification

**The [switch](#switching-to-the-target) needs one verification that has checked every change since `START_TS`:**

- It began with `--since "$START_TS"`. The field `since` in its position file shows this.
- `defects`, `unverified` and `sampled_out` are `0`. The only exception is `unverified` for collections dropped on the source. Set `UNVERIFIED` to the path in `unverified_file`. This command must print the value of `unverified` **twice**, below 10000:

  ```sh
  jq -s '.[0].counts.unverified, (.[1] | if all(.reason == "drop") then length else "no" end)' "${UNVERIFIED%.unverified.json}.json" "$UNVERIFIED"
  ```

Otherwise **start over**: stop `verify`, delete the position file `<state-dir>/verify/<target database>.<code>.json`, and run `verify` with `--since "$START_TS"`, without `--sample` and `VERIFY_SAMPLE`. It checks all changes again: about 80 documents per second, or 200 with `--rate 1000`. This works only while `START_TS` is inside the oplog window. After that, do a [new full load](#quick-start).

**TTL indexes** can cause false defects `missing on the target` every time you start over: the target may delete an expired document a minute before the source. Then drop these indexes on the target, wait five minutes and start over. The replicator still applies the deletions of the source. `verify` reports a schema mismatch until you create the indexes again in step 4 of the [switch](#switching-to-the-target), not earlier. Copy the definitions from `getIndexes()` on the source: with a lower `expireAfterSeconds` the target would **delete documents that the source still has**.

```js
db.getSiblingDB("shop_new").runCommand({createIndexes: "sessions", indexes: [ /* copied definition */ ]})
```

The reports `*.defects.json` and `*.unverified.json` in the same directory **contain documents of your database**, at most 10,000 each.

**Load on the source.** `verify` adds a second change stream and up to `--rate` document reads per second. If `queue` keeps growing when the replicator has no lag, raise `--rate`, and give it again on every run. If the load is too high, press Ctrl+C: the position is saved, unless a warning says `not written`.

## Switching to the target

Before you start: the replicator is running, the lag is close to zero, and the verification is [complete](#complete-verification) so far. If not, start it over now: it can take long. If only documents that change many times a second stay `hot`, start over after step 1, when nothing changes them.

1. **Stop all writes to the source database**, including background jobs. Note the time.
2. Wait until the lag is `0s` **and** the time in `applied up to` (`applied_at` in the log, UTC) is later than the time of step 1. This is the clock of the source cluster, so allow a minute for a difference between clocks. Without writes this time still moves.
3. **Keep the replicator running.** Stop the running `verify` with Ctrl+C and start it with `--until-caught-up` and your usual `--rate` and `--state-dir`. If `verify` has never run, also add `--since "$START_TS"`. Without writes on the source, `queue` can stay the same for tens of seconds.

   ```sh
   ./bin/mongo-replicator verify --db shop --dst-db shop_new --until-caught-up --log-file shop.verify.log
   ```

4. Check the result, still with the replicator running:

   - The [verification is complete](#complete-verification). If not, start it over. If this takes too long, let the application write to the source again and switch later.
   - If you dropped [TTL indexes](#complete-verification) and everything else here is in order, create them again now.
   - `schema_defects` is `0`, see [Results](#results), and there are no warnings `schema: known limitation`. If there are, follow [Not supported](#not-supported) now.
   - Any time series collections and changed stored functions are [copied separately](#not-supported): `verify` does not check their content.
   - `verify` ended **by itself**, not by Ctrl+C, with exit code `0`, and `queue` is `0`. If not, or after any change by hand, repeat steps 2 and 3. The counters can be `0` without a complete check.

5. Stop the replicator with Ctrl+C and wait for `stopped by signal` and exit code `0`.
6. Point the application to the target.

**Do not change the order.** If you stop the replicator while the source still takes writes, the last changes are lost. If you stop it before `verify`, `verify` waits forever or leaves the last changes unchecked.

**After the switch, do not start the replicator for this database again**: it would write old data over new data. To prevent this, take the `readWrite` role on the target database away from the user of the replicator. Do not delete the checkpoint: without it, the command of the first run, or `START_TS` in the environment, repeats all changes since `START_TS` over the new data.

## Exit codes and recovery

| Code | `mongo-replicator` | `mongo-replicator verify` |
|---|---|---|
| `0` | stopped by Ctrl+C or `kill` | no defects found; see [what this does not prove](#verification) |
| `1` | permanent error, or no connection at the start | defects, an error, or stopped before there was a result |
| `2` | wrong options, URI or password input; a log or state directory problem; exit by Ctrl+\\ | the same, or the verification cannot start: no `--since`, a position of another verification, or another `verify` is running |
| `130` | Ctrl+C or `kill` at the password prompt | the same |

On a permanent error the last ERROR line says what to do; for `verify`, its field `hint`. More about some messages:

| Message | Cause | What to do |
|---|---|---|
| `replication failed, retrying` | the process keeps running and tries again every 5 seconds | read the error (field `e` in JSON) and fix its cause; for `E11000` see [Unique indexes](#unique-indexes), for `Document failed validation` [Not supported](#not-supported) |
| `no checkpoint and no start-ts: unknown where to start reading` | first run without `--start-ts`; a wrong `--dst-db`; or the checkpoint is lost | check `--dst-db`. If it is right, set `--start-ts` only if no replicator has been started with a start time since the dump was restored. Otherwise [new full load](#quick-start), but not after the switch |
| `the resume point fell out of the source oplog` | the replicator was stopped or behind for longer than the oplog window | new full load, but not after the switch |
| `checkpoint belongs to another pair of databases` | the target database was loaded from another `--db`, or its checkpoint came with a dump of another target database | check `--db` and `--dst-db`: with a typo, this is the database of another replication. Only if both are right, do a [new full load](#quick-start) |
| `target database lease is held` | another replicator uses this target database, or its lease has not ended yet | stop the other one, or [wait](#several-processes) |
| `target database lease is lost` | another process took the database, or the checkpoint was deleted | make sure that only one replicator runs for this database, then start it again without `--start-ts` and `START_TS`. For `no checkpoint and no start-ts` after that, see its row |
| `collection <ns> dropped on the source, not applied on the target` | a collection was dropped or moved to another database, or the whole database was dropped | see [After a stop on drop](#after-a-stop-on-drop) |
| `database <db> dropped on the source, not applied on the target`, `change stream invalidated (dropDatabase)` | the source database was dropped; the target may have the last copy of the data | do not delete anything on the target. Only if the database was created again, new full load |

## Limitations

The first two **lose data without an error**. From `START_TS` until the [switch](#switching-to-the-target), do not rename or drop collections on the source, even when the lag is `0s`. A drop also [stops the replicator](#deletions), and `--apply-drop` allows it only once per run. No `$out` or `mapReduce` in the mode `replace` may run from `START_TS` until the dump is finished; later they can only [remove options](#not-supported).

- **(a) Update before a rename or a drop.** For an update, the replicator reads the current document from the source a moment later. If the collection was renamed or dropped in between, the document is not found and the update is skipped without a message. The target keeps the old version of the document. After a drop this matters only if you keep the collection on the target. If a rename cannot wait until the switch, do a new full load after it.
- **(b) Rename, or drop and recreate, between `START_TS` and the end of the dump.** The dump already has the final collection. The replicator then repeats the rename and replaces this collection with one that has only the documents changed in that period. **All other documents are lost**, and `verify` does not notice it, because these documents have not changed. With drop and recreate, the replicator stops at the drop. The loss happens if you allow that drop with `--apply-drop`. A `$out` or such a `mapReduce` that started before `START_TS` and finished after it loses documents in the same way: its last step is a rename. So does a start with an old `START_TS` after a rename.
- **Documents close to 16 MB.** If a change of one is larger, the source cannot return it, and the replicator exits. Do a new full load with `--start-ts` after this change.
- **Moving a collection between databases** is not supported. Out of the source database it looks like a drop; into it, the target gets a copy.

If (a) or (b) has happened, do a [new full load](#quick-start).

### Deletions

When a collection or the whole database is dropped on the source, the replicator does not apply this and exits with code `1`. Everything before the drop is already on the target, except that the last updates of this collection can be missing, see [(a)](#limitations). A restart with the same options stops at the same place.

The drop of a view, of a temporary collection from `$out`, or of a collection that is not on the target does not stop the replicator.

For `$out` you can ignore the warning `collection created without the source options, check it manually` only if the output collection has no [options](#not-supported).

### After a stop on drop

**First check on the source whether the whole database was dropped.** Then too the replicator stops at the first collection, and the message names only this one. Do not use `--apply-drop` and do not delete anything on the target: it may have the last copy of the data.

**If the collection was dropped between `START_TS` and the end of the dump, do not use `--apply-drop`.** If it was recreated, the drop deletes the restored documents, see [(b)](#limitations). Do a new full load. **Never use it after the switch either**: it deletes the collection on the target too.

Otherwise, if the drop is expected, add `--apply-drop` to your usual command, without `--start-ts` and `START_TS`. If this ends with `no checkpoint and no start-ts`, no checkpoint was saved before the drop: do a new full load.

```sh
./bin/mongo-replicator --db shop --dst-db shop_new --log-file shop.log --apply-drop 'shop.old_orders'
```

- Use the **source** name, `<db>.<collection>`, even if `--dst-db` is different. Keep the single quotes: a name can contain `;` or other characters that the shell would run. Write a `'` in the name as `'\''`.
- The permission works once per run: a second drop of the same collection stops the replicator again.
- **Remove `--apply-drop` and `APPLY_DROP` after the drop is applied** (message `drop applied because of --apply-drop`, `DDL` line in the panel). They work again after every restart, and a later drop would delete the data without a stop.

### Unique indexes

After the first start, a restart or an error, the replicator repeats changes that are already on the target. For a short time a document can go back to an older version and, with a unique index, conflict with another document. The replicator then repeats `replication failed, retrying` with `E11000` forever.

Fix it by hand: **drop this index on the target**. Its name is in the error, and the replicator continues by itself. When the lag is close to zero, create the index again as it is on the source, if the source still has it. Until then `verify` reports a schema mismatch.

**Do not delete the conflicting document**: if it does not change on the source again, it is lost, and `verify` does not notice it. If the error begins with `createIndexes`, there is no index to drop: do a [new full load](#quick-start).

### Not supported

These changes are skipped with a warning, except for time series and stored functions. Those made before the dump are already in the dump. Repeat the others on the target by hand in step 4 of the [switch](#switching-to-the-target) (**some cannot wait**, see the first item). `collMod` needs the role `dbAdmin` there.

- `collMod` and other changes of the options of an existing collection. **Avoid them until the switch.** A change that accepts more documents or keeps them longer (also dropping a TTL index) cannot wait: make it on the target **before** the source. If the source was first:
  - Longer TTL, larger capped collection, or a TTL index dropped while the replicator lagged: do a [new full load](#quick-start). The target may have **deleted documents that the source still has**, and `verify` does not notice it.
  - Looser validator: the replicator repeats `Document failed validation` until you loosen it on the target too.
- New views.
- Options of new collections: capped, validator, collation and others. The collection is created without them. A validator can be added with `collMod`; an option that cannot be added later, such as a collation, needs a [new full load](#quick-start). If `$out` or `mapReduce` replaces a collection with options, keep that job stopped until the switch: every run removes the options on the target.
- Time series collections. Their documents are not replicated, **without a warning**. With the role `read`, `mongodump` cannot copy them and stops with `not authorized`. Leave each of them out of the dump with its own `--excludeCollection` and migrate them separately. Until they are on the target, `verify` reports `schema: mismatch`.
- Stored functions (`system.js`): later changes are not replicated, **without a warning**.
- Sharding commands.
