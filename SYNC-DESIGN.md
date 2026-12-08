# SYNC-DESIGN.md — Turso Cloud embedded-replica sync

Design doc for the two hardest parts of adding Turso Cloud embedded-replica sync to
opencode-mem-cloud (fork of tickernelz/opencode-mem v3.0.5, MIT). Design only — no
production code. Everything here was read out of this repo and out of
`node_modules/@libsql/{core,client}` + `node_modules/libsql` (0.18.0 / 0.5.29); no APIs
were guessed.

## Problem statement

The plugin runs in-process in every OpenCode session, so N concurrent sessions are N
processes sharing one local store (`~/.opencode-mem/data/`: `user-profiles.db`,
`ai-sessions.db`, `user-prompts.db`, `metadata.db`, `projects/*_shard_*.db`,
`users/*_shard_*.db`). Today they coordinate with Turso's experimental
`multiprocess_wal` (`tursoMultiprocessWal: true`, `connection-manager.ts`). Sync is
built on `@libsql/client` embedded replicas, which assume **one process** performs
`sync()` on a given local file — two processes syncing the same file is unsafe. And
concurrent cross-engine access (Turso engine + libsql on one file) is unproven:
this repo's own `warnOnForeignSqliteShm` (connection-manager.ts) documents that a
foreign writer beside `-tshm` "silently diverges and loses its own next write"
(issue #435). Sequential single-engine-at-a-time access **is proven safe** by live
test: libsql opens existing `@tursodatabase/database` files directly — reads, writes
round-trip visible to Turso, `vector_distance_cos`/`vector32` over F32_BLOB rank
identically, and multiprocess_wal files with `-tshm` sidecars open fine.

So the architecture is anchored on one invariant: **at any instant, a shard file is
touched by either the Turso processes (concurrently, via multiprocess_wal) or by one
libsql process alone — never both at the same instant.** Everything below enforces
that invariant.

Decisions (ADR summary):

| #   | Decision                                                                                                                                            | Rejected alternative                                | Why                                                                                                                                                                                                                 |
| --- | --------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1   | Followers keep `TursoDb`; only the leader ever creates libsql clients, and only inside gated sync rounds                                            | All processes switch to `LibsqlDb`                  | Proven daily paths (vector search, WAL recovery, encryption) stay untouched; a libsql-everywhere mode has its own unproven multi-process replica semantics and drags the whole storage layer through a rewrite      |
| 2   | Leader election = JSON lease file in the storage dir, reusing `operation-lock.ts` machinery                                                         | OS file locks (flock) / singletons                  | Consistent with `operation-lock.ts` / `wal-index-recovery.ts`; already cross-platform, stale-aware, and test-covered                                                                                                |
| 3   | Every libsql touch of a shard file happens while holding `.turso-operation.lock`; followers reopen Turso handles after each round (generation bump) | Concurrent two-engine access, gated only for writes | Existing gate covers writes but not reads/opens; #435 makes read-open during a libsql round hazardous too                                                                                                           |
| 4   | First-enable = backup + point libsql at existing files + bootstrap sync. **No format migration.**                                                   | SQL-level copy migration (engine-migrator pattern)  | Live test proved libsql reads/writes Turso files natively; migration would be pure risk                                                                                                                             |
| 5   | `databaseEncryptionEnabled` + sync = supported with caution (empirical Turso Cloud verification still required, gate V5)                            | Hard startup error                                  | Live code check: `@libsql/client` passes `encryptionKey` + `remoteEncryptionKey` + `syncUrl` + `syncPeriod` to the native layer with no rejection; the earlier `libsql@0.5.29` types citation was the wrong package |

Non-goals: deletion propagation (no tombstones — remote-only deleted rows resurrect
as remote-newer on re-enable), multi-host stores (one `storagePath` on one machine is
the deployment assumption; all lock logic is same-host), zero write-stall sync rounds,
UI/toast changes.

---

## 1. Leader election

New module `src/storage/turso/sync-leader.ts`. Election is scoped per storage dir;
only meaningful when `tursoSyncUrl` is configured.

### Lockfile

- Path: `<storagePath>/sync/leader.lock` (mkdir -p `sync/` first).
- Content: the same JSON lease shape as `operation-lock.ts`:
  `{ id: uuid, pid, timestamp, operation: "sync-leader" }`.
- Acquisition (startup, and on every follower election check):
  1. `readLiveTursoLock(path)` (reused as-is). Live lease → we are a follower.
  2. Otherwise `writeFileSync(path, state, { flag: "wx" })`. `EEXIST` → re-read;
     still live → follower; gone → retry the `wx`.
- Release: `releaseTursoLock(path, id)` (ownership-by-id, never by PID).
- Heartbeat: `heartbeatTursoLock(path, id)` after **every per-file sync()** and at
  least every 30 s during long operations (bootstrap heartbeats per row batch, same
  as `engine-migrator.ts`).
- Stale TTL: `SYNC_LEADER_STALE_MS = 10 * 60 * 1000`. This is deliberately much
  shorter than `TURSO_LOCK_STALE_MS` (30 min): a healthy leader heartbeats every
  interval (~60 s), so 10 min of silence means a stuck leader, not a slow one.

### Followers

Followers **never** create libsql clients and never set `syncInterval` anywhere.
Their entire sync duty is:

- Run an election check every `SYNC_ELECTION_CHECK_MS = 15_000` ± up to 5 s jitter
  (jitter avoids a thundering herd when the leader dies).
- Honor the round-generation signal (below): on the next `getConnection`/touch, if
  the generation changed since the handle was opened, the handle is closed and
  reopened once. Reopen rebuilds the WAL index from `-wal` — the same
  already-proven recovery path `wal-index-recovery.ts` relies on — which is how
  followers see freshly pulled remote frames. Worst-case visibility lag is one
  round + one handle touch (well under a minute at the default interval), plus the
  existing idle close (`SHARD_CONNECTION_IDLE_MS = 600_000`) as a backstop.

### Sync rounds (the mutual-exclusion core)

Leader runs a round every `tursoSyncIntervalMs` (default 60_000, min 1_000). One
round = sequential `sync()` over every candidate file
(`user-profiles.db`, `ai-sessions.db`, `user-prompts.db`, `metadata.db`,
`projects/*_shard_*.db`, `users/*_shard_*.db` — the `collectCandidateDbs()` list,
skipping `.bak`/`.tmp` exactly like `listDbFiles`).

Round protocol:

1. Leader acquires `acquireTursoOperationLock("turso-sync-round")` — the **same**
   `.turso-operation.lock` file used by engine/encryption migrations. This blocks
   follower _writes_ through the existing `assertNoTursoMigrationInProgress()` gate.
2. Follower `getConnection` on any shard, when sync is enabled, must **wait**
   (bounded, e.g. 30 s) while a round or bootstrap holds the operation lock, instead
   of erroring. This is the one behavioral addition to `connection-manager.ts`: an
   _open_ during a round is exactly the concurrent cross-engine access that is
   unproven, so it is serialized too, not just writes.
3. Per file: open (or reuse, within the round) a single-connection libsql client
   (`createClient({ url: "file:<path>", syncUrl, authToken })` — note
   `@libsql/client` already forces `maxConnections = 1` when `syncUrl` is set,
   sqlite3.js line 45), set `PRAGMA wal_autocheckpoint = 0` on it, call `sync()`,
   close the client. **The leader never checkpoints or truncates `-wal` during a
   round**: follower readers hold the WAL open through `-tshm`, which libsql does
   not coordinate with; truncating under them reproduces the issue-#435 "short read
   on WAL frame" corruption signature. WAL compaction is left to Turso's own
   multiprocess-coordinated checkpointing between rounds (applied frames are valid
   SQLite WAL frames — proven by the round-trip test — so Turso checkpointing them
   is ordinary page copying).
4. After the last file: write `<storagePath>/sync/round.json`
   (`{ generation, finishedAt }`), release the operation lock. The generation bump
   happens **after** the lock is released and after all frames are applied —
   bumping earlier would make followers reopen mid-round.
5. Follower handles opened before the previous generation see the bump on next
   touch and reopen once (see Followers).

### Pushing follower-written frames; ordering

Followers commit through Turso into the shared `-wal` between rounds. The leader's
`sync()` push reads WAL frames since its last acked replication index, so
follower-written frames are included in the next round's push. Because exactly one
process ever pushes, there is no push-ordering problem; the remaining question —
does libsql's push actually cover Turso-written frames — is verification gate V2
(Open questions), with a fallback: an explicit SQL-level push of count-diverged rows
through the remote client inside the same gated round.

### Failure modes

- **Split-brain (two leaders).** Possible only via (a) a leader alive-but-stuck past
  the 10-min TTL, or (b) the documented stat→unlink nanosecond race in
  `operation-lock.ts`. Both are bounded: _every_ libsql file touch happens under
  `.turso-operation.lock`, so a second leader's round fails with `EEXIST` /
  `TursoLockOwnershipLostError`, backs off to follower, and retries next interval.
  Two leaders can therefore never have libsql access to a file concurrently; the
  worst case is a skipped round.
- **Leader SIGKILLed mid-push.** `sync()` is read-mostly on the local file (push
  reads the WAL; a killed push leaves the local file intact). Pulled-but-unacked or
  pushed-but-unacked frames are simply retried: both `leader.lock` and
  `.turso-operation.lock` are cleaned up immediately by the dead-PID path of
  `readLiveTursoLock` (no 30-min wait — PID liveness short-circuits the TTL), the
  next follower election check (≤15 s) elects a new leader, and its first round
  heals the state.
- **Clock skew.** Irrelevant by construction: lease staleness is judged primarily by
  `isProcessAlive(pid)` (same host), with the lease timestamp/mtime only catching
  alive-but-stuck owners — and those comparisons are always between processes on the
  same machine, so NTP skew cannot matter. No cross-host lock semantics exist.
- **Residual `-shm` beside `-tshm`** after a leader round is expected (libsql's own
  sidecar). `warnOnForeignSqliteShm` must recognize this case when sync is enabled
  and demote it to a one-time info log, or every session open logs a false alarm.

### Shutdown behavior

Order in `closeTursoAndInvalidateCaches` (lifecycle.ts) when sync is enabled:

1. Stop the round timer. Wait out any in-flight round.
2. If leader: one bounded final push — all files, deadline ~2 s total (the host
   allows only ~5 s between SIGTERM and SIGKILL; `connection-manager.closeAll`
   already works within that budget). No checkpointing. If the deadline is missed,
   stop silently: unpushed frames are pushed by the next leader.
3. `releaseTursoSyncLeadership()` (release the leader lease).
4. Existing `closeAll()`.

In the synchronous `exitHandler` (index.ts): **never** call `sync()` — no network
I/O in an exit handler. Only release the leader lease (cheap, idempotent, sync).
Crash-without-release is covered by dead-PID takeover.

### `tursoMultiprocessWal` in sync mode: keep `true`

- Follower processes still need concurrent Turso access; disabling it degrades to
  single-owner mode and every follower open fails loudly while the leader holds
  handles — a regression, not a safety win.
- The cross-engine hazard is orthogonal to this flag: `multiprocess_wal` coordinates
  only Turso processes among themselves. The invariant that actually buys safety is
  the gated round + reopen-on-generation protocol above.
- Windows is unchanged: the flag is accepted but ignored there (single-owner), and
  the leader-based design is compatible with that (the leader is simply the only
  local writer, as today).

---

## 2. First-enable bootstrap (resolved branch: no migration)

Live testing settled the branch: `@libsql/client` opens existing
`@tursodatabase/database` files directly (reads, writes round-trip to Turso, identical
vector ranking, multiprocess_wal files with `-tshm` fine under sequential access).
So there is **no format migration, no engine-migrator reuse for format reasons**.
First-enable = backup → smoke-test → bootstrap sync → mark. The engine-migrator's
_procedural_ patterns (staged verification, `.bak` backups, operation lock,
heartbeat) are still reused as procedure, not as code.

Executed by the freshly elected leader under
`acquireTursoOperationLock("turso-sync-bootstrap")` (30-min lease + per-row-batch
heartbeat, as migrations do). Idempotent and crash-resumable via per-file markers.

Per file, in order (aux DBs first — smallest, fastest signal; `metadata.db` next;
then `projects/*` then `users/*` shards):

1. **Backup.** Under `withSqliteFileLockRetry` (mirroring
   `swapRewrittenDatabase`): checkpoint via the Turso engine if `-wal` is non-empty,
   then `copySqliteDatabase(dbPath, "<dbPath>.pre-sync-<ISO>.bak")` — same naming
   convention as `.pre-tursodb-<ts>.bak`. Backup is a copy; the original is never
   removed in this branch.
2. **Verify backup.** Row counts per table on the `.bak` equal the source's
   pre-backup counts (snapshot taken just before the copy). Abort on mismatch.
3. **Open smoke test.** Create the libsql client over the original file,
   `SELECT 1`, then per-table `COUNT(*)` equal to the Turso-side counts. Abort on
   mismatch (file left untouched).
4. **Bootstrap sync.** Create the sync client (`syncUrl`, `authToken`,
   `readYourWrites` default). Before the first `sync()`, query remote row counts:
   - Remote empty → first `sync()` should be push-dominant. After it, remote counts
     must equal local counts; if instead local counts dropped (an empty remote
     snapshot was pulled over local data), abort and roll back (step 7).
   - Remote non-empty and no `<storagePath>/sync/seeded/<basename>.json` marker for
     this file → diverged re-enable: enter the LWW reconcile (section 4), then
     re-verify.
5. **Marker.** Write `<storagePath>/sync/seeded/<basename>.json`
   (`{ file, counts, seededAt }`). Crash mid-way → next bootstrap skips marked
   files and resumes unmarked ones; nothing was deleted, so re-running is safe.
6. **Retention.** Keep the two newest `.pre-sync-*.bak` per file after its marker
   exists; never auto-delete otherwise.
7. **Rollback** (abort path or user-initiated): unset the sync keys, then restore
   any damaged file: close all handles for it, swap the newest `.bak` back over the
   original (copy→remove→rename under `withSqliteFileLockRetry`, operation
   `"turso-sync-rollback"`). In the happy path nothing ever needs restoring — the
   originals were only ever opened, checkpointed, and synced, never replaced.

Global marker `<storagePath>/sync/bootstrap-complete.json` is written after the last
per-file marker. Until then, every startup with sync enabled re-runs bootstrap
(idempotent); rounds do not start before it completes.

---

## 3. Config interplay

Keys (new unless noted): `tursoSyncUrl`, `tursoSyncAuthToken`,
`tursoSyncIntervalMs` (default 60000, clamped ≥ 1000), existing `tursoMultiprocessWal`
(default true), existing `databaseEncryptionEnabled` / `databaseEncryptionKey` /
`databaseEncryptionCipher`.

Validation runs at startup, before any file is opened; violations are hard errors.

| `tursoSyncUrl` | AuthToken | IntervalMs | MultiprocessWal | Encryption | Result                                                                                                                                                      |
| -------------- | --------- | ---------- | --------------- | ---------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| unset          | any       | any        | any             | any        | Today's behavior. Sync-only keys set without a URL → startup error (typo guard).                                                                            |
| set            | unset     | any        | any             | any        | **Startup error**: `tursoSyncUrl requires tursoSyncAuthToken`.                                                                                              |
| set            | set       | set        | true            | false      | **Supported target config.** Leader + gated rounds; followers multiprocess.                                                                                 |
| set            | set       | unset      | any             | false      | Supported; interval defaults to 60000.                                                                                                                      |
| set            | set       | ≤ 999      | any             | false      | **Startup error**: interval must be ≥ 1000.                                                                                                                 |
| set            | set       | any        | false           | false      | Supported, degraded: single-owner mode exactly as today (Windows falls here too) — concurrent sessions fail loudly on open; sync itself works.              |
| set            | set       | any        | any             | true       | **Supported with caution** — no end-to-end verification against a real Turso Cloud DB yet (no credentials in this environment); see note below and gate V5. |

Why encryption+sync is supported-with-caution rather than refused: live code check
shows the sync path passes the combination through cleanly —
`@libsql/client/lib-esm/sqlite3.js` forwards `encryptionKey`, `remoteEncryptionKey`,
`syncUrl`, and `syncPeriod` together to the native layer with no rejection (the only
config-level rejection is `:memory:` + `syncUrl`, `URL_INVALID`), and
`@libsql/core/lib-esm/api.d.ts` declares `encryptionKey` alongside `syncUrl`. An
earlier draft cited `node_modules/libsql@0.5.29` legacy type defs as evidence
against; that package is not what the sync path uses, so the objection is withdrawn.
What remains unproven is empirical, not structural: frames sync opaquely (the local
key suffices for push/pull), and a fresh replica pull must decrypt locally — that
needs one run against a real Turso Cloud DB before this row graduates from
"caution" to rollout clearance (gate V5, Open questions). Configure
`databaseEncryptionKey`/cipher exactly as for the unsynced store; encryption-only
(no sync URL) behaves exactly as today.

---

## 4. Rollout / rollback

- **Ship dark.** Leader/round/bootstrap code lands with the keys unset: the sync
  path is dead code, storage behavior is byte-identical to today.
- **Dogfood** on a scratch profile (overridden storage path) with a dedicated cloud
  database and a scoped `tursoSyncAuthToken`, before enabling on real stores.
- **Kill switch.** Removing `tursoSyncUrl` returns the plugin to unsynced local
  mode immediately: local files were never replaced or deleted (decision 4), leftover
  `sync/` markers and `.pre-sync-*.bak` files are ignored. Turso engine + multiprocess
  WAL resume exactly as before.
- **Re-enable with cloud divergence.** On enable, any file with local rows the cloud
  lacks _and_ cloud rows the local file lacks (and no seed marker) enters LWW
  reconcile inside the bootstrap lock: per `id` (memories and all aux tables key on
  `id TEXT PRIMARY KEY` with `updated_at INTEGER NOT NULL` — schema-migrations.ts),
  newer `updated_at` wins; local-only rows are pushed, remote-only rows are pulled.
  Reconcile writes go through a direct `TursoDb` handle the way `engine-migrator`
  writes staged files — bypassing the memory-client write gate that the bootstrap
  lock itself holds. Then bootstrap continues at step 4 (seeded sync).
  Known consequence (accepted, documented in Non-goals): rows deleted locally while
  sync was off have no tombstone and resurrect from the cloud as remote-newer.
- **Full rollback.** Restore the newest `.pre-sync-<ts>.bak` per file (section 2
  step 7) and drop/recreate the cloud database. The `.bak` predates any sync, so this
  returns the store to the exact pre-enable state.
- **Runtime note for tests.** Bun 1.3.14 cannot load `@tursodatabase/database`'s
  native binding (`connectAsync` undefined); node 26 works. Sync tests — which open
  real Turso handles and libsql clients against real files — must run under
  node ≥ 26; CI pins node for the storage/sync suites, and Bun-only runs skip them
  explicitly rather than failing spuriously.

---

## Open questions

1. NON-BLOCKING — Does libsql's first `sync()` on a non-empty local file with an
   empty remote push local data up, or pull an empty snapshot over it? The bootstrap
   handles both outcomes (step 4 aborts + rolls back on the destructive one), so
   implementation can proceed; the empirical answer only decides whether the
   SQL-push fallback (seed the cloud via the remote client, then let local pull)
   becomes the default seeding route. Verify empirically before dogfood.
2. NON-BLOCKING — Does libsql `sync()` push cover frames written by _Turso_
   processes (gate V2)? Fallback is an explicit SQL-level push of count-diverged
   rows inside the same gated round; verify in soak before default-on rollout.
3. NON-BLOCKING — Soak-test the reopen-on-generation invariant under concurrent
   follower writes + leader rounds: no "short read on WAL frame" / "invalid page
   type" signatures, `PRAGMA integrity_check` clean on both sides (gate V3/V4).
   Required before rollout stage 3; the design does not change based on the result —
   a failure means shipping stays blocked, not redesigned.
4. NON-BLOCKING — `@libsql/client` `syncInterval` units disagree internally
   (`api.d.ts` says seconds; the README example uses 60000 for one minute; the value
   is passed through verbatim as native `syncPeriod`). The adapter converts from
   `tursoSyncIntervalMs`; determine the native unit empirically and convert
   accordingly.
5. NON-BLOCKING — End-to-end verification of encryption + sync against a real Turso
   Cloud DB (gate V5; no credentials in this environment). The config table already
   allows the combination with a caution; this run is what converts the caution into
   rollout clearance. Confirm: frames sync opaquely with the local key in place, and
   a fresh replica pull decrypts locally with correct content.

None blocking. Implementer: `dev-be` owns all of it (`src/storage/turso/
sync-leader.ts`, `sync-bootstrap.ts`, `sync-rounds.ts`, additions to
`connection-manager.ts`, `lifecycle.ts`, `config.ts`, `error-classifiers.ts`);
`dev-fe` has no work in this design.
