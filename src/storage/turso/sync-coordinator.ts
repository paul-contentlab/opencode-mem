import {
  createClient,
  type Client,
  type InStatement,
  type InValue,
  type ResultSet as LibsqlResultSet,
} from "@libsql/client";
import { connect } from "@tursodatabase/database";
import { existsSync, mkdirSync, statSync } from "node:fs";
import { basename, dirname } from "node:path";
import { CONFIG } from "../../config.js";
import { log, safeLog } from "../../shared/logger.js";
import {
  buildConnectOptions,
  buildLibsqlClientConfig,
  resolveDatabaseEncryption,
  resolveTursoSyncSettings,
  type TursoSyncSettings,
  tursoConnectionManager,
} from "./connection-manager.js";
import { TursoDb, type SqlValue } from "./turso-db.js";
import { acquireTursoOperationLock, isTursoLockOwnershipLostError } from "./operation-lock.js";
import { copySqliteDatabase, withSqliteFileLockRetry } from "./sqlite-handle-release.js";
import {
  acquireSyncLeadership,
  readSyncGeneration,
  readSyncRoundState,
  releaseSyncLeadershipSync,
  SYNC_ELECTION_CHECK_MS,
  SYNC_ELECTION_JITTER_MS,
  type SyncLeaderLease,
} from "./sync-leader.js";
import {
  collectSyncCandidateDbs,
  orderSyncCandidateDbs,
  runSyncRound,
  SYNC_ROUND_FILE_TIMEOUT_MS,
  type SyncRoundDeps,
  type SyncRoundOptions,
  type SyncRoundResult,
} from "./sync-rounds.js";
import {
  bootstrapCompleteMarkerPath,
  clearBootstrapAbortedMarker,
  isBootstrapComplete,
  restoreSyncBackup,
  retainSyncBackups,
  runSyncBootstrap,
  type SyncBootstrapOps,
  type SyncBootstrapResult,
  type TableCounts,
} from "./sync-bootstrap.js";
import { getTursoSyncRole, resetTursoSyncRole, setTursoSyncRole } from "./sync-role.js";

/**
 * Runtime coordinator for Turso Cloud embedded-replica sync.
 *
 * - Elects one leader per `storagePath` (JSON lease, `sync-leader.ts`).
 * - The leader runs first-enable bootstrap (`sync-bootstrap.ts`) then gated
 *   rounds (`sync-rounds.ts`) every `tursoSyncIntervalMs`.
 * - Followers never create libsql clients or call `sync()`; their only job is
 *   an election check. Pulled frames become visible through the connection
 *   manager's reopen-on-generation.
 * - Shutdown: stop timer, wait out a round, one bounded final push, release the
 *   lease. The synchronous `exit` handler only releases the lease.
 *
 * Ship-dark: when `tursoSyncUrl`/`tursoSyncAuthToken` are unset, nothing here
 * starts and storage behavior is unchanged.
 */

type RowRecord = Record<string, unknown>;

const SYNC_AFTER_WRITE_DEBOUNCE_MS = 1_500;
const SYNC_MIN_ROUND_SPACING_MS = 5_000;
const FINAL_PUSH_BUDGET_MS = 2_000;
const LEADER_HEARTBEAT_MS = 30_000;

interface SyncRuntimeState {
  started: boolean;
  suspended: boolean;
  settings: TursoSyncSettings | null;
  leadership: SyncLeaderLease | null;
  roundTimer: ReturnType<typeof setTimeout> | null;
  electionTimer: ReturnType<typeof setTimeout> | null;
  heartbeatTimer: ReturnType<typeof setInterval> | null;
  debounceTimer: ReturnType<typeof setTimeout> | null;
  inFlight: Promise<SyncRoundResult | null> | null;
  lastRoundAt: number;
  observerInstalled: boolean;
}

const SYNC_OWNERS_KEY = Symbol.for("opencode-mem.turso.syncOwners");
const MODULE_SYNC_OWNER = Symbol("opencode-mem.turso.syncOwner");

function processSyncOwners(): Map<string, symbol> {
  const g = globalThis as typeof globalThis & {
    [SYNC_OWNERS_KEY]?: Map<string, symbol>;
  };
  if (!g[SYNC_OWNERS_KEY]) {
    g[SYNC_OWNERS_KEY] = new Map<string, symbol>();
  }
  return g[SYNC_OWNERS_KEY];
}

function claimProcessSyncOwner(storagePath: string): boolean {
  const owners = processSyncOwners();
  const existing = owners.get(storagePath);
  if (existing && existing !== MODULE_SYNC_OWNER) {
    return false;
  }
  owners.set(storagePath, MODULE_SYNC_OWNER);
  return true;
}

function releaseProcessSyncOwner(storagePath?: string): void {
  const owners = processSyncOwners();
  if (storagePath !== undefined) {
    if (owners.get(storagePath) === MODULE_SYNC_OWNER) {
      owners.delete(storagePath);
    }
    return;
  }
  for (const [key, owner] of owners.entries()) {
    if (owner === MODULE_SYNC_OWNER) {
      owners.delete(key);
    }
  }
}

const state: SyncRuntimeState = {
  started: false,
  suspended: false,
  settings: null,
  leadership: null,
  roundTimer: null,
  electionTimer: null,
  heartbeatTimer: null,
  debounceTimer: null,
  inFlight: null,
  lastRoundAt: 0,
  observerInstalled: false,
};

function clearTimer(timer: ReturnType<typeof setTimeout> | null): void {
  if (timer) clearTimeout(timer);
}
function clearIntervalTimer(timer: ReturnType<typeof setInterval> | null): void {
  if (timer) clearInterval(timer);
}

function syncIntervalMs(settings: TursoSyncSettings): number {
  return Math.max(1_000, settings.intervalMs ?? 60_000);
}

function discoverCandidateDbs(storagePath: string): string[] {
  return orderSyncCandidateDbs(storagePath, collectSyncCandidateDbs(storagePath));
}

function quoteIdent(name: string): string {
  return `"${name.replace(/"/g, '""')}"`;
}

function isoStamp(now: Date = new Date()): string {
  return now.toISOString().replace(/[:.]/g, "-");
}

const LOCAL_ONLY_TABLES = new Set(["shard_metadata", "shards", "profile_learning_lock"]);
const SHARD_FILENAME_RE = /^(project|user)_([^_]+)_shard_\d+\.db$/;
const REMOTE_BATCH_SIZE = 50;

/** Derive `opencode_<scope>_<hash>` container_tag for shard DB filenames, or null for aux DBs. */
export function shardContainerTagForPath(dbPath: string): string | null {
  const match = SHARD_FILENAME_RE.exec(basename(dbPath));
  if (!match) return null;
  return `opencode_${match[1]}_${match[2]}`;
}

function toRemoteValue(value: unknown): InValue {
  if (value === null || value === undefined) return null;
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (value instanceof Uint8Array) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  return value as InValue;
}

function toLocalValue(value: unknown): SqlValue {
  if (value === null || value === undefined) return null;
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (value instanceof Uint8Array) return value;
  return value as SqlValue;
}

function toCreateTableIfNotExists(sql: string): string {
  return sql.replace(/^CREATE\s+TABLE\s+(?!IF\s+NOT\s+EXISTS\b)/i, "CREATE TABLE IF NOT EXISTS ");
}

function orderTablesForSync(tables: string[]): string[] {
  // Ensure parent tables are created/synced before FK child tables.
  const rank = (name: string): number => {
    switch (name) {
      case "user_profiles":
      case "ai_sessions":
      case "user_prompts":
        return 0;
      case "user_profile_changelogs":
      case "ai_messages":
      case "pending_capture_evidence":
        return 2;
      default:
        return 1;
    }
  };
  return [...tables].sort((a, b) => {
    const r = rank(a) - rank(b);
    return r !== 0 ? r : a.localeCompare(b);
  });
}

function valueKey(value: unknown): string {
  if (value === null || value === undefined) return "null";
  if (typeof value === "bigint") return `bigint:${value.toString()}`;
  if (value instanceof Uint8Array) return `bytes:${Buffer.from(value).toString("base64")}`;
  if (value instanceof ArrayBuffer) {
    return `bytes:${Buffer.from(new Uint8Array(value)).toString("base64")}`;
  }
  return `${typeof value}:${String(value)}`;
}

function rowKey(row: RowRecord, columns: string[]): string {
  return columns.map((column) => valueKey(row[column])).join("\u0000");
}

function libsqlRows(result: LibsqlResultSet): RowRecord[] {
  return result.rows.map((row) => {
    const record: RowRecord = {};
    result.columns.forEach((column, index) => {
      record[column] = row[index] ?? null;
    });
    return record;
  });
}

async function listTablesVia(exec: (sql: string) => Promise<RowRecord[]>): Promise<string[]> {
  const rows = await exec(
    `SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '__turso_internal_%' ORDER BY name`
  );
  return rows.map((row) => String(row.name)).filter((name) => !LOCAL_ONLY_TABLES.has(name));
}

async function countsVia(
  exec: (sql: string) => Promise<RowRecord[]>,
  tables: string[]
): Promise<TableCounts> {
  const counts: TableCounts = {};
  for (const table of tables) {
    try {
      const rows = await exec(`SELECT COUNT(*) AS count FROM ${quoteIdent(table)}`);
      counts[table] = Number(rows[0]?.count ?? 0);
    } catch {
      counts[table] = 0;
    }
  }
  return counts;
}

async function openTursoHandle(dbPath: string): Promise<TursoDb> {
  const encryption = resolveDatabaseEncryption();
  return new TursoDb(await connect(dbPath, buildConnectOptions(encryption)));
}

async function tursoTableCounts(db: TursoDb): Promise<TableCounts> {
  const tables = await listTablesVia((sql) => db.all(sql));
  return countsVia((sql) => db.all(sql), tables);
}

function remoteClient(settings: TursoSyncSettings): Client {
  return createClient({ url: settings.url, authToken: settings.authToken });
}

async function remoteCountsFor(
  settings: TursoSyncSettings,
  dbPath: string,
  tables: string[]
): Promise<TableCounts> {
  const client = remoteClient(settings);
  const shardTag = shardContainerTagForPath(dbPath);
  const counts: TableCounts = {};
  try {
    for (const table of tables) {
      try {
        const res =
          table === "memories" && shardTag
            ? await client.execute({
                sql: `SELECT COUNT(*) AS count FROM ${quoteIdent(table)} WHERE "container_tag" = ?`,
                args: [shardTag],
              })
            : await client.execute(`SELECT COUNT(*) AS count FROM ${quoteIdent(table)}`);
        const rows = libsqlRows(res);
        counts[table] = Number(rows[0]?.count ?? 0);
      } catch {
        counts[table] = 0;
      }
    }
    return counts;
  } finally {
    client.close();
  }
}

export function syncBootstrapBackupPath(dbPath: string, now: Date = new Date()): string {
  return `${dbPath}.pre-sync-${isoStamp(now)}.bak`;
}

/** Production `SyncBootstrapOps`. IO is real; safety sequence is in sync-bootstrap.ts. */
function createBootstrapOps(storagePath: string, settings: TursoSyncSettings): SyncBootstrapOps {
  const closeHandle = (dbPath: string) => tursoConnectionManager.closeConnection(dbPath);

  return {
    candidateDbs: () => discoverCandidateDbs(storagePath),

    async prepareBackup(dbPath) {
      await closeHandle(dbPath);
      return withSqliteFileLockRetry(async () => {
        if (!existsSync(dbPath)) {
          throw new Error(`Cannot back up missing database ${dbPath}`);
        }
        const db = await openTursoHandle(dbPath);
        let counts: TableCounts;
        try {
          const walPath = `${dbPath}-wal`;
          if (existsSync(walPath) && statSync(walPath).size > 0) {
            await db.execute("PRAGMA wal_checkpoint(TRUNCATE)");
          }
          counts = await tursoTableCounts(db);
        } finally {
          await db.close();
        }
        const backupPath = syncBootstrapBackupPath(dbPath);
        copySqliteDatabase(dbPath, backupPath);
        return { backupPath, counts };
      });
    },

    async verifyBackup(backupPath, expected) {
      const db = await openTursoHandle(backupPath);
      try {
        const tables = Object.keys(expected);
        const actual = await countsVia((sql) => db.all(sql), tables);
        for (const table of tables) {
          if (Number(actual[table] ?? 0) !== Number(expected[table] ?? 0)) {
            throw new Error(
              `Turso sync backup verification failed for ${backupPath}: ` +
                `${table} has ${actual[table] ?? 0} rows, expected ${expected[table] ?? 0}`
            );
          }
        }
      } finally {
        await db.close();
      }
    },

    async smokeTest(dbPath, expected) {
      const db = await openTursoHandle(dbPath);
      try {
        await db.all("SELECT 1");
        const tables = Object.keys(expected);
        const actual = await countsVia((sql) => db.all(sql), tables);
        for (const table of tables) {
          if (Number(actual[table] ?? 0) !== Number(expected[table] ?? 0)) {
            throw new Error(
              `Turso sync smoke test failed for ${dbPath}: ` +
                `${table} has ${actual[table] ?? 0} rows, expected ${expected[table] ?? 0}`
            );
          }
        }
      } finally {
        await db.close();
      }
    },

    readRemoteCounts(dbPath, tables) {
      return remoteCountsFor(settings, dbPath, tables);
    },

    async bootstrapSync(dbPath) {
      return syncFileViaSql({
        dbPath,
        settings,
        closeHandle,
        allowLocalWinsOnTie: true,
      });
    },

    async reconcileDiverged(dbPath, remoteBefore) {
      return syncFileViaSql({
        dbPath,
        settings,
        expectedTables: Object.keys(remoteBefore),
        closeHandle,
        allowLocalWinsOnTie: true,
      });
    },

    restoreBackup(dbPath, backupPath) {
      return restoreSyncBackup(dbPath, backupPath);
    },

    async retainBackups(dbPath) {
      retainSyncBackups(dbPath);
    },
  };
}

interface SyncFileSqlParams {
  dbPath: string;
  settings: TursoSyncSettings;
  expectedTables?: string[];
  closeHandle: (dbPath: string) => Promise<void>;
  allowLocalWinsOnTie?: boolean;
}

function pickWinnerRow(
  table: string,
  columns: string[],
  localRow: RowRecord,
  remoteRow: RowRecord,
  allowLocalWinsOnTie: boolean
): "local" | "remote" | "conflict" {
  if (columns.includes("updated_at")) {
    const localUpdated = Number(localRow.updated_at ?? 0);
    const remoteUpdated = Number(remoteRow.updated_at ?? 0);
    if (remoteUpdated > localUpdated) return "remote";
    if (localUpdated > remoteUpdated) return "local";
    return allowLocalWinsOnTie ? "local" : "conflict";
  }

  if (columns.includes("last_analyzed_at")) {
    const localAnalyzed = Number(localRow.last_analyzed_at ?? 0);
    const remoteAnalyzed = Number(remoteRow.last_analyzed_at ?? 0);
    if (remoteAnalyzed > localAnalyzed) return "remote";
    if (localAnalyzed > remoteAnalyzed) return "local";
    const localVersion = Number(localRow.version ?? 0);
    const remoteVersion = Number(remoteRow.version ?? 0);
    if (remoteVersion > localVersion) return "remote";
    if (localVersion > remoteVersion) return "local";
    return allowLocalWinsOnTie ? "local" : "conflict";
  }

  if (table === "user_prompts") {
    const score = (row: RowRecord) =>
      (Number(row.captured ?? 0) > 0 ? 4 : 0) +
      (Number(row.user_learning_captured ?? 0) > 0 ? 2 : 0) +
      (row.linked_memory_id ? 2 : 0) +
      Number(row.capture_attempts ?? 0);
    const localScore = score(localRow);
    const remoteScore = score(remoteRow);
    if (remoteScore > localScore) return "remote";
    if (localScore > remoteScore) return "local";
    return allowLocalWinsOnTie ? "local" : "conflict";
  }

  return allowLocalWinsOnTie ? "local" : "conflict";
}

async function flushRemoteBatch(remote: Client, batch: InStatement[]): Promise<void> {
  if (batch.length === 0) return;
  for (let i = 0; i < batch.length; i += REMOTE_BATCH_SIZE) {
    await remote.batch(batch.slice(i, i + REMOTE_BATCH_SIZE), "write");
  }
}

/**
 * Row-level bidirectional SQL sync between one local `.db` file and the single
 * shared Turso Cloud database.
 *
 * - Each aux DB owns distinct table names (`user_profiles`, `ai_sessions`,
 *   `user_prompts`, `tag_labels`, `skills`, etc.).
 * - Project/user shards share one unified `memories` vector table (`F32_BLOB`)
 *   in Turso Cloud, scoped by `container_tag` so each shard only pulls its own
 *   rows.
 * - Local-only bookkeeping tables (`shard_metadata`, `shards`,
 *   `profile_learning_lock`) are excluded via `listTablesVia`.
 */
async function syncFileViaSql(params: SyncFileSqlParams): Promise<TableCounts> {
  const { dbPath, settings, expectedTables = [], closeHandle, allowLocalWinsOnTie = true } = params;
  await closeHandle(dbPath);
  const local = await openTursoHandle(dbPath);
  const remote = remoteClient(settings);
  const shardTag = shardContainerTagForPath(dbPath);

  const getLocalCreateSql = async (table: string): Promise<string | null> => {
    const rows = await local.all(
      `SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?`,
      [table]
    );
    const sql = rows[0]?.sql;
    return typeof sql === "string" ? sql : null;
  };

  try {
    const localTables = await listTablesVia((sql) => local.all(sql));
    const tables = orderTablesForSync([...new Set([...localTables, ...expectedTables])]);

    for (const table of tables) {
      let localInfo: RowRecord[];
      try {
        localInfo = await local.all(`PRAGMA table_info(${quoteIdent(table)})`);
      } catch {
        localInfo = [];
      }
      if (localInfo.length === 0) continue;

      const columns = localInfo.map((row) => String(row.name));
      const keyColumns = localInfo
        .filter((row) => Number(row.pk) > 0)
        .sort((a, b) => Number(a.pk) - Number(b.pk))
        .map((row) => String(row.name));
      if (keyColumns.length === 0) continue;

      const isScopedMemories = table === "memories" && shardTag !== null;
      let remoteRows: RowRecord[] = [];
      let remoteHasTable = true;
      try {
        const res = isScopedMemories
          ? await remote.execute({
              sql: `SELECT * FROM ${quoteIdent(table)} WHERE "container_tag" = ?`,
              args: [shardTag],
            })
          : await remote.execute(`SELECT * FROM ${quoteIdent(table)}`);
        remoteRows = libsqlRows(res);
      } catch {
        remoteHasTable = false;
      }

      if (!remoteHasTable) {
        const createSql = await getLocalCreateSql(table);
        if (createSql) {
          await remote.execute(toCreateTableIfNotExists(createSql));
          if (table === "memories") {
            await remote.execute(
              `CREATE INDEX IF NOT EXISTS idx_memories_container_tag ON "memories" ("container_tag")`
            );
          }
          remoteRows = [];
        }
      }

      const localRows = await local.all(`SELECT * FROM ${quoteIdent(table)}`);
      const upsertSql = `INSERT OR REPLACE INTO ${quoteIdent(table)} (${columns
        .map(quoteIdent)
        .join(", ")}) VALUES (${columns.map(() => "?").join(", ")})`;

      const remoteBatch: InStatement[] = [];
      const localPulls: RowRecord[] = [];

      const localMap = new Map(localRows.map((row) => [rowKey(row, keyColumns), row]));
      const remoteMap = new Map(remoteRows.map((row) => [rowKey(row, keyColumns), row]));
      const keys = new Set([...localMap.keys(), ...remoteMap.keys()]);

      for (const key of keys) {
        const localRow = localMap.get(key);
        const remoteRow = remoteMap.get(key);
        if (localRow && !remoteRow) {
          remoteBatch.push({
            sql: upsertSql,
            args: columns.map((column) => toRemoteValue(localRow[column])),
          });
          continue;
        }
        if (!localRow && remoteRow) {
          localPulls.push(remoteRow);
          continue;
        }
        if (!localRow || !remoteRow) continue;

        const localSignature = columns.map((column) => valueKey(localRow[column])).join("\u0000");
        const remoteSignature = columns.map((column) => valueKey(remoteRow[column])).join("\u0000");
        if (localSignature === remoteSignature) continue;

        const winner = pickWinnerRow(table, columns, localRow, remoteRow, allowLocalWinsOnTie);
        if (winner === "remote") {
          localPulls.push(remoteRow);
        } else if (winner === "local") {
          remoteBatch.push({
            sql: upsertSql,
            args: columns.map((column) => toRemoteValue(localRow[column])),
          });
        } else {
          throw new Error(
            `Turso sync reconcile cannot merge ${table} in ${dbPath}: key ${key} differs and ` +
              `the table has no updated_at column. Resolve the conflict manually.`
          );
        }
      }

      await flushRemoteBatch(remote, remoteBatch);

      for (const row of localPulls) {
        await local.run(
          upsertSql,
          columns.map((column) => toLocalValue(row[column]))
        );
      }
    }

    return await tursoTableCounts(local);
  } finally {
    try {
      await local.close();
    } catch {
      // ignore close failures during sync
    }
    remote.close();
  }
}

function makeRoundDeps(lease: SyncLeaderLease, settings: TursoSyncSettings): SyncRoundDeps {
  const closeHandle = (dbPath: string) => tursoConnectionManager.closeConnection(dbPath);
  return {
    storagePath: CONFIG.storagePath,
    settings,
    leader: lease,
    closeHandle,
    buildClientConfig: (dbPath) =>
      buildLibsqlClientConfig({
        dbPath,
        encryption: resolveDatabaseEncryption(),
        // No automatic interval: rounds are driven by the coordinator.
        sync: { url: settings.url, authToken: settings.authToken },
      }),
    createClient,
    syncFile: async (dbPath) => {
      await syncFileViaSql({
        dbPath,
        settings,
        closeHandle,
        allowLocalWinsOnTie: true,
      });
    },
    fileTimeoutMs: SYNC_ROUND_FILE_TIMEOUT_MS,
    logger: log,
  };
}

async function executeRound(options: SyncRoundOptions = {}): Promise<SyncRoundResult | null> {
  const lease = state.leadership;
  const settings = state.settings;
  if (!lease || !settings || getTursoSyncRole() !== "leader") return null;
  const result = await runSyncRound(makeRoundDeps(lease, settings), options);
  if (result.aborted) {
    // Any failed round means this process should back off to follower: the
    // operation lock is held by another owner (possible split-brain) or this
    // lease is gone. A migration holding the lock also lands here; the next
    // election re-elects as soon as it clears.
    demoteToFollower(result.abortReason ?? "round-aborted");
    return result;
  }
  state.lastRoundAt = Date.now();
  return result;
}

async function runRoundSafely(options: SyncRoundOptions = {}): Promise<SyncRoundResult | null> {
  if (state.inFlight) return state.inFlight;
  const promise = executeRound(options).finally(() => {
    if (state.inFlight === promise) state.inFlight = null;
  });
  state.inFlight = promise;
  return promise;
}

function scheduleRound(delayMs: number): void {
  clearTimer(state.roundTimer);
  if (!state.started || state.suspended) return;
  const settings = state.settings;
  if (!settings) return;
  state.roundTimer = setTimeout(
    () => {
      state.roundTimer = null;
      void runRoundSafely().finally(() => {
        if (
          state.started &&
          !state.suspended &&
          getTursoSyncRole() === "leader" &&
          state.leadership
        ) {
          scheduleRound(syncIntervalMs(settings));
        }
      });
    },
    Math.max(0, delayMs)
  );
  state.roundTimer.unref?.();
}

function scheduleElection(delayMs?: number): void {
  clearTimer(state.electionTimer);
  if (!state.started || state.suspended) return;
  const jitter = Math.random() * SYNC_ELECTION_JITTER_MS;
  state.electionTimer = setTimeout(
    () => {
      state.electionTimer = null;
      if (!state.started || state.suspended) return;
      void attemptLeadership().finally(() => {
        if (state.started && !state.suspended && getTursoSyncRole() !== "leader") {
          scheduleElection();
        }
      });
    },
    Math.max(0, delayMs ?? SYNC_ELECTION_CHECK_MS + jitter)
  );
  state.electionTimer.unref?.();
}

function startLeaderHeartbeat(): void {
  clearIntervalTimer(state.heartbeatTimer);
  state.heartbeatTimer = setInterval(() => {
    const lease = state.leadership;
    if (!lease) return;
    try {
      lease.heartbeat();
    } catch (error) {
      log("Turso sync leader lease heartbeat failed; demoting to follower", {
        error: String(error),
      });
      demoteToFollower("heartbeat-lost");
    }
  }, LEADER_HEARTBEAT_MS);
  state.heartbeatTimer.unref?.();
}

function demoteToFollower(reason: string): void {
  if (getTursoSyncRole() === "follower") return;
  const lease = state.leadership;
  state.leadership = null;
  releaseSyncLeadershipSync(lease);
  clearTimer(state.roundTimer);
  state.roundTimer = null;
  clearIntervalTimer(state.heartbeatTimer);
  state.heartbeatTimer = null;
  clearTimer(state.debounceTimer);
  state.debounceTimer = null;
  setTursoSyncRole("follower");
  log("Turso sync leadership released; this process is now a follower", { reason });
  scheduleElection();
}

async function runBootstrap(settings: TursoSyncSettings): Promise<SyncBootstrapResult> {
  const release = acquireTursoOperationLock("turso-sync-bootstrap");
  try {
    const result = await runSyncBootstrap({
      storagePath: CONFIG.storagePath,
      ops: createBootstrapOps(CONFIG.storagePath, settings),
      heartbeat: release.heartbeat,
      isCancelled: () => !state.started || state.suspended,
    });
    clearBootstrapAbortedMarker(CONFIG.storagePath);
    return result;
  } finally {
    release();
  }
}

async function attemptLeadership(): Promise<void> {
  const settings = state.settings;
  if (!settings || !state.started || state.suspended) return;
  if (getTursoSyncRole() === "leader") return;

  const lease = acquireSyncLeadership(CONFIG.storagePath);
  if (!lease) {
    setTursoSyncRole("follower");
    return;
  }

  state.leadership = lease;
  setTursoSyncRole("leader");
  startLeaderHeartbeat();
  log("Turso Cloud sync leader elected", { pid: process.pid });

  if (isBootstrapComplete(CONFIG.storagePath)) {
    scheduleRound(syncIntervalMs(settings));
    return;
  }

  try {
    const result = await runBootstrap(settings);
    log("Turso Cloud sync bootstrap finished", {
      status: result.status,
      files: result.files,
      seeded: result.seeded.length,
    });
  } catch (error) {
    // If another operation (or a surviving leader) owns the shared lock, back
    // off to follower instead of suspending: split-brain is bounded to a
    // skipped round/lease, and the next election can heal it.
    if (isTursoLockOwnershipLostError(error)) {
      demoteToFollower("bootstrap-ownership-lost");
      return;
    }
    const message = error instanceof Error ? error.message : String(error);
    if (/migration is in progress|writes are temporarily blocked/i.test(message)) {
      demoteToFollower("bootstrap-lock-contention");
      return;
    }
    // A bootstrap abort must not take local storage down. Suspend sync for this
    // process (the error carries rollback instructions) and stay local-only.
    state.suspended = true;
    clearTimer(state.roundTimer);
    state.roundTimer = null;
    clearIntervalTimer(state.heartbeatTimer);
    state.heartbeatTimer = null;
    const failedLease = state.leadership;
    state.leadership = null;
    releaseSyncLeadershipSync(failedLease);
    setTursoSyncRole("suspended");
    log("Turso Cloud sync bootstrap aborted; sync suspended for this process", {
      error: error instanceof Error ? error.message : String(error),
      hint: "Local storage is unaffected. The aborted marker under <storagePath>/sync/ has details.",
    });
    return;
  }

  if (!state.started || state.suspended) return;
  scheduleRound(syncIntervalMs(settings));
}

/** Start sync if configured. Idempotent; no-op (and stops) when disabled. */
export async function startTursoSync(): Promise<void> {
  const settings = resolveTursoSyncSettings();
  if (!settings) {
    await stopTursoSync();
    return;
  }

  if (
    state.started &&
    state.settings &&
    state.settings.url === settings.url &&
    state.settings.authToken === settings.authToken &&
    state.settings.intervalMs === settings.intervalMs
  ) {
    return;
  }

  if (state.started) await stopTursoSync();

  if (!claimProcessSyncOwner(CONFIG.storagePath)) {
    return;
  }

  state.started = true;
  state.suspended = false;
  state.settings = settings;
  ensureSyncStateDir();
  if (!state.observerInstalled) {
    tursoConnectionManager.setWriteObserver(() => requestTursoSyncAfterWrite());
    state.observerInstalled = true;
  }
  await attemptLeadership();
  if (state.started && !state.suspended && getTursoSyncRole() !== "leader") {
    scheduleElection();
  }
}

/**
 * Stop timers, wait out an in-flight round, make one bounded final push when
 * this process is the leader, then release the lease. Never throws.
 */
export async function stopTursoSync(): Promise<void> {
  if (!state.started && !state.leadership && !state.observerInstalled) {
    resetTursoSyncRole();
    return;
  }

  const wasLeader = getTursoSyncRole() === "leader" && state.leadership !== null;
  state.started = false;
  clearTimer(state.roundTimer);
  state.roundTimer = null;
  clearTimer(state.electionTimer);
  state.electionTimer = null;
  clearIntervalTimer(state.heartbeatTimer);
  state.heartbeatTimer = null;
  clearTimer(state.debounceTimer);
  state.debounceTimer = null;

  if (state.inFlight) {
    try {
      await state.inFlight;
    } catch {
      // best-effort: shutdown continues below
    }
    state.inFlight = null;
  }

  if (wasLeader && state.leadership) {
    try {
      // Bounded final push: no checkpointing, and unpushed frames are healed by
      // the next leader if the budget is missed.
      await executeRound({
        deadlineAt: Date.now() + FINAL_PUSH_BUDGET_MS,
        bumpGeneration: false,
      });
    } catch (error) {
      safeLog("Turso sync final push failed during shutdown", { error: String(error) });
    }
  }

  releaseSyncLeadershipSync(state.leadership);
  state.leadership = null;
  state.settings = null;
  state.suspended = false;
  if (state.observerInstalled) {
    tursoConnectionManager.setWriteObserver(null);
    state.observerInstalled = false;
  }
  resetTursoSyncRole();
  releaseProcessSyncOwner();
}

/**
 * Synchronous exit path: release the lease only. Never sync or touch the
 * network from an `exit` handler.
 */
export function releaseTursoSyncLeadershipSync(): void {
  clearTimer(state.roundTimer);
  state.roundTimer = null;
  clearTimer(state.electionTimer);
  state.electionTimer = null;
  clearIntervalTimer(state.heartbeatTimer);
  state.heartbeatTimer = null;
  clearTimer(state.debounceTimer);
  state.debounceTimer = null;
  releaseSyncLeadershipSync(state.leadership);
  state.leadership = null;
  resetTursoSyncRole();
  releaseProcessSyncOwner();
}

/**
 * Leader-only, best-effort sync after a local write. Debounced and throttled:
 * never blocks the write, never runs on a follower, never overlaps a round.
 */
export function requestTursoSyncAfterWrite(): void {
  if (!state.started || state.suspended || getTursoSyncRole() !== "leader") return;
  if (!state.leadership || !isBootstrapComplete(CONFIG.storagePath)) return;
  if (state.debounceTimer || state.inFlight) return;

  const elapsed = Date.now() - state.lastRoundAt;
  const delay = Math.max(
    SYNC_AFTER_WRITE_DEBOUNCE_MS,
    elapsed < SYNC_MIN_ROUND_SPACING_MS ? SYNC_MIN_ROUND_SPACING_MS - elapsed : 0
  );
  state.debounceTimer = setTimeout(() => {
    state.debounceTimer = null;
    if (!state.started || state.suspended || getTursoSyncRole() !== "leader") return;
    void runRoundSafely();
  }, delay);
  state.debounceTimer.unref?.();
}

/** Test/diagnostic helper: run one round now when this process is leader. */
export function runTursoSyncRoundNow(
  options: SyncRoundOptions = {}
): Promise<SyncRoundResult | null> {
  return runRoundSafely(options);
}

/** Test/diagnostic helpers. */
export function isTursoSyncStarted(): boolean {
  return state.started;
}

export function readTursoSyncState(): {
  role: string;
  started: boolean;
  suspended: boolean;
  lastRoundAt: number;
  round: ReturnType<typeof readSyncRoundState>;
} {
  return {
    role: getTursoSyncRole(),
    started: state.started,
    suspended: state.suspended,
    lastRoundAt: state.lastRoundAt,
    round: readSyncRoundState(CONFIG.storagePath),
  };
}

/** Current generation, exposed for diagnostics/tests. */
export function currentSyncGeneration(): number {
  return readSyncGeneration(CONFIG.storagePath);
}

/** Reset all process-local sync state (tests). */
export async function resetTursoSyncForTests(): Promise<void> {
  await stopTursoSync();
  state.started = false;
  state.suspended = false;
  state.settings = null;
  state.leadership = null;
  state.inFlight = null;
  state.lastRoundAt = 0;
  resetTursoSyncRole();
}

// Ensure the sync state directory exists once sync is enabled (leader or not),
// so marker writes and round.json never race a missing parent.
export function ensureSyncStateDir(): void {
  mkdirSync(dirname(bootstrapCompleteMarkerPath(CONFIG.storagePath)), { recursive: true });
}
