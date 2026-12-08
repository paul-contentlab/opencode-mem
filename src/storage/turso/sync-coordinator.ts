import {
  createClient,
  type Client,
  type Config,
  type InValue,
  type ResultSet as LibsqlResultSet,
} from "@libsql/client";
import { connect } from "@tursodatabase/database";
import { existsSync, mkdirSync, statSync } from "node:fs";
import { dirname } from "node:path";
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
import { LibsqlDb } from "./libsql-db.js";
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
const SYNC_BOOTSTRAP_TIMEOUT_MS = 60_000;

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

function valueKey(value: unknown): string {
  if (value === null || value === undefined) return "null";
  if (typeof value === "bigint") return `bigint:${value.toString()}`;
  if (value instanceof Uint8Array) return `u8:${Buffer.from(value).toString("base64")}`;
  if (value instanceof ArrayBuffer) {
    return `ab:${Buffer.from(new Uint8Array(value)).toString("base64")}`;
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
    `SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name`
  );
  return rows.map((row) => String(row.name));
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

function libsqlFileConfig(dbPath: string): Config {
  const encryption = resolveDatabaseEncryption();
  const config: Config = { url: `file:${dbPath}`, concurrency: 1 };
  if (encryption?.hexkey) config.encryptionKey = encryption.hexkey;
  return config;
}

async function openTursoHandle(dbPath: string): Promise<TursoDb> {
  const encryption = resolveDatabaseEncryption();
  return new TursoDb(await connect(dbPath, buildConnectOptions(encryption)));
}

async function tursoTableCounts(db: TursoDb): Promise<TableCounts> {
  const tables = await listTablesVia((sql) => db.all(sql));
  return countsVia((sql) => db.all(sql), tables);
}

async function libsqlFileCounts(dbPath: string): Promise<TableCounts> {
  const client = createClient(libsqlFileConfig(dbPath));
  try {
    const tables = await listTablesVia(async (sql) => libsqlRows(await client.execute(sql)));
    return countsVia(async (sql) => libsqlRows(await client.execute(sql)), tables);
  } finally {
    client.close();
  }
}

function remoteClient(settings: TursoSyncSettings): Client {
  return createClient({ url: settings.url, authToken: settings.authToken });
}

async function remoteCountsFor(
  settings: TursoSyncSettings,
  tables: string[]
): Promise<TableCounts> {
  const client = remoteClient(settings);
  try {
    return await countsVia(async (sql) => libsqlRows(await client.execute(sql)), tables);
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
      const tables = Object.keys(expected);
      const actual = await libsqlFileCounts(backupPath);
      for (const table of tables) {
        if (Number(actual[table] ?? 0) !== Number(expected[table] ?? 0)) {
          throw new Error(
            `Turso sync backup verification failed for ${backupPath}: ` +
              `${table} has ${actual[table] ?? 0} rows, expected ${expected[table] ?? 0}`
          );
        }
      }
    },

    async smokeTest(dbPath, expected) {
      const client = createClient(libsqlFileConfig(dbPath));
      try {
        await client.execute("SELECT 1");
        const tables = Object.keys(expected);
        const actual = await countsVia(
          async (sql) => libsqlRows(await client.execute(sql)),
          tables
        );
        for (const table of tables) {
          if (Number(actual[table] ?? 0) !== Number(expected[table] ?? 0)) {
            throw new Error(
              `Turso sync libsql smoke test failed for ${dbPath}: ` +
                `${table} has ${actual[table] ?? 0} rows, expected ${expected[table] ?? 0}`
            );
          }
        }
      } finally {
        client.close();
      }
    },

    readRemoteCounts(dbPath, tables) {
      return remoteCountsFor(settings, tables);
    },

    async bootstrapSync(dbPath) {
      await closeHandle(dbPath);
      const config = buildLibsqlClientConfig({
        dbPath,
        encryption: resolveDatabaseEncryption(),
        // No automatic interval: the leader drives every round explicitly.
        sync: { url: settings.url, authToken: settings.authToken },
      });
      const db = new LibsqlDb(createClient(config), {
        syncOnClose: false,
        checkpointOnClose: false,
        syncTimeoutMs: SYNC_BOOTSTRAP_TIMEOUT_MS,
      });
      try {
        await db.execute("PRAGMA wal_autocheckpoint = 0");
        await db.sync({ timeoutMs: SYNC_BOOTSTRAP_TIMEOUT_MS });
        return await countsVia((sql) => db.all(sql), await listTablesVia((sql) => db.all(sql)));
      } finally {
        await db.close();
      }
    },

    async reconcileDiverged(dbPath, remoteBefore) {
      return reconcileDivergedFile({
        dbPath,
        settings,
        expectedTables: Object.keys(remoteBefore),
        closeHandle,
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

interface ReconcileParams {
  dbPath: string;
  settings: TursoSyncSettings;
  expectedTables: string[];
  closeHandle: (dbPath: string) => Promise<void>;
}

/**
 * Last-writer-wins reconcile for a re-enabled store whose cloud database is
 * already non-empty and has no seed marker (section 4).
 *
 * Tables keyed by `id` (or any PK) compare `updated_at`; newer wins, local-only
 * rows push, remote-only rows pull. Tables without `updated_at` can be unioned
 * by primary key, but a same-key/different-row conflict aborts instead of
 * guessing — losing a row is worse than asking for a manual resolve.
 */
async function reconcileDivergedFile(params: ReconcileParams): Promise<TableCounts> {
  const { dbPath, settings, expectedTables, closeHandle } = params;
  await closeHandle(dbPath);
  const local = await openTursoHandle(dbPath);
  const remote = remoteClient(settings);

  const getCreateSql = async (
    exec: (sql: string, args?: string[]) => Promise<RowRecord[]>,
    table: string
  ): Promise<string | null> => {
    const rows = await exec(`SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?`, [
      table,
    ]);
    const sql = rows[0]?.sql;
    return typeof sql === "string" ? sql : null;
  };

  try {
    const localTables = await listTablesVia((sql) => local.all(sql));
    let remoteTables: string[] = [];
    try {
      remoteTables = await listTablesVia(async (sql) => libsqlRows(await remote.execute(sql)));
    } catch {
      remoteTables = [];
    }
    const tables = [...new Set([...localTables, ...remoteTables, ...expectedTables])];

    for (const table of tables) {
      let localInfo: RowRecord[];
      try {
        localInfo = await local.all(`PRAGMA table_info(${quoteIdent(table)})`);
      } catch {
        localInfo = [];
      }
      if (localInfo.length === 0) {
        const createSql = await getCreateSql(
          async (sql, args) => libsqlRows(await remote.execute({ sql, args })),
          table
        );
        if (!createSql) continue;
        await local.execute(String(createSql));
        localInfo = await local.all(`PRAGMA table_info(${quoteIdent(table)})`);
      }

      const columns = localInfo.map((row) => String(row.name));
      const keyColumns = localInfo
        .filter((row) => Number(row.pk) > 0)
        .sort((a, b) => Number(a.pk) - Number(b.pk))
        .map((row) => String(row.name));
      const hasUpdatedAt = columns.includes("updated_at");

      let remoteRows: RowRecord[] = [];
      let remoteHasTable = true;
      try {
        remoteRows = libsqlRows(await remote.execute(`SELECT * FROM ${quoteIdent(table)}`));
      } catch {
        remoteHasTable = false;
      }
      if (!remoteHasTable) {
        const createSql = await getCreateSql(
          (sql, args) => (args ? local.all(sql, args) : local.all(sql)),
          table
        );
        if (createSql) {
          await remote.execute(String(createSql));
          remoteRows = [];
        }
      }
      const localRows = await local.all(`SELECT * FROM ${quoteIdent(table)}`);
      if (keyColumns.length === 0) {
        if (localRows.length !== remoteRows.length) {
          throw new Error(
            `Turso sync reconcile cannot merge ${table} in ${dbPath}: no primary key and ` +
              `row counts differ (local ${localRows.length}, remote ${remoteRows.length}).`
          );
        }
        continue;
      }

      const insertLocal = async (row: RowRecord) => {
        const values = columns.map((column) => (row[column] ?? null) as SqlValue);
        await local.run(
          `INSERT OR REPLACE INTO ${quoteIdent(table)} (${columns
            .map(quoteIdent)
            .join(", ")}) VALUES (${columns.map(() => "?").join(", ")})`,
          values
        );
      };
      const insertRemote = async (row: RowRecord) => {
        const values = columns.map((column) => (row[column] ?? null) as InValue);
        await remote.execute({
          sql: `INSERT OR REPLACE INTO ${quoteIdent(table)} (${columns
            .map(quoteIdent)
            .join(", ")}) VALUES (${columns.map(() => "?").join(", ")})`,
          args: values,
        });
      };

      const localMap = new Map(localRows.map((row) => [rowKey(row, keyColumns), row]));
      const remoteMap = new Map(remoteRows.map((row) => [rowKey(row, keyColumns), row]));
      const keys = new Set([...localMap.keys(), ...remoteMap.keys()]);

      for (const key of keys) {
        const localRow = localMap.get(key);
        const remoteRow = remoteMap.get(key);
        if (localRow && !remoteRow) {
          await insertRemote(localRow);
          continue;
        }
        if (!localRow && remoteRow) {
          await insertLocal(remoteRow);
          continue;
        }
        if (!localRow || !remoteRow) continue;

        if (hasUpdatedAt) {
          const localUpdated = Number(localRow.updated_at ?? 0);
          const remoteUpdated = Number(remoteRow.updated_at ?? 0);
          if (remoteUpdated > localUpdated) {
            await insertLocal(remoteRow);
          } else if (localUpdated > remoteUpdated) {
            await insertRemote(localRow);
          }
          continue;
        }

        const localSignature = columns.map((column) => valueKey(localRow[column])).join("\u0000");
        const remoteSignature = columns.map((column) => valueKey(remoteRow[column])).join("\u0000");
        if (localSignature !== remoteSignature) {
          throw new Error(
            `Turso sync reconcile cannot merge ${table} in ${dbPath}: key ${key} differs and ` +
              `the table has no updated_at column. Resolve the conflict manually.`
          );
        }
      }
    }

    return await tursoTableCounts(local);
  } finally {
    try {
      await local.close();
    } catch {
      // ignore close failures during reconcile
    }
    remote.close();
  }
}

function makeRoundDeps(lease: SyncLeaderLease, settings: TursoSyncSettings): SyncRoundDeps {
  return {
    storagePath: CONFIG.storagePath,
    settings,
    leader: lease,
    closeHandle: (dbPath) => tursoConnectionManager.closeConnection(dbPath),
    buildClientConfig: (dbPath) =>
      buildLibsqlClientConfig({
        dbPath,
        encryption: resolveDatabaseEncryption(),
        // No automatic interval: rounds are driven by the coordinator.
        sync: { url: settings.url, authToken: settings.authToken },
      }),
    createClient,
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
