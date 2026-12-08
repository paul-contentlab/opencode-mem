import {
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  statSync,
  writeFileSync,
  rmSync,
} from "node:fs";
import { basename, dirname, join } from "node:path";
import { log } from "../../shared/logger.js";
import {
  copySqliteDatabase,
  removeSqliteDatabase,
  renameSqliteDatabase,
  withSqliteFileLockRetry,
} from "./sqlite-handle-release.js";
import { syncStateDir } from "./sync-leader.js";

/**
 * First-enable bootstrap for Turso Cloud embedded-replica sync.
 *
 * Branch: **no format migration**. `@libsql/client` opens existing
 * `@tursodatabase/database` files directly, so first-enable is
 * backup → verify → smoke test → guarded bootstrap sync → per-file marker.
 *
 * The orchestrator below is pure with respect to storage: all IO is injected
 * through `SyncBootstrapOps`, which keeps the safety sequence testable with a
 * fake client and no network. Production wiring lives in `sync-coordinator.ts`.
 */

export type TableCounts = Record<string, number>;

export interface SyncBootstrapOps {
  /** Files present at bootstrap time, already in traverse order. */
  candidateDbs(): string[];
  /** Checkpoint (if `-wal` is non-empty), snapshot counts, copy to `.bak`. */
  prepareBackup(dbPath: string): Promise<{ backupPath: string; counts: TableCounts }>;
  /** Open the `.bak` with libsql and compare table counts to `expected`. */
  verifyBackup(backupPath: string, expected: TableCounts): Promise<void>;
  /** Open the original with libsql, `SELECT 1`, compare table counts. */
  smokeTest(dbPath: string, expected: TableCounts): Promise<void>;
  /** Remote row counts for the local table set (0 when a table is absent). */
  readRemoteCounts(dbPath: string, tables: string[]): Promise<TableCounts>;
  /** First `sync()` for a file; returns post-sync local counts. */
  bootstrapSync(dbPath: string): Promise<TableCounts>;
  /** Re-enabled with a non-empty cloud and no seed marker: LWW reconcile. */
  reconcileDiverged?(dbPath: string, remoteCounts: TableCounts): Promise<TableCounts>;
  /** Restore `<dbPath>` from its newest backup (copy→remove→rename). */
  restoreBackup(dbPath: string, backupPath: string): Promise<void>;
  /** Keep the two newest `.pre-sync-*.bak` files for this database. */
  retainBackups(dbPath: string): Promise<void>;
}

export class SyncBootstrapAbortedError extends Error {
  override name = "SyncBootstrapAbortedError";
  constructor(
    message: string,
    readonly dbPath: string,
    readonly backupPath?: string,
    readonly rolledBack?: boolean
  ) {
    super(message);
  }
}

export function seededMarkerDir(storagePath: string): string {
  return join(syncStateDir(storagePath), "seeded");
}

export function seededMarkerPath(storagePath: string, dbPath: string): string {
  return join(seededMarkerDir(storagePath), `${basename(dbPath)}.json`);
}

export function bootstrapCompleteMarkerPath(storagePath: string): string {
  return join(syncStateDir(storagePath), "bootstrap-complete.json");
}

export function bootstrapAbortedMarkerPath(storagePath: string): string {
  return join(syncStateDir(storagePath), "bootstrap-aborted.json");
}

export interface SeededMarker {
  file: string;
  counts: TableCounts;
  seededAt: string;
}

export function readSeededMarker(storagePath: string, dbPath: string): SeededMarker | null {
  try {
    const parsed = JSON.parse(readFileSync(seededMarkerPath(storagePath, dbPath), "utf-8")) as {
      file?: unknown;
      counts?: unknown;
      seededAt?: unknown;
    };
    return {
      file: typeof parsed.file === "string" ? parsed.file : dbPath,
      counts:
        parsed.counts && typeof parsed.counts === "object" ? (parsed.counts as TableCounts) : {},
      seededAt: typeof parsed.seededAt === "string" ? parsed.seededAt : "",
    };
  } catch {
    return null;
  }
}

export function isBootstrapComplete(storagePath: string): boolean {
  return existsSync(bootstrapCompleteMarkerPath(storagePath));
}

function writeJson(path: string, value: unknown): void {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, JSON.stringify(value, null, 2));
}

function countValue(counts: TableCounts, table: string): number {
  return Number(counts[table] ?? 0);
}

function droppedTables(before: TableCounts, after: TableCounts): string[] {
  return Object.keys(before).filter(
    (table) => countValue(after, table) < countValue(before, table)
  );
}

function remoteShortTables(post: TableCounts, remote: TableCounts): string[] {
  return Object.keys(post).filter((table) => countValue(remote, table) < countValue(post, table));
}

function totalRows(counts: TableCounts): number {
  return Object.values(counts).reduce((sum, value) => sum + Number(value || 0), 0);
}

function rollbackInstructions(dbPath: string, backupPath: string): string {
  return (
    `Restore manually if needed: stop all OpenCode sessions, then replace ${dbPath} ` +
    `(and its -wal/-shm/-tshm sidecars) with ${backupPath}. ` +
    `Alternatively keep tursoSyncUrl unset to stay local-only; the original files were backed up.`
  );
}

export interface RunSyncBootstrapContext {
  storagePath: string;
  ops: SyncBootstrapOps;
  heartbeat?: () => void;
  now?: () => Date;
  logger?: typeof log;
  /** Cooperative cancellation (shutdown / lost lease). */
  isCancelled?: () => boolean;
}

export interface SyncBootstrapResult {
  status: "complete" | "already-complete";
  files: number;
  seeded: string[];
}

/**
 * Execute the section-2 bootstrap sequence exactly, per file:
 * backup → verify backup → libsql smoke test → guarded bootstrap sync → marker,
 * with a global marker after the last file. Idempotent and crash-resumable:
 * marked files are skipped, unmarked files are retried, and nothing is deleted
 * so re-running is safe.
 */
export async function runSyncBootstrap(
  context: RunSyncBootstrapContext
): Promise<SyncBootstrapResult> {
  const logger = context.logger ?? log;
  const now = context.now ?? (() => new Date());
  const { storagePath, ops } = context;
  const heartbeat = context.heartbeat ?? (() => {});

  if (isBootstrapComplete(storagePath)) {
    return { status: "already-complete", files: 0, seeded: [] };
  }

  mkdirSync(seededMarkerDir(storagePath), { recursive: true });

  const candidates = ops.candidateDbs();
  const seeded: string[] = [];
  let processed = 0;

  for (const dbPath of candidates) {
    if (context.isCancelled?.()) {
      throw new SyncBootstrapAbortedError(
        "Turso sync bootstrap cancelled before completion; re-run startup to resume (marked files are skipped).",
        dbPath
      );
    }
    if (readSeededMarker(storagePath, dbPath)) {
      logger("Turso sync bootstrap skipping an already-seeded database", { path: dbPath });
      continue;
    }

    processed += 1;
    const { backupPath, counts } = await ops.prepareBackup(dbPath);
    heartbeat();

    await ops.verifyBackup(backupPath, counts);
    heartbeat();

    await ops.smokeTest(dbPath, counts);
    heartbeat();

    const remoteBefore = await ops.readRemoteCounts(dbPath, Object.keys(counts));
    heartbeat();

    let postCounts: TableCounts = {};
    const abort = async (message: string, _cause?: unknown): Promise<never> => {
      let rolledBack = false;
      try {
        await ops.restoreBackup(dbPath, backupPath);
        rolledBack = true;
      } catch (rollbackError) {
        logger("Turso sync bootstrap rollback failed", {
          path: dbPath,
          backupPath,
          error: String(rollbackError),
        });
      }
      writeJson(bootstrapAbortedMarkerPath(storagePath), {
        file: dbPath,
        backupPath,
        abortedAt: now().toISOString(),
        rolledBack,
        reason: message,
      });
      throw new SyncBootstrapAbortedError(
        `${message} ${rollbackInstructions(dbPath, backupPath)}`,
        dbPath,
        backupPath,
        rolledBack
      );
    };

    try {
      if (totalRows(remoteBefore) === 0) {
        // Empty remote: the first sync should be push-dominant. Guard against
        // the destructive outcome (an empty remote snapshot pulled over local).
        postCounts = await ops.bootstrapSync(dbPath);
        heartbeat();

        const dropped = droppedTables(counts, postCounts);
        if (dropped.length > 0) {
          await abort(
            `Turso sync bootstrap refused to continue for ${dbPath}: local row counts dropped ` +
              `after the first sync (${dropped.join(", ")}), which means an empty remote ` +
              `snapshot overwrote local data.`
          );
        }

        const remoteAfter = await ops.readRemoteCounts(dbPath, Object.keys(postCounts));
        heartbeat();
        const missingRemote = remoteShortTables(postCounts, remoteAfter);
        if (missingRemote.length > 0) {
          await abort(
            `Turso sync bootstrap could not confirm the push for ${dbPath}: remote counts are ` +
              `still short for ${missingRemote.join(", ")}.`
          );
        }
      } else {
        // Diverged re-enable: never blind-sync a non-empty cloud over local data.
        const reconcile = ops.reconcileDiverged;
        if (!reconcile) {
          await abort(
            `Turso sync bootstrap found a non-empty Turso Cloud database for ${dbPath} with no ` +
              `seed marker, and no reconciler is configured. Refusing to overwrite either side.`
          );
          throw new Error("unreachable: abort() completed without throwing");
        }
        postCounts = await reconcile(dbPath, remoteBefore);
        heartbeat();
      }
    } catch (error) {
      if (error instanceof SyncBootstrapAbortedError) throw error;
      await abort(
        `Turso sync bootstrap failed for ${dbPath}: ${
          error instanceof Error ? error.message : String(error)
        }`,
        error
      );
    }

    writeJson(seededMarkerPath(storagePath, dbPath), {
      file: dbPath,
      counts: postCounts,
      seededAt: now().toISOString(),
    } satisfies SeededMarker);
    seeded.push(dbPath);
    await ops.retainBackups(dbPath);
    heartbeat();
  }

  writeJson(bootstrapCompleteMarkerPath(storagePath), {
    completedAt: now().toISOString(),
    seeded,
  });
  logger("Turso sync first-enable bootstrap complete", {
    files: processed,
    seeded: seeded.length,
  });
  return { status: "complete", files: processed, seeded };
}

/**
 * Restore `dbPath` from `backupPath` under the file-lock retry helper. The
 * backup predates any sync write; swapping it back returns the store to its
 * exact pre-enable state. Callers that are not already inside a bootstrap
 * should hold `acquireTursoOperationLock("turso-sync-rollback")`.
 */
export async function restoreSyncBackup(dbPath: string, backupPath: string): Promise<void> {
  if (!existsSync(backupPath)) {
    throw new Error(`Cannot restore ${dbPath}: backup ${backupPath} is missing`);
  }
  const temp = `${dbPath}.restore-${process.pid}-${Date.now()}.tmp`;
  await withSqliteFileLockRetry(() => {
    copySqliteDatabase(backupPath, temp);
    removeSqliteDatabase(dbPath);
    renameSqliteDatabase(temp, dbPath);
  });
}

/** Keep the two newest `.pre-sync-*.bak` backups for a database. */
export function retainSyncBackups(dbPath: string, keep = 2): void {
  const dir = dirname(dbPath);
  const prefix = `${basename(dbPath)}.pre-sync-`;
  let entries: string[];
  try {
    entries = readdirSync(dir).filter(
      (name) => name.startsWith(prefix) && name.endsWith(".bak") && !name.includes(".tmp")
    );
  } catch {
    return;
  }
  const sorted = entries
    .map((name) => {
      const path = join(dir, name);
      let mtime = 0;
      try {
        mtime = statSync(path).mtimeMs;
      } catch {
        // ignore: a vanished file needs no retention decision
      }
      return { path, mtime, name };
    })
    .sort((a, b) => b.mtime - a.mtime || b.name.localeCompare(a.name));

  for (const stale of sorted.slice(keep)) {
    try {
      removeSqliteDatabase(stale.path);
    } catch {
      // Retention is best-effort; never fail a completed bootstrap over it.
    }
  }
}

/** Remove the abort marker after a successful re-run (diagnostics only). */
export function clearBootstrapAbortedMarker(storagePath: string): void {
  try {
    rmSync(bootstrapAbortedMarkerPath(storagePath), { force: true });
  } catch {
    // ignore
  }
}
