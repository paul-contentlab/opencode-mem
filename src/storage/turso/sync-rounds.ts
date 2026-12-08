import type { Client, Config } from "@libsql/client";
import { existsSync, readdirSync } from "node:fs";
import { basename, join, relative, sep } from "node:path";
import { LibsqlDb } from "./libsql-db.js";
import { log } from "../../shared/logger.js";
import { acquireTursoOperationLock, isTursoLockOwnershipLostError } from "./operation-lock.js";
import { bumpSyncGeneration, type SyncLeaderLease, type SyncRoundState } from "./sync-leader.js";
import type { TursoSyncSettings } from "./connection-manager.js";

/** Upper bound for one file's push/pull inside a round. */
export const SYNC_ROUND_FILE_TIMEOUT_MS = 30_000;

function listDbFiles(dir: string): string[] {
  if (!existsSync(dir)) return [];
  return readdirSync(dir)
    .filter(
      (name) =>
        name.endsWith(".db") &&
        !name.startsWith(".") &&
        !name.includes(".bak") &&
        !name.includes(".tmp")
    )
    .map((name) => join(dir, name));
}

function rootRank(name: string): number {
  // Aux DBs first (smallest, fastest signal), metadata next, then shards.
  switch (name) {
    case "metadata.db":
      return 1;
    case "user-prompts.db":
    case "user-profiles.db":
    case "ai-sessions.db":
    case "skills.db":
      return 0;
    default:
      return 0.5;
  }
}

/**
 * Candidate files for a sync round, in bootstrap-friendly order: aux DBs, then
 * `metadata.db`, then project shards, then user shards. Mirrors
 * `collectCandidateDbs()` / `listDbFiles()` in the migrators: `.bak`/`.tmp`
 * files are never synced.
 */
export function collectSyncCandidateDbs(storagePath: string): string[] {
  const root = listDbFiles(storagePath).sort((a, b) => {
    const byRank = rootRank(basename(a)) - rootRank(basename(b));
    return byRank !== 0 ? byRank : a.localeCompare(b);
  });
  return [
    ...root,
    ...listDbFiles(join(storagePath, "projects")),
    ...listDbFiles(join(storagePath, "users")),
  ];
}

function rankForCandidate(storagePath: string, dbPath: string): number {
  const rel = relative(storagePath, dbPath);
  const parts = rel.split(sep);
  if (parts[0] === "projects") return 2;
  if (parts[0] === "users") return 3;
  return rootRank(parts[0] ?? "");
}

/** Order an existing list the same way rounds/bootstrap traverse files. */
export function orderSyncCandidateDbs(storagePath: string, dbPaths: string[]): string[] {
  return [...dbPaths].sort((a, b) => {
    const rank = rankForCandidate(storagePath, a) - rankForCandidate(storagePath, b);
    return rank !== 0 ? rank : a.localeCompare(b);
  });
}

export interface SyncRoundDeps {
  storagePath: string;
  settings: TursoSyncSettings;
  /** The lease this process believes it owns. Re-checked before/during the round. */
  leader: SyncLeaderLease;
  /** Close a pooled Turso handle before a libsql client touches the file. */
  closeHandle(dbPath: string): Promise<void>;
  /** Build a libsql client config for one file (no `syncInterval`). */
  buildClientConfig(dbPath: string): Config;
  /** Injectable client factory (`createClient` in production, fake in tests). */
  createClient(config: Config): Client;
  /** Optional row-level SQL sync override (replaces frame-level embedded replica sync). */
  syncFile?(dbPath: string): Promise<void>;
  /** Override candidate discovery (tests / bootstrap ordering). */
  candidateDbs?: string[];
  fileTimeoutMs?: number;
  now?: () => number;
  logger?: typeof log;
}

export type SyncRoundAbortReason = "not-leader" | "lock-contention" | "ownership-lost";

export interface SyncRoundResult {
  aborted: boolean;
  abortReason?: SyncRoundAbortReason;
  files: number;
  synced: number;
  failed: number;
  timedOut: boolean;
  generation?: SyncRoundState;
}

export interface SyncRoundOptions {
  /** Absolute deadline (epoch ms). Files not started by then are skipped. */
  deadlineAt?: number;
  /** Bump `round.json` after the round. Final shutdown pushes skip this. */
  bumpGeneration?: boolean;
}

/**
 * One leader sync round. The caller owns leadership; this function re-checks it
 * and treats a lost operation lock or lease as "demote me".
 *
 * Invariants enforced here:
 * - the whole round holds `.turso-operation.lock` (`turso-sync-round`), so no
 *   follower write/open happens while libsql touches the files;
 * - per file, the pooled Turso handle is closed before a single-connection
 *   libsql client is opened, `sync()` is called, then the client is closed;
 * - the leader never checkpoints or truncates `-wal` during a round.
 */
export async function runSyncRound(
  deps: SyncRoundDeps,
  options: SyncRoundOptions = {}
): Promise<SyncRoundResult> {
  const now = deps.now ?? Date.now;
  const logger = deps.logger ?? log;
  const candidates = deps.candidateDbs ?? collectSyncCandidateDbs(deps.storagePath);
  const result: SyncRoundResult = {
    aborted: false,
    files: candidates.length,
    synced: 0,
    failed: 0,
    timedOut: false,
  };

  if (!deps.leader.isLeader()) {
    return { ...result, aborted: true, abortReason: "not-leader" };
  }

  let release: (() => void) & { heartbeat: () => void };
  try {
    release = acquireTursoOperationLock("turso-sync-round");
  } catch (error) {
    logger("Turso sync round skipped: another operation holds the store lock", {
      error: String(error),
    });
    return { ...result, aborted: true, abortReason: "lock-contention" };
  }

  try {
    for (const dbPath of candidates) {
      if (options.deadlineAt !== undefined && now() >= options.deadlineAt) {
        result.timedOut = true;
        break;
      }
      if (!deps.leader.isLeader()) {
        result.aborted = true;
        result.abortReason = "ownership-lost";
        break;
      }

      try {
        if (deps.syncFile) {
          await deps.syncFile(dbPath);
          result.synced += 1;
        } else {
          // The libsql client must be the only engine touching this file.
          await deps.closeHandle(dbPath);
          const db = new LibsqlDb(deps.createClient(deps.buildClientConfig(dbPath)), {
            syncOnClose: false,
            checkpointOnClose: false,
            syncTimeoutMs: deps.fileTimeoutMs ?? SYNC_ROUND_FILE_TIMEOUT_MS,
          });
          try {
            // Follower readers may hold `-wal` open through `-tshm`; never let
            // this client checkpoint or truncate it behind them.
            await db.execute("PRAGMA wal_autocheckpoint = 0");
            await db.sync({ timeoutMs: deps.fileTimeoutMs ?? SYNC_ROUND_FILE_TIMEOUT_MS });
            result.synced += 1;
          } finally {
            await db.close();
          }
        }
      } catch (error) {
        if (isTursoLockOwnershipLostError(error)) {
          result.aborted = true;
          result.abortReason = "ownership-lost";
          break;
        }
        result.failed += 1;
        logger("Turso sync round failed for one database", {
          path: dbPath,
          error: String(error),
        });
      }

      try {
        release.heartbeat();
        deps.leader.heartbeat();
      } catch (error) {
        if (isTursoLockOwnershipLostError(error)) {
          result.aborted = true;
          result.abortReason = "ownership-lost";
          break;
        }
        logger("Turso sync round heartbeat failed", { error: String(error) });
        result.aborted = true;
        result.abortReason = "ownership-lost";
        break;
      }
    }
  } finally {
    release();
  }

  // Generation bump only after the operation lock is released and every applied
  // frame is durable on disk: bumping earlier would make followers reopen
  // mid-round while a libsql client still owns a file.
  if (options.bumpGeneration !== false && !result.aborted) {
    result.generation = bumpSyncGeneration(deps.storagePath);
  }
  return result;
}
