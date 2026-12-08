import { mkdirSync, readFileSync, renameSync, writeFileSync, rmSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { readLiveTursoLock, heartbeatTursoLock, releaseTursoLock } from "./operation-lock.js";

/**
 * Leader election for Turso Cloud embedded-replica sync.
 *
 * The lease is a JSON file with the same shape as `operation-lock.ts`
 * (`{ id, pid, timestamp, operation: "sync-leader" }`) so the existing
 * stale-detection, heartbeat and ownership-by-id helpers are reused as-is.
 *
 * Scope is one `storagePath` on one machine. Only the leader ever creates
 * libsql clients (inside gated rounds — see `sync-rounds.ts`); followers keep
 * their Turso handles.
 */

/** A healthy leader heartbeats every round (~60 s), so 10 min means stuck. */
export const SYNC_LEADER_STALE_MS = 10 * 60 * 1000;

/** Followers check for an abandoned lease at this cadence (± jitter). */
export const SYNC_ELECTION_CHECK_MS = 15_000;
export const SYNC_ELECTION_JITTER_MS = 5_000;

export function syncStateDir(storagePath: string): string {
  return join(storagePath, "sync");
}

export function syncLeaderLockPath(storagePath: string): string {
  return join(syncStateDir(storagePath), "leader.lock");
}

export function syncRoundStatePath(storagePath: string): string {
  return join(syncStateDir(storagePath), "round.json");
}

export interface SyncLeaderLease {
  readonly id: string;
  readonly lockPath: string;
  /** Refresh the lease; throws `TursoLockOwnershipLostError` if another owner won. */
  heartbeat(): void;
  /** Idempotent, ownership-by-id release. */
  release(): void;
  /** True while this exact lease id is still the live owner. */
  isLeader(): boolean;
}

function makeLease(lockPath: string, id: string): SyncLeaderLease {
  let released = false;
  return {
    id,
    lockPath,
    heartbeat() {
      heartbeatTursoLock(lockPath, id);
    },
    release() {
      if (released) return;
      released = true;
      releaseTursoLock(lockPath, id);
    },
    isLeader() {
      const state = readLiveTursoLock(lockPath, SYNC_LEADER_STALE_MS, "Turso sync leader lease");
      return state?.id === id;
    },
  };
}

/**
 * Try to become the leader without blocking. Returns `null` when another live
 * process owns the lease (we are a follower).
 *
 * Stale leases are removed by `readLiveTursoLock` (dead PID short-circuits the
 * TTL; an alive-but-stale owner is caught by the shorter sync TTL), then the
 * atomic `wx` create races only against other candidates.
 */
export function acquireSyncLeadership(storagePath: string): SyncLeaderLease | null {
  const dir = syncStateDir(storagePath);
  mkdirSync(dir, { recursive: true });
  const lockPath = syncLeaderLockPath(storagePath);

  for (let attempt = 0; attempt < 3; attempt += 1) {
    const live = readLiveTursoLock(lockPath, SYNC_LEADER_STALE_MS, "Turso sync leader lease");
    if (live) return null;

    const id = randomUUID();
    const state = {
      id,
      pid: process.pid,
      timestamp: new Date().toISOString(),
      operation: "sync-leader",
    };
    try {
      writeFileSync(lockPath, JSON.stringify(state), { flag: "wx" });
      return makeLease(lockPath, id);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
      // Someone won the create race. Loop once more: the next read either sees
      // their live lease (follower) or invalidates a stale one (retry).
    }
  }
  return null;
}

/** Release without network I/O — safe from the synchronous `exit` handler. */
export function releaseSyncLeadershipSync(lease: SyncLeaderLease | null): void {
  if (!lease) return;
  try {
    lease.release();
  } catch {
    // Cleanup must never throw during process exit.
  }
}

export interface SyncRoundState {
  generation: number;
  finishedAt: string;
}

function parseRoundState(raw: string): SyncRoundState | null {
  try {
    const parsed = JSON.parse(raw) as { generation?: unknown; finishedAt?: unknown };
    const generation = Number(parsed.generation);
    if (!Number.isFinite(generation) || generation < 0) return null;
    return {
      generation: Math.floor(generation),
      finishedAt: typeof parsed.finishedAt === "string" ? parsed.finishedAt : "",
    };
  } catch {
    return null;
  }
}

/** Current round generation; 0 when no round has completed yet. */
export function readSyncRoundState(storagePath: string): SyncRoundState {
  try {
    const parsed = parseRoundState(readFileSync(syncRoundStatePath(storagePath), "utf-8"));
    return parsed ?? { generation: 0, finishedAt: "" };
  } catch {
    return { generation: 0, finishedAt: "" };
  }
}

export function readSyncGeneration(storagePath: string): number {
  return readSyncRoundState(storagePath).generation;
}

/**
 * Publish the generation bump that makes followers reopen their handles.
 *
 * Called *after* the round released `.turso-operation.lock` and all pulled
 * frames were applied — bumping earlier would make followers reopen mid-round.
 * Written via temp + rename so a follower never parses a torn JSON file.
 */
export function bumpSyncGeneration(
  storagePath: string,
  options: { now?: Date; generation?: number } = {}
): SyncRoundState {
  const dir = syncStateDir(storagePath);
  mkdirSync(dir, { recursive: true });
  const previous = readSyncRoundState(storagePath);
  const generation =
    options.generation !== undefined ? options.generation : previous.generation + 1;
  const state: SyncRoundState = {
    generation,
    finishedAt: (options.now ?? new Date()).toISOString(),
  };
  const target = syncRoundStatePath(storagePath);
  const temp = join(dir, `round.${process.pid}.${randomUUID()}.tmp`);
  try {
    writeFileSync(temp, JSON.stringify(state));
    renameSync(temp, target);
  } finally {
    try {
      rmSync(temp, { force: true });
    } catch {
      // best-effort cleanup only
    }
  }
  return state;
}
