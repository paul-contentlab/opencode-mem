import { afterEach, describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { CONFIG } from "../../src/config.js";
import {
  acquireSyncLeadership,
  bumpSyncGeneration,
  readSyncGeneration,
  readSyncRoundState,
  syncLeaderLockPath,
  syncStateDir,
  SYNC_LEADER_STALE_MS,
} from "../../src/storage/turso/sync-leader.js";
import { acquireTursoOperationLock } from "../../src/storage/turso/operation-lock.js";
import { runSyncRound } from "../../src/storage/turso/sync-rounds.js";

describe("turso sync leader election", () => {
  const dirs: string[] = [];
  let previousStoragePath: string | undefined;

  function tempDir(): string {
    const dir = mkdtempSync(join(tmpdir(), "turso-sync-leader-"));
    dirs.push(dir);
    return dir;
  }

  afterEach(() => {
    if (previousStoragePath !== undefined) {
      CONFIG.storagePath = previousStoragePath;
      previousStoragePath = undefined;
    }
    for (const dir of dirs) {
      try {
        rmSync(dir, { recursive: true, force: true });
      } catch {
        // best-effort test hygiene
      }
    }
    dirs.length = 0;
  });

  it("elects exactly one candidate and releases by ownership id", () => {
    const dir = tempDir();
    const first = acquireSyncLeadership(dir);
    expect(first).not.toBeNull();
    expect(first!.isLeader()).toBeTrue();

    // A second candidate (same process or another) must stay a follower.
    expect(acquireSyncLeadership(dir)).toBeNull();

    first!.release();
    const second = acquireSyncLeadership(dir);
    expect(second).not.toBeNull();
    expect(second!.id).not.toBe(first!.id);
    second!.release();
  });

  it("takes over a stale lease from a dead PID", () => {
    const dir = tempDir();
    mkdirSync(syncStateDir(dir), { recursive: true });
    const lockPath = syncLeaderLockPath(dir);
    // Outside supported OS PID ranges, so this cannot name a live process.
    writeFileSync(
      lockPath,
      JSON.stringify({
        id: "dead-owner",
        pid: 2147483647,
        timestamp: new Date().toISOString(),
        operation: "sync-leader",
      })
    );

    const lease = acquireSyncLeadership(dir);
    expect(lease).not.toBeNull();
    expect(lease!.isLeader()).toBeTrue();
    expect(JSON.parse(readFileSync(lockPath, "utf-8")).id).toBe(lease!.id);
    lease!.release();
  });

  it("takes over an alive-but-stale lease past the shorter sync TTL", () => {
    const dir = tempDir();
    mkdirSync(syncStateDir(dir), { recursive: true });
    const lockPath = syncLeaderLockPath(dir);
    const stale = new Date(Date.now() - SYNC_LEADER_STALE_MS - 60_000).toISOString();
    writeFileSync(
      lockPath,
      JSON.stringify({
        id: "stuck-owner",
        pid: process.pid,
        timestamp: stale,
        operation: "sync-leader",
      })
    );

    const lease = acquireSyncLeadership(dir);
    expect(lease).not.toBeNull();
    expect(lease!.id).not.toBe("stuck-owner");
    lease!.release();
  });

  it("split-brain safety: a second leader cannot take the operation lock mid-round", async () => {
    const dir = tempDir();
    previousStoragePath = CONFIG.storagePath;
    CONFIG.storagePath = dir;
    // Simulate the elected leader by holding the shared operation lock itself.
    const operation = acquireTursoOperationLock("turso-sync-bootstrap");
    const otherLeader = {
      id: "other",
      lockPath: join(dir, "other.lock"),
      heartbeat() {},
      release() {},
      isLeader: () => true,
    };
    let clientsCreated = 0;

    try {
      const result = await runSyncRound(
        {
          storagePath: dir,
          settings: { url: "libsql://example.turso.io", authToken: "token" },
          leader: otherLeader,
          closeHandle: async () => {},
          buildClientConfig: () => ({ url: "file:/tmp/none.db" }),
          createClient: () => {
            clientsCreated += 1;
            throw new Error("must not open a client while another operation owns the lock");
          },
          candidateDbs: [join(dir, "a.db")],
        },
        {}
      );
      expect(result.aborted).toBeTrue();
      expect(result.abortReason).toBe("lock-contention");
      expect(clientsCreated).toBe(0);
    } finally {
      operation();
    }
  });

  it("bumps the round generation monotonically and writes a readable round state", () => {
    const dir = tempDir();
    expect(readSyncGeneration(dir)).toBe(0);
    const first = bumpSyncGeneration(dir, { now: new Date("2026-01-01T00:00:00.000Z") });
    expect(first.generation).toBe(1);
    expect(first.finishedAt).toBe("2026-01-01T00:00:00.000Z");
    const second = bumpSyncGeneration(dir);
    expect(second.generation).toBe(2);
    expect(readSyncRoundState(dir).generation).toBe(2);
    expect(readFileSync(join(syncStateDir(dir), "round.json"), "utf-8")).toContain('"generation"');
  });
});
