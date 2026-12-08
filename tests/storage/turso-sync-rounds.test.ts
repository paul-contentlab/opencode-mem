import { afterEach, describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Client } from "@libsql/client";
import { CONFIG } from "../../src/config.js";
import { collectSyncCandidateDbs, runSyncRound } from "../../src/storage/turso/sync-rounds.js";
import {
  readSyncGeneration,
  syncLeaderLockPath,
  syncStateDir,
  type SyncLeaderLease,
} from "../../src/storage/turso/sync-leader.js";
import {
  resetTursoSyncForTests,
  runTursoSyncRoundNow,
  startTursoSync,
} from "../../src/storage/turso/sync-coordinator.js";
import { getTursoSyncRole } from "../../src/storage/turso/sync-role.js";

function fakeLeader(): SyncLeaderLease & { heartbeats: number } {
  const lease = {
    id: "leader-1",
    lockPath: "/tmp/leader.lock",
    heartbeats: 0,
    heartbeat() {
      lease.heartbeats += 1;
    },
    release() {},
    isLeader: () => true,
  };
  return lease;
}

function fakeClient(calls: string[]): Client {
  return {
    execute: async (statement: string | { sql: string }) => {
      const sql = typeof statement === "string" ? statement : statement.sql;
      calls.push(sql);
      return { columns: [], columnTypes: [], rows: [], rowsAffected: 0 };
    },
    sync: async () => {
      calls.push("sync");
      return { frame_no: 1, frames_synced: 1 };
    },
    close: () => {
      calls.push("close");
    },
    closed: false,
    protocol: "file",
  } as unknown as Client;
}

describe("turso sync rounds", () => {
  const dirs: string[] = [];
  let previousStoragePath: string | undefined;

  function tempDir(): string {
    const dir = mkdtempSync(join(tmpdir(), "turso-sync-rounds-"));
    dirs.push(dir);
    return dir;
  }

  afterEach(async () => {
    await resetTursoSyncForTests();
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

  function useStorage(dir: string): void {
    previousStoragePath = CONFIG.storagePath;
    CONFIG.storagePath = dir;
  }

  it("syncs each candidate exactly once under the round lock and bumps the generation", async () => {
    const dir = tempDir();
    useStorage(dir);
    const dbA = join(dir, "user-prompts.db");
    const dbB = join(dir, "metadata.db");
    writeFileSync(dbA, "");
    writeFileSync(dbB, "");

    const callsByPath = new Map<string, string[]>();
    const leader = fakeLeader();
    const result = await runSyncRound(
      {
        storagePath: dir,
        settings: { url: "libsql://example.turso.io", authToken: "token" },
        leader,
        closeHandle: async () => {},
        buildClientConfig: (dbPath) => ({ url: `file:${dbPath}` }),
        createClient: (config) => {
          const calls: string[] = [];
          callsByPath.set(String(config.url), calls);
          return fakeClient(calls);
        },
        candidateDbs: [dbA, dbB],
      },
      {}
    );

    expect(result.aborted).toBeFalse();
    expect(result.synced).toBe(2);
    expect(result.failed).toBe(0);
    expect(readSyncGeneration(dir)).toBe(1);

    for (const dbPath of [dbA, dbB]) {
      const calls = callsByPath.get(`file:${dbPath}`) ?? [];
      expect(calls).toContain("PRAGMA wal_autocheckpoint = 0");
      expect(calls).toContain("sync");
      expect(calls).toContain("close");
      // The leader must never checkpoint/truncate the WAL during a round.
      expect(calls.some((sql) => /wal_checkpoint/i.test(sql))).toBeFalse();
    }
    expect(leader.heartbeats).toBeGreaterThanOrEqual(2);
  });

  it("orders candidates aux-first and skips .bak/.tmp files", () => {
    const dir = tempDir();
    writeFileSync(join(dir, "metadata.db"), "");
    writeFileSync(join(dir, "user-prompts.db"), "");
    writeFileSync(join(dir, "user-prompts.db.pre-sync-2026.bak"), "");
    writeFileSync(join(dir, "junk.db.tmp"), "");
    writeFileSync(join(dir, "user_profiles.db"), "");
    expect(collectSyncCandidateDbs(dir)).toEqual([
      join(dir, "user-prompts.db"),
      join(dir, "user_profiles.db"),
      join(dir, "metadata.db"),
    ]);
  });

  it("followers never sync: a live peer lease means no round and no client", async () => {
    const dir = tempDir();
    useStorage(dir);
    CONFIG.tursoSyncUrl = "libsql://example.turso.io";
    CONFIG.tursoSyncAuthToken = "token";
    CONFIG.tursoSyncIntervalMs = 60_000;
    try {
      // Another live session already owns leadership (same PID is alive).
      mkdirSync(syncStateDir(dir), { recursive: true });
      writeFileSync(
        syncLeaderLockPath(dir),
        JSON.stringify({
          id: "peer",
          pid: process.pid,
          timestamp: new Date().toISOString(),
          operation: "sync-leader",
        })
      );
      await startTursoSync();
      expect(getTursoSyncRole()).toBe("follower");

      const result = await runTursoSyncRoundNow();
      expect(result).toBeNull();
      expect(readSyncGeneration(dir)).toBe(0);
    } finally {
      CONFIG.tursoSyncUrl = undefined;
      CONFIG.tursoSyncAuthToken = undefined;
    }
  });
});
