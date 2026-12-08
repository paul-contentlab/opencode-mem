import { afterEach, describe, expect, it } from "bun:test";
import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  bootstrapCompleteMarkerPath,
  isBootstrapComplete,
  readSeededMarker,
  runSyncBootstrap,
  seededMarkerPath,
  SyncBootstrapAbortedError,
  type SyncBootstrapOps,
  type TableCounts,
} from "../../src/storage/turso/sync-bootstrap.js";

interface FakeOptions {
  files: string[];
  remoteBefore?: TableCounts;
  remoteAfterPush?: TableCounts;
  bootstrapCounts?: TableCounts;
  reconcile?: (dbPath: string) => Promise<TableCounts>;
}

function fakeOps(options: FakeOptions): {
  ops: SyncBootstrapOps;
  calls: string[];
  restored: Array<{ dbPath: string; backupPath: string }>;
} {
  const calls: string[] = [];
  const restored: Array<{ dbPath: string; backupPath: string }> = [];
  const counts: TableCounts = { memories: 3 };
  let pushed = false;

  const ops: SyncBootstrapOps = {
    candidateDbs: () => options.files,
    async prepareBackup(dbPath) {
      calls.push(`prepare:${dbPath}`);
      return { backupPath: `${dbPath}.pre-sync-2026-01-01.bak`, counts };
    },
    async verifyBackup(backupPath) {
      calls.push(`verify:${backupPath}`);
    },
    async smokeTest(dbPath) {
      calls.push(`smoke:${dbPath}`);
    },
    async readRemoteCounts() {
      calls.push("remote-counts");
      return pushed ? (options.remoteAfterPush ?? counts) : (options.remoteBefore ?? {});
    },
    async bootstrapSync(dbPath) {
      calls.push(`bootstrap:${dbPath}`);
      pushed = true;
      return options.bootstrapCounts ?? counts;
    },
    ...(options.reconcile
      ? {
          async reconcileDiverged(dbPath: string) {
            calls.push(`reconcile:${dbPath}`);
            return options.reconcile!(dbPath);
          },
        }
      : {}),
    async restoreBackup(dbPath, backupPath) {
      calls.push(`restore:${dbPath}`);
      restored.push({ dbPath, backupPath });
    },
    async retainBackups(dbPath) {
      calls.push(`retain:${dbPath}`);
    },
  };
  return { ops, calls, restored };
}

describe("turso sync first-enable bootstrap", () => {
  const dirs: string[] = [];

  function tempDir(): string {
    const dir = mkdtempSync(join(tmpdir(), "turso-sync-bootstrap-"));
    dirs.push(dir);
    return dir;
  }

  afterEach(() => {
    for (const dir of dirs) {
      try {
        rmSync(dir, { recursive: true, force: true });
      } catch {
        // best-effort test hygiene
      }
    }
    dirs.length = 0;
  });

  it("backs up, verifies, smoke-tests, syncs, and marks each file", async () => {
    const dir = tempDir();
    const dbPath = join(dir, "user-prompts.db");
    const { ops, calls } = fakeOps({ files: [dbPath] });

    const result = await runSyncBootstrap({ storagePath: dir, ops });

    expect(result.status).toBe("complete");
    expect(result.seeded).toEqual([dbPath]);
    expect(calls).toEqual([
      `prepare:${dbPath}`,
      `verify:${dbPath}.pre-sync-2026-01-01.bak`,
      `smoke:${dbPath}`,
      "remote-counts",
      `bootstrap:${dbPath}`,
      "remote-counts",
      `retain:${dbPath}`,
    ]);
    expect(isBootstrapComplete(dir)).toBeTrue();
    expect(readSeededMarker(dir, dbPath)?.counts).toEqual({ memories: 3 });
  });

  it("is idempotent: a completed bootstrap does not touch any file again", async () => {
    const dir = tempDir();
    const dbPath = join(dir, "metadata.db");
    const first = fakeOps({ files: [dbPath] });
    await runSyncBootstrap({ storagePath: dir, ops: first.ops });

    const second = fakeOps({ files: [dbPath] });
    const result = await runSyncBootstrap({ storagePath: dir, ops: second.ops });

    expect(result.status).toBe("already-complete");
    expect(second.calls).toEqual([]);
    expect(existsSync(bootstrapCompleteMarkerPath(dir))).toBeTrue();
  });

  it("resumes after a crash: seeded files are skipped, unmarked files continue", async () => {
    const dir = tempDir();
    const first = join(dir, "user-prompts.db");
    const second = join(dir, "metadata.db");
    // Simulate a crash after the first file was marked.
    const { mkdirSync } = await import("node:fs");
    mkdirSync(join(dir, "sync", "seeded"), { recursive: true });
    writeFileSync(
      seededMarkerPath(dir, first),
      JSON.stringify({ file: first, counts: { memories: 1 }, seededAt: "2026-01-01T00:00:00Z" })
    );

    const { ops, calls } = fakeOps({ files: [first, second] });
    const result = await runSyncBootstrap({ storagePath: dir, ops });

    expect(result.status).toBe("complete");
    expect(result.seeded).toEqual([second]);
    expect(calls.some((call) => call === `prepare:${first}`)).toBeFalse();
    expect(calls).toContain(`prepare:${second}`);
  });

  it("aborts and restores when an empty remote pulls over local data", async () => {
    const dir = tempDir();
    const dbPath = join(dir, "user-profiles.db");
    const { ops, calls, restored } = fakeOps({
      files: [dbPath],
      remoteBefore: {},
      // Destructive outcome: local memories dropped from 3 to 0.
      bootstrapCounts: { memories: 0 },
      remoteAfterPush: { memories: 0 },
    });

    let error: unknown;
    try {
      await runSyncBootstrap({ storagePath: dir, ops });
    } catch (caught) {
      error = caught;
    }

    expect(error).toBeInstanceOf(SyncBootstrapAbortedError);
    expect((error as Error).message).toMatch(/backup|restore/i);
    expect(restored).toEqual([{ dbPath, backupPath: `${dbPath}.pre-sync-2026-01-01.bak` }]);
    expect(calls).toContain(`restore:${dbPath}`);
    expect(existsSync(seededMarkerPath(dir, dbPath))).toBeFalse();
    expect(isBootstrapComplete(dir)).toBeFalse();
  });

  it("aborts rather than blind-syncing a non-empty remote with no seed marker", async () => {
    const dir = tempDir();
    const dbPath = join(dir, "ai-sessions.db");
    const { ops, restored } = fakeOps({
      files: [dbPath],
      remoteBefore: { ai_sessions: 5 },
    });

    await expect(runSyncBootstrap({ storagePath: dir, ops })).rejects.toBeInstanceOf(
      SyncBootstrapAbortedError
    );
    expect(restored).toHaveLength(1);
    expect(isBootstrapComplete(dir)).toBeFalse();
  });

  it("enters LWW reconcile for a non-empty remote when a reconciler exists", async () => {
    const dir = tempDir();
    const dbPath = join(dir, "ai-sessions.db");
    const { ops, calls } = fakeOps({
      files: [dbPath],
      remoteBefore: { ai_sessions: 5 },
      reconcile: async () => ({ ai_sessions: 6 }),
    });

    const result = await runSyncBootstrap({ storagePath: dir, ops });
    expect(result.status).toBe("complete");
    expect(calls).toContain(`reconcile:${dbPath}`);
    expect(readSeededMarker(dir, dbPath)?.counts).toEqual({ ai_sessions: 6 });
  });
});
