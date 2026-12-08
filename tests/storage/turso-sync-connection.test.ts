import { afterEach, describe, expect, it } from "bun:test";
import type { EncryptionOpts } from "@tursodatabase/database-common";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { CONFIG } from "../../src/config.js";
import {
  TursoConnectionManager,
  buildLibsqlClientConfig,
  isTursoSyncEnabled,
  resolveTursoSyncSettings,
} from "../../src/storage/turso/connection-manager.js";
import { syncLeaderLockPath, syncStateDir } from "../../src/storage/turso/sync-leader.js";
import {
  resetTursoSyncForTests,
  startTursoSync,
} from "../../src/storage/turso/sync-coordinator.js";
import { getTursoSyncRole } from "../../src/storage/turso/sync-role.js";
import { cleanupTursoTestDirectory } from "./turso-test-utils.js";

type MutableSyncConfig = typeof CONFIG & {
  tursoSyncUrl?: string;
  tursoSyncAuthToken?: string;
  tursoSyncIntervalMs?: number;
};

describe("turso sync config resolution", () => {
  it("is disabled unless both url and token are non-empty strings", () => {
    expect(resolveTursoSyncSettings({})).toBeNull();
    expect(resolveTursoSyncSettings({ tursoSyncUrl: "libsql://example.turso.io" })).toBeNull();
    expect(resolveTursoSyncSettings({ tursoSyncAuthToken: "token" })).toBeNull();
    expect(
      resolveTursoSyncSettings({ tursoSyncUrl: "   ", tursoSyncAuthToken: "token" })
    ).toBeNull();
    expect(
      resolveTursoSyncSettings({
        tursoSyncUrl: "libsql://example.turso.io",
        tursoSyncAuthToken: "",
      })
    ).toBeNull();
    expect(isTursoSyncEnabled({})).toBeFalse();
  });

  it("returns trimmed url/token and a positive interval", () => {
    expect(
      resolveTursoSyncSettings({
        tursoSyncUrl: "  libsql://example.turso.io ",
        tursoSyncAuthToken: " token ",
        tursoSyncIntervalMs: 30_000,
      })
    ).toEqual({
      url: "libsql://example.turso.io",
      authToken: "token",
      intervalMs: 30_000,
    });
    expect(
      resolveTursoSyncSettings({
        tursoSyncUrl: "libsql://example.turso.io",
        tursoSyncAuthToken: "token",
        tursoSyncIntervalMs: "45000",
      })?.intervalMs
    ).toBe(45_000);
    expect(
      resolveTursoSyncSettings({
        tursoSyncUrl: "libsql://example.turso.io",
        tursoSyncAuthToken: "token",
        tursoSyncIntervalMs: -1,
      })?.intervalMs
    ).toBeUndefined();
    expect(isTursoSyncEnabled({ tursoSyncUrl: "u", tursoSyncAuthToken: "t" })).toBeTrue();
  });

  it("builds a single-connection libsql config with the interval in seconds", () => {
    expect(
      buildLibsqlClientConfig({
        dbPath: "/tmp/store/shard.db",
        sync: { url: "libsql://example.turso.io", authToken: "token", intervalMs: 30_000 },
      })
    ).toEqual({
      url: "file:/tmp/store/shard.db",
      syncUrl: "libsql://example.turso.io",
      authToken: "token",
      concurrency: 1,
      syncInterval: 30,
    });
  });

  it("forwards the encryption hex key when encryption is configured", () => {
    const encryption: EncryptionOpts = {
      cipher: "aes256gcm",
      hexkey: "ab".repeat(32),
    };
    const config = buildLibsqlClientConfig({
      dbPath: "/tmp/store/shard.db",
      encryption,
      sync: { url: "libsql://example.turso.io", authToken: "token" },
    });

    expect(config.encryptionKey).toBe(encryption.hexkey);
    expect(config).not.toHaveProperty("syncInterval");
  });
});

describe("turso connection manager sync dispatch", () => {
  let baseDir: string;
  let restoreConfig: (() => void) | undefined;

  afterEach(async () => {
    restoreConfig?.();
    restoreConfig = undefined;
    await cleanupTursoTestDirectory(baseDir);
  });

  function setSyncConfig(values: {
    tursoSyncUrl?: string;
    tursoSyncAuthToken?: string;
    tursoSyncIntervalMs?: number;
  }) {
    const config = CONFIG as MutableSyncConfig;
    const previous = {
      tursoSyncUrl: config.tursoSyncUrl,
      tursoSyncAuthToken: config.tursoSyncAuthToken,
      tursoSyncIntervalMs: config.tursoSyncIntervalMs,
      storagePath: CONFIG.storagePath,
      databaseEncryptionEnabled: CONFIG.databaseEncryptionEnabled,
    };
    config.tursoSyncUrl = values.tursoSyncUrl;
    config.tursoSyncAuthToken = values.tursoSyncAuthToken;
    config.tursoSyncIntervalMs = values.tursoSyncIntervalMs;
    CONFIG.databaseEncryptionEnabled = false;
    restoreConfig = () => {
      config.tursoSyncUrl = previous.tursoSyncUrl;
      config.tursoSyncAuthToken = previous.tursoSyncAuthToken;
      config.tursoSyncIntervalMs = previous.tursoSyncIntervalMs;
      CONFIG.storagePath = previous.storagePath;
      CONFIG.databaseEncryptionEnabled = previous.databaseEncryptionEnabled;
    };
  }

  it("keeps the existing turso connect path when sync is disabled", async () => {
    baseDir = mkdtempSync(join(tmpdir(), "turso-sync-off-"));
    setSyncConfig({});
    CONFIG.storagePath = baseDir;
    const dbPath = join(baseDir, "plain.db");

    const manager = new TursoConnectionManager();

    try {
      const db = await manager.getConnection(dbPath);
      await db.run(`CREATE TABLE probe (id INTEGER PRIMARY KEY)`);
      expect(await db.get(`SELECT name FROM sqlite_master WHERE name = 'probe'`)).toBeTruthy();
    } finally {
      await manager.closeAll();
    }
  });

  it("opens TursoDb (never LibsqlDb) when sync is enabled, even for the leader", async () => {
    baseDir = mkdtempSync(join(tmpdir(), "turso-sync-on-"));
    setSyncConfig({
      tursoSyncUrl: "libsql://example.turso.io",
      tursoSyncAuthToken: "token-123",
      tursoSyncIntervalMs: 30_000,
    });
    CONFIG.storagePath = baseDir;
    const dbPath = join(baseDir, "replica.db");

    const connects: string[] = [];
    const manager = new TursoConnectionManager(async (path) => {
      connects.push(path);
      // Minimal Turso-like handle; the assertion is that the daily path never
      // reaches the libsql factory (which no longer exists on the manager).
      return {
        async exec() {},
        async run() {
          return { changes: 1, lastInsertRowid: 1 };
        },
        async get() {
          return undefined;
        },
        async all() {
          return [];
        },
        async batch() {
          return [];
        },
        transactionAsync() {
          return { immediate: async () => undefined, deferred: async () => undefined };
        },
        async close() {},
      } as never;
    });

    try {
      const db = await manager.getConnection(dbPath);
      expect(typeof db.run).toBe("function");
      expect(connects).toEqual([dbPath]);
    } finally {
      await manager.closeAll();
    }
  });

  it("kill switch: unsetting tursoSyncUrl stops sync with no error and keeps local opens working", async () => {
    baseDir = mkdtempSync(join(tmpdir(), "turso-sync-kill-"));
    setSyncConfig({
      tursoSyncUrl: "libsql://example.turso.io",
      tursoSyncAuthToken: "token-123",
      tursoSyncIntervalMs: 30_000,
    });
    CONFIG.storagePath = baseDir;

    // Simulate another live session already holding leadership so start() is a
    // pure follower: no network, no libsql, no bootstrap.
    mkdirSync(syncStateDir(baseDir), { recursive: true });
    writeFileSync(
      syncLeaderLockPath(baseDir),
      JSON.stringify({
        id: "other-owner",
        pid: process.pid,
        timestamp: new Date().toISOString(),
        operation: "sync-leader",
      })
    );

    try {
      await startTursoSync();
      expect(getTursoSyncRole()).toBe("follower");

      // Kill switch: remove the URL. No errors, and no sync state remains.
      setSyncConfig({ tursoSyncAuthToken: undefined, tursoSyncIntervalMs: undefined });
      await expect(startTursoSync()).resolves.toBeUndefined();
      expect(getTursoSyncRole()).toBe("disabled");
    } finally {
      await resetTursoSyncForTests();
    }

    // Local-only opens still work after the switch.
    const manager = new TursoConnectionManager();
    try {
      const db = await manager.getConnection(join(baseDir, "after-kill.db"));
      await db.run(`CREATE TABLE probe (id INTEGER PRIMARY KEY)`);
      expect(await db.get(`SELECT name FROM sqlite_master WHERE name = 'probe'`)).toBeTruthy();
    } finally {
      await manager.closeAll();
    }
  });
});
