import { afterEach, describe, expect, it } from "bun:test";
import type { Client } from "@libsql/client";
import type { EncryptionOpts } from "@tursodatabase/database-common";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { CONFIG } from "../../src/config.js";
import {
  TursoConnectionManager,
  buildLibsqlClientConfig,
  isTursoSyncEnabled,
  resolveTursoSyncSettings,
} from "../../src/storage/turso/connection-manager.js";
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

  function fakeLibsqlClient() {
    const calls: string[] = [];
    const client = {
      execute: async (statement: string | { sql: string }) => {
        const sql = typeof statement === "string" ? statement : statement.sql;
        calls.push(sql);
        return {
          columns: [],
          columnTypes: [],
          rows: [],
          rowsAffected: 0,
        };
      },
      sync: async () => {
        calls.push("sync");
        return { frame_no: 1, frames_synced: 0 };
      },
      close: () => {
        calls.push("close");
      },
      closed: false,
      protocol: "file",
    } as unknown as Client;
    return { client, calls };
  }

  it("keeps the existing turso connect path when sync is disabled", async () => {
    baseDir = mkdtempSync(join(tmpdir(), "turso-sync-off-"));
    setSyncConfig({});
    CONFIG.storagePath = baseDir;
    const dbPath = join(baseDir, "plain.db");

    const libsqlConfigs: unknown[] = [];
    const manager = new TursoConnectionManager(undefined, undefined, (config) => {
      libsqlConfigs.push(config);
      throw new Error("libsql must not be used when sync is disabled");
    });

    try {
      const db = await manager.getConnection(dbPath);
      await db.run(`CREATE TABLE probe (id INTEGER PRIMARY KEY)`);
      expect(await db.get(`SELECT name FROM sqlite_master WHERE name = 'probe'`)).toBeTruthy();
      expect(libsqlConfigs).toEqual([]);
    } finally {
      await manager.closeAll();
    }
  });

  it("opens via libsql with the mapped config when sync is enabled", async () => {
    baseDir = mkdtempSync(join(tmpdir(), "turso-sync-on-"));
    setSyncConfig({
      tursoSyncUrl: "libsql://example.turso.io",
      tursoSyncAuthToken: "token-123",
      tursoSyncIntervalMs: 30_000,
    });
    CONFIG.storagePath = baseDir;
    const dbPath = join(baseDir, "replica.db");

    const libsqlConfigs: Array<Record<string, unknown>> = [];
    const fake = fakeLibsqlClient();
    const manager = new TursoConnectionManager(
      () => {
        throw new Error("turso connect must not run on the sync path");
      },
      undefined,
      (config) => {
        libsqlConfigs.push(config as unknown as Record<string, unknown>);
        return fake.client;
      }
    );

    try {
      const db = await manager.getConnection(dbPath);
      expect(typeof db.run).toBe("function");
      expect(libsqlConfigs).toHaveLength(1);
      expect(libsqlConfigs[0]).toEqual({
        url: `file:${dbPath}`,
        syncUrl: "libsql://example.turso.io",
        authToken: "token-123",
        concurrency: 1,
        syncInterval: 30,
      });
      expect(fake.calls).toContain("PRAGMA foreign_keys = ON");

      await manager.closeAll();
      expect(fake.calls).toEqual([
        "PRAGMA foreign_keys = ON",
        "sync",
        "PRAGMA wal_checkpoint(TRUNCATE)",
        "close",
      ]);
    } finally {
      await manager.closeAll();
    }
  });
});
