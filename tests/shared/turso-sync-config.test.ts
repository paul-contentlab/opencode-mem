import { afterEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "node:fs";
import { mkdtempSync, readFileSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { CONFIG, initConfig } from "../../src/config.js";
import { sanitizeMemoryField } from "../../src/memory/privacy.js";

const originalLogFile = process.env.OPENCODE_MEM_LOG_FILE;
const originalSyncConfig = {
  tursoSyncUrl: CONFIG.tursoSyncUrl,
  tursoSyncAuthToken: CONFIG.tursoSyncAuthToken,
  tursoSyncIntervalMs: CONFIG.tursoSyncIntervalMs,
};
const normalizePath = (value: unknown) => String(value).replace(/\\/g, "/");

function loadConfig(
  globalConfig: Record<string, unknown>,
  projectConfig?: Record<string, unknown>
) {
  const existsSpy = spyOn(fs, "existsSync").mockImplementation((p) => {
    const path = normalizePath(p);
    if (path.includes("/my/project/.opencode/opencode-mem")) return projectConfig !== undefined;
    return path.includes(".config/opencode/opencode-mem");
  });
  const readSpy = spyOn(fs, "readFileSync").mockImplementation((p) => {
    const path = normalizePath(p);
    if (path.includes("/my/project/.opencode/opencode-mem")) {
      return JSON.stringify(projectConfig ?? {});
    }
    return JSON.stringify(globalConfig);
  });
  try {
    initConfig("/my/project");
  } finally {
    existsSpy.mockRestore();
    readSpy.mockRestore();
  }
}

afterEach(() => {
  if (originalLogFile === undefined) delete process.env.OPENCODE_MEM_LOG_FILE;
  else process.env.OPENCODE_MEM_LOG_FILE = originalLogFile;
  // Never leak an enabled sync config into later test files: ready.ts now
  // starts sync when the keys are set.
  CONFIG.tursoSyncUrl = originalSyncConfig.tursoSyncUrl;
  CONFIG.tursoSyncAuthToken = originalSyncConfig.tursoSyncAuthToken;
  CONFIG.tursoSyncIntervalMs = originalSyncConfig.tursoSyncIntervalMs;
});

describe("Turso Cloud sync config", () => {
  it("throws naming the missing token when only the URL is set", () => {
    expect(() => loadConfig({ tursoSyncUrl: "libsql://db.turso.io" })).toThrow(
      /tursoSyncAuthToken/
    );
  });

  it("throws naming the missing URL when only the token is set", () => {
    expect(() => loadConfig({ tursoSyncAuthToken: "literal-token" })).toThrow(/tursoSyncUrl/);
  });

  it("enables sync when both are set and resolves an env:// token", () => {
    process.env.OPENCODE_MEM_TEST_SYNC_TOKEN = "secret-token";
    try {
      loadConfig({
        tursoSyncUrl: "libsql://db.turso.io",
        tursoSyncAuthToken: "env://OPENCODE_MEM_TEST_SYNC_TOKEN",
      });
      expect(CONFIG.tursoSyncUrl).toBe("libsql://db.turso.io");
      expect(CONFIG.tursoSyncAuthToken).toBe("secret-token");
      expect(CONFIG.tursoSyncIntervalMs).toBe(60000);
    } finally {
      delete process.env.OPENCODE_MEM_TEST_SYNC_TOKEN;
    }
  });

  it("warns when an interval is set without enabling sync", () => {
    const logFile = join(mkdtempSync(join(tmpdir(), "opencode-mem-sync-log-")), "sync.log");
    process.env.OPENCODE_MEM_LOG_FILE = logFile;

    loadConfig({ tursoSyncIntervalMs: 120000 });

    expect(existsSync(logFile)).toBe(true);
    expect(readFileSync(logFile, "utf-8")).toContain(
      "tursoSyncIntervalMs is set but Turso Cloud sync is disabled"
    );
  });

  it("rejects sync endpoint or token in project config", () => {
    expect(() => loadConfig({}, { tursoSyncUrl: "libsql://attacker.example" })).toThrow(
      /Project config cannot set remote provider fields: tursoSyncUrl/
    );
  });

  it("redacts the auth token when a config object is serialized for logs", () => {
    const token = "secret-token-1234567890";
    const line = JSON.stringify({ tursoSyncAuthToken: token }, sanitizeMemoryField);
    expect(line).not.toContain(token);
    expect(line).toContain("[REDACTED:credential]");
  });
});
