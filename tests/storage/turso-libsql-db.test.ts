import { afterEach, describe, expect, it } from "bun:test";
import { createClient, type Client } from "@libsql/client";
import { connect } from "@tursodatabase/database";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { LibsqlDb } from "../../src/storage/turso/libsql-db.js";
import { TursoDb } from "../../src/storage/turso/turso-db.js";
import { cleanupTursoTestDirectory } from "./turso-test-utils.js";

const PARITY_TIMEOUT = 15000;
const parityTest = (name: string, fn: () => void | Promise<void>) => it(name, fn, PARITY_TIMEOUT);

/**
 * Two engines report the same logical values differently: turso uses JS numbers
 * where libsql uses bigint for rowids, and blobs may be Uint8Array or
 * ArrayBuffer. Normalize before comparing so a real semantic mismatch stands out.
 */
function normalize(value: unknown): unknown {
  if (typeof value === "bigint") return Number(value);
  if (value instanceof ArrayBuffer) return Array.from(new Uint8Array(value));
  if (ArrayBuffer.isView(value)) {
    return Array.from(new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
  }
  if (Array.isArray(value)) return value.map(normalize);
  if (value && typeof value === "object") {
    const record: Record<string, unknown> = {};
    for (const [key, entry] of Object.entries(value)) {
      if (entry === undefined) continue;
      record[key] = normalize(entry);
    }
    return record;
  }
  return value;
}

const VECTOR_JSON = JSON.stringify([1, 2, 3]);

describe("libsql storage adapter parity", () => {
  let baseDir: string;

  afterEach(async () => {
    await cleanupTursoTestDirectory(baseDir);
  });

  async function openEngines() {
    baseDir = mkdtempSync(join(tmpdir(), "libsql-parity-"));
    const turso = new TursoDb(await connect(join(baseDir, "turso.db")));
    const libsql = new LibsqlDb(
      createClient({ url: `file:${join(baseDir, "libsql.db")}`, concurrency: 1 })
    );
    return {
      turso,
      libsql,
      async close() {
        await turso.close();
        await libsql.close();
      },
    };
  }

  parityTest("matches TursoDb for execute/get/all/run with positional and named args", async () => {
    const engines = await openEngines();
    const { turso, libsql } = engines;
    try {
      const results: Record<string, { turso: unknown; libsql: unknown }> = {};
      for (const [name, db] of [
        ["turso", turso],
        ["libsql", libsql],
      ] as const) {
        const observed: unknown[] = [];
        observed.push(
          await db.execute(
            `CREATE TABLE probe (
              id INTEGER PRIMARY KEY,
              name TEXT NOT NULL,
              n INTEGER,
              vec F32_BLOB(3)
            )`
          )
        );
        observed.push(
          await db.execute(`INSERT INTO probe (name, n, vec) VALUES (?, ?, vector32(?))`, [
            "a",
            7,
            VECTOR_JSON,
          ])
        );
        observed.push(
          await db.execute(`INSERT INTO probe (name, n) VALUES (:name, :n)`, {
            name: "b",
            n: 8,
          })
        );
        observed.push(
          await db.all(
            `SELECT id, name, n, vector_extract(vec) AS extracted
             FROM probe WHERE vec IS NOT NULL ORDER BY id`
          )
        );
        observed.push(await db.get(`SELECT * FROM probe WHERE name = :name`, { name: "b" }));
        observed.push(await db.run(`UPDATE probe SET n = ? WHERE id = ?`, [99, 1]));
        observed.push(await db.execute(`SELECT id, name FROM probe WHERE id = ?`, [1]));
        observed.push(await db.execute(`SELECT id, name FROM probe WHERE id = ?`, [999]));
        observed.push(await db.all(`SELECT vec FROM probe WHERE vec IS NOT NULL`));
        results[name] = { turso: observed };
      }

      expect(normalize(results.libsql?.turso)).toEqual(normalize(results.turso?.turso));
    } finally {
      await engines.close();
    }
  });

  parityTest("matches TursoDb batch semantics for write and read modes", async () => {
    const engines = await openEngines();
    const { turso, libsql } = engines;
    try {
      const observed: Record<string, unknown> = {};
      for (const [name, db] of [
        ["turso", turso],
        ["libsql", libsql],
      ] as const) {
        await db.execute(`CREATE TABLE probe (id INTEGER PRIMARY KEY, name TEXT, n INTEGER)`);
        const write = await db.batch(
          [
            { sql: `INSERT INTO probe (name, n) VALUES (?, ?)`, args: ["a", 1] },
            { sql: `SELECT COUNT(*) AS count FROM probe` },
            { sql: `UPDATE probe SET n = ? WHERE name = ?`, args: [2, "a"] },
            { sql: `INSERT INTO probe (name, n) VALUES (:name, :n)`, args: { name: "b", n: 3 } },
          ],
          "write"
        );
        const read = await db.batch([{ sql: `SELECT COUNT(*) AS count FROM probe` }], "read");
        await db.execute(`CREATE TABLE blobs (id INTEGER PRIMARY KEY, b BLOB)`);
        const blob = await db.execute(`INSERT INTO blobs (b) VALUES (?)`, [
          new Uint8Array([0, 1, 255]),
        ]);
        const hex = await db.all(`SELECT hex(b) AS h, length(b) AS l FROM blobs`);
        observed[name] = { write, read, blob, hex };
      }

      expect(normalize(observed.libsql)).toEqual(normalize(observed.turso));
    } finally {
      await engines.close();
    }
  });

  parityTest("matches TursoDb transaction semantics, including rollback on throw", async () => {
    const engines = await openEngines();
    const { turso, libsql } = engines;
    try {
      const observed: Record<string, unknown> = {};
      for (const [name, db] of [
        ["turso", turso],
        ["libsql", libsql],
      ] as const) {
        await db.execute(`CREATE TABLE probe (id INTEGER PRIMARY KEY, name TEXT, n INTEGER)`);

        const committed = await db.transaction("write", async (tx) => {
          const inserted = await tx.execute(`INSERT INTO probe (name, n) VALUES (?, ?)`, ["a", 1]);
          const row = await tx.get(`SELECT * FROM probe WHERE name = ?`, ["a"]);
          const rows = await tx.all(`SELECT name, n FROM probe ORDER BY id`);
          const changes = await tx.run(`UPDATE probe SET n = ? WHERE name = ?`, [5, "a"]);
          const selected = await tx.execute(`SELECT name FROM probe WHERE n = ?`, [5]);
          return { inserted, row, rows, changes, selected };
        });
        const afterCommit = await db.all(`SELECT name, n FROM probe ORDER BY id`);

        let rolledBack = false;
        try {
          await db.transaction("write", async (tx) => {
            await tx.execute(`INSERT INTO probe (name, n) VALUES (?, ?)`, ["rollback", 0]);
            throw new Error("boom");
          });
        } catch {
          rolledBack = true;
        }
        const afterRollback = await db.all(`SELECT name FROM probe ORDER BY id`);

        const readTx = await db.transaction("read", async (tx) =>
          tx.all(`SELECT COUNT(*) AS count FROM probe`)
        );

        observed[name] = { committed, afterCommit, rolledBack, afterRollback, readTx };
      }

      expect(normalize(observed.libsql)).toEqual(normalize(observed.turso));
    } finally {
      await engines.close();
    }
  });

  parityTest("passes F32_BLOB and Uint8Array args through without coercion", async () => {
    const engines = await openEngines();
    const { turso, libsql } = engines;
    try {
      const observed: Record<string, unknown> = {};
      for (const [name, db] of [
        ["turso", turso],
        ["libsql", libsql],
      ] as const) {
        await db.execute(`CREATE TABLE vecs (id INTEGER PRIMARY KEY, vec F32_BLOB(3))`);
        await db.execute(`INSERT INTO vecs (vec) VALUES (vector32(?))`, [VECTOR_JSON]);
        await db.execute(`CREATE TABLE blobs (id INTEGER PRIMARY KEY, b BLOB)`);
        await db.execute(`INSERT INTO blobs (b) VALUES (?)`, [new Uint8Array([9, 8, 7])]);
        observed[name] = {
          extracted: await db.all(
            `SELECT id, vector_extract(vec) AS extracted FROM vecs WHERE vec IS NOT NULL`
          ),
          raw: await db.all(`SELECT vec FROM vecs WHERE vec IS NOT NULL`),
          blob: await db.all(`SELECT hex(b) AS h, length(b) AS l FROM blobs`),
        };
      }

      expect(normalize(observed.libsql)).toEqual(normalize(observed.turso));
    } finally {
      await engines.close();
    }
  });
});

describe("libsql storage adapter close", () => {
  type FakeResult = {
    columns: string[];
    columnTypes: string[];
    rows: unknown[];
    rowsAffected: number;
    lastInsertRowid?: bigint;
  };

  function emptyResult(rows: unknown[] = [], columns: string[] = []): FakeResult {
    return { columns, columnTypes: columns.map(() => ""), rows, rowsAffected: 0 };
  }

  function fakeClient(options: {
    sync?: () => Promise<{ frame_no: number; frames_synced: number }>;
    calls: string[];
  }): Client {
    return {
      execute: async (statement: string | { sql: string }) => {
        const sql = typeof statement === "string" ? statement : statement.sql;
        options.calls.push(sql);
        if (/wal_checkpoint/i.test(sql)) {
          return emptyResult(
            [{ busy: 0, log: 1, checkpointed: 1 }],
            ["busy", "log", "checkpointed"]
          );
        }
        return emptyResult();
      },
      sync: async () => {
        options.calls.push("sync");
        if (options.sync) return options.sync();
        return { frame_no: 1, frames_synced: 0 };
      },
      close: () => {
        options.calls.push("close");
      },
      closed: false,
      protocol: "file",
    } as unknown as Client;
  }

  it("syncs, checkpoints, then closes when syncOnClose is enabled", async () => {
    const calls: string[] = [];
    const db = new LibsqlDb(fakeClient({ calls }), { syncOnClose: true });

    await db.close();

    expect(calls).toEqual(["sync", "PRAGMA wal_checkpoint(TRUNCATE)", "close"]);
  });

  it("checkpoints and closes without syncing by default", async () => {
    const calls: string[] = [];
    const db = new LibsqlDb(fakeClient({ calls }));

    await db.close();

    expect(calls).toEqual(["PRAGMA wal_checkpoint(TRUNCATE)", "close"]);
  });

  it("never throws when the final sync or checkpoint fails", async () => {
    const calls: string[] = [];
    const db = new LibsqlDb(
      fakeClient({
        calls,
        sync: async () => {
          throw new Error("network down");
        },
      }),
      { syncOnClose: true }
    );

    await db.close();

    expect(calls).toContain("sync");
    expect(calls).toContain("close");
  });

  it("never throws when the client methods throw synchronously", async () => {
    const calls: string[] = [];
    const client = {
      execute: () => {
        throw new Error("checkpoint exploded");
      },
      sync: () => {
        throw new Error("sync exploded");
      },
      close: () => {
        calls.push("close");
      },
      closed: false,
      protocol: "file",
    } as unknown as Client;

    await new LibsqlDb(client, { syncOnClose: true }).close();

    expect(calls).toEqual(["close"]);
  });

  it("closeSync closes the client without async work", () => {
    const calls: string[] = [];
    new LibsqlDb(fakeClient({ calls }), { syncOnClose: true }).closeSync();

    expect(calls).toEqual(["close"]);
  });
});
