import type {
  Client,
  InArgs,
  ResultSet as LibsqlResultSet,
  Row as LibsqlRow,
  Transaction as LibsqlTransaction,
} from "@libsql/client";
import { safeLog } from "../../shared/logger.js";
import type { ResultSet, SqlArgs, SqlValue, TursoTx } from "./turso-db.js";

type Row = Record<string, unknown>;

/**
 * Mirrors the private helper in `turso-db.ts`: the native turso engine routes a
 * statement to `all()` vs `run()` on the same regex, so the libsql adapter must
 * agree on what counts as a row-returning statement to keep results identical.
 */
function isReadQuery(sql: string): boolean {
  return /^\s*(SELECT|WITH)\b/i.test(sql) || /^\s*PRAGMA\s+[^=;]+$/i.test(sql.trim());
}

function normalizeArgs(args?: SqlArgs): SqlValue[] | Record<string, SqlValue> {
  if (!args) return [];
  return args;
}

/**
 * libsql takes a single `{ sql, args }` object. Passing an empty arg array/object
 * is harmless but noisy in traces, so omit args when nothing is bound.
 */
function toStatement(sql: string, args?: SqlArgs): { sql: string; args?: InArgs } {
  const normalized = normalizeArgs(args);
  if (Array.isArray(normalized)) {
    return normalized.length === 0 ? { sql } : { sql, args: normalized as InArgs };
  }
  return Object.keys(normalized).length === 0 ? { sql } : { sql, args: normalized as InArgs };
}

/**
 * libsql returns array/object hybrid rows. Callers of `TursoDb` get plain
 * records keyed by column name, so unwrap them the same way. BLOB values come
 * back as `ArrayBuffer` (turso returns `Uint8Array`); consumers already handle
 * both in `vector-utils.ts`, and args are never coerced on the way in.
 */
function toRow(row: LibsqlRow, columns: string[]): Row {
  const record: Row = {};
  for (let index = 0; index < columns.length; index += 1) {
    const column = columns[index];
    if (column === undefined) continue;
    record[column] = row[index] ?? null;
  }
  return record;
}

function rowsFromResult(result: LibsqlResultSet): Row[] {
  return result.rows.map((row) => toRow(row, result.columns));
}

/** Same shape as `TursoDb.execute`'s read-path helper. */
function statementToResultSet(
  rows: Row[],
  rowsAffected = 0,
  lastInsertRowid?: number | bigint
): ResultSet {
  const columns = rows[0] ? Object.keys(rows[0]) : [];
  return {
    columns,
    columnTypes: columns.map(() => ""),
    rows,
    rowsAffected,
    lastInsertRowid,
  };
}

/** Same shape as `TursoDb.batch`'s result mapping (engine-provided columns). */
function batchResultSet(result: LibsqlResultSet, includeLastInsertRowid: boolean): ResultSet {
  return {
    columns: result.columns ?? [],
    columnTypes: result.columnTypes ?? [],
    rows: rowsFromResult(result),
    rowsAffected: Number(result.rowsAffected ?? 0),
    lastInsertRowid: includeLastInsertRowid ? result.lastInsertRowid : undefined,
  };
}

/** Turso's native batch only reports a rowid for insert-shaped statements. */
const INSERT_STATEMENT_RE = /^\s*(INSERT|REPLACE)\b/i;

class LibsqlTxAdapter implements TursoTx {
  constructor(private readonly tx: LibsqlTransaction) {}

  async execute(
    statement: { sql: string; args?: SqlArgs } | string,
    args?: SqlArgs
  ): Promise<ResultSet> {
    const sql = typeof statement === "string" ? statement : statement.sql;
    const bind = typeof statement === "string" ? args : statement.args;
    const result = await this.tx.execute(toStatement(sql, bind));
    if (isReadQuery(sql)) {
      return statementToResultSet(rowsFromResult(result));
    }
    return statementToResultSet([], Number(result.rowsAffected ?? 0), result.lastInsertRowid);
  }

  async run(sql: string, args?: SqlArgs): Promise<number> {
    const result = await this.tx.execute(toStatement(sql, args));
    return Number(result.rowsAffected ?? 0);
  }

  async get<T extends Row = Row>(sql: string, args?: SqlArgs): Promise<T | null> {
    const rows = rowsFromResult(await this.tx.execute(toStatement(sql, args)));
    return (rows[0] as T | undefined) ?? null;
  }

  async all<T extends Row = Row>(sql: string, args?: SqlArgs): Promise<T[]> {
    return rowsFromResult(await this.tx.execute(toStatement(sql, args))) as T[];
  }
}

/**
 * Upper bound for shutdown-time work. Mirrors `TursoDb`: the host SIGTERMs and
 * SIGKILLs after ~5s, so a stuck push/checkpoint must not consume the budget.
 */
const CHECKPOINT_TIMEOUT_MS = 1500;
const SYNC_TIMEOUT_MS = 2000;

export interface LibsqlDbOptions {
  /**
   * Push local frames to the Turso Cloud replica before closing. Enable only
   * when the underlying client was created with `syncUrl`/`authToken`.
   */
  syncOnClose?: boolean;
  /**
   * Fold the WAL into the main file before closing. Sync rounds must pass
   * `false`: the leader never checkpoints or truncates `-wal` while followers
   * may hold the WAL open through `-tshm` (issue #435).
   */
  checkpointOnClose?: boolean;
  checkpointTimeoutMs?: number;
  syncTimeoutMs?: number;
}

/**
 * `TursoDb` surface backed by `@libsql/client` for the Turso Cloud
 * embedded-replica path. Public methods match `TursoDb` exactly; the libsql
 * client has no native `run`/`get`/`all`, so those are derived from `execute`.
 */
export class LibsqlDb {
  constructor(
    private readonly client: Client,
    private readonly options: LibsqlDbOptions = {}
  ) {}

  async execute(sql: string, args?: SqlArgs): Promise<ResultSet> {
    const result = await this.client.execute(toStatement(sql, args));
    if (isReadQuery(sql)) {
      return statementToResultSet(rowsFromResult(result));
    }
    return statementToResultSet([], Number(result.rowsAffected ?? 0), result.lastInsertRowid);
  }

  async batch(
    statements: Array<{ sql: string; args?: SqlArgs }>,
    mode: "write" | "read" = "write"
  ): Promise<ResultSet[]> {
    // `write` maps to BEGIN IMMEDIATE, same as turso's "immediate". `read`
    // stays "deferred" for parity with TursoDb (not libsql's READONLY mode).
    const batchMode = mode === "read" ? "deferred" : "write";
    const results = await this.client.batch(
      statements.map((statement) => toStatement(statement.sql, statement.args)),
      batchMode
    );
    return results.map((result, index) =>
      batchResultSet(result, INSERT_STATEMENT_RE.test(statements[index]?.sql ?? ""))
    );
  }

  async get<T extends Row = Row>(sql: string, args?: SqlArgs): Promise<T | null> {
    const rows = rowsFromResult(await this.client.execute(toStatement(sql, args)));
    return (rows[0] as T | undefined) ?? null;
  }

  async all<T extends Row = Row>(sql: string, args?: SqlArgs): Promise<T[]> {
    return rowsFromResult(await this.client.execute(toStatement(sql, args))) as T[];
  }

  async run(sql: string, args?: SqlArgs): Promise<number> {
    const result = await this.client.execute(toStatement(sql, args));
    return Number(result.rowsAffected ?? 0);
  }

  async transaction<T>(mode: "write" | "read", fn: (tx: TursoTx) => Promise<T>): Promise<T> {
    // Match TursoDb's mapping: write -> immediate, read -> deferred.
    const txnMode = mode === "read" ? "deferred" : "write";
    const tx = await this.client.transaction(txnMode);
    try {
      const result = await fn(new LibsqlTxAdapter(tx));
      await tx.commit();
      return result;
    } catch (error) {
      try {
        await tx.rollback();
      } catch {
        // The transaction may already be closed by a failed commit.
      }
      throw error;
    } finally {
      try {
        tx.close();
      } catch {
        // already committed/rolled back
      }
    }
  }

  /** Bounded sync that always drains the native operation before returning. */
  private async runSync(
    timeoutMs: number
  ): Promise<{ frame_no?: number; frames_synced?: number } | undefined> {
    const sync = this.client.sync();
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        sync,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error(`timed out after ${timeoutMs}ms`)), timeoutMs);
        }),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      // Never close the client while the native sync is still in flight.
      await sync.catch(() => {});
    }
  }

  /**
   * Push/pull the embedded replica once. Used by the leader's gated sync
   * rounds (which drive the cadence themselves and pass no `syncInterval`).
   * Throws on network/sync failure; callers decide whether to continue.
   */
  async sync(options: { timeoutMs?: number } = {}): Promise<{
    frame_no?: number;
    frames_synced?: number;
  }> {
    return (await this.runSync(options.timeoutMs ?? this.syncTimeoutMs)) ?? {};
  }

  /** Push the local replica to Turso Cloud. Never throws. */
  private async syncBeforeClose(): Promise<void> {
    try {
      const result = await this.runSync(this.syncTimeoutMs);
      safeLog("Libsql replica sync before close", {
        frame_no: result?.frame_no,
        frames_synced: result?.frames_synced,
      });
    } catch (error) {
      // Includes SyncNotSupported for a plain file client and network failures.
      safeLog("Libsql replica sync before close failed", { error: String(error) });
    }
  }

  /** Fold the WAL into the main file. Never throws. */
  private async checkpointBeforeClose(): Promise<void> {
    let checkpoint: Promise<LibsqlResultSet>;
    try {
      checkpoint = this.client.execute("PRAGMA wal_checkpoint(TRUNCATE)");
    } catch (error) {
      safeLog("Libsql WAL checkpoint before close failed", { error: String(error) });
      return;
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const result = await Promise.race([
        checkpoint,
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () => reject(new Error(`timed out after ${this.checkpointTimeoutMs}ms`)),
            this.checkpointTimeoutMs
          );
        }),
      ]);
      const row = result.rows[0];
      safeLog("Libsql WAL checkpoint before close", {
        busy: row?.busy,
        log: row?.log,
        checkpointed: row?.checkpointed,
      });
    } catch (error) {
      safeLog("Libsql WAL checkpoint before close failed", { error: String(error) });
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      await checkpoint.catch(() => {});
    }
  }

  async close(): Promise<void> {
    if (this.options.syncOnClose) {
      await this.syncBeforeClose();
    }
    if (this.options.checkpointOnClose !== false) {
      await this.checkpointBeforeClose();
    }
    try {
      this.client.close();
    } catch (error) {
      safeLog("Libsql close failed", { error: String(error) });
    }
  }

  /**
   * Close without the async sync/checkpoint, for the synchronous `exit`
   * handler where continuations never run. libsql's `close()` is synchronous.
   */
  closeSync(): void {
    try {
      this.client.close();
    } catch (error) {
      safeLog("Libsql sync close failed", { error: String(error) });
    }
  }

  private get checkpointTimeoutMs(): number {
    return this.options.checkpointTimeoutMs ?? CHECKPOINT_TIMEOUT_MS;
  }

  private get syncTimeoutMs(): number {
    return this.options.syncTimeoutMs ?? SYNC_TIMEOUT_MS;
  }
}
