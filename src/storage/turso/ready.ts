import { runLegacyTursoMigration } from "./legacy-migrator.js";
import { runDatabaseEncryptionMigration } from "./encryption-migrator.js";
import { tursoShardManager } from "./shard-manager.js";
import { startTursoSync } from "./sync-coordinator.js";
import { log } from "../../shared/logger.js";

let initPromise: Promise<void> | null = null;
let isReady = false;

export async function ensureTursoReady(): Promise<void> {
  if (isReady) return;
  if (initPromise) return initPromise;

  initPromise = (async () => {
    try {
      const { recoverInterruptedEncryptSwaps } = await import("./encryption-migrator.js");
      await recoverInterruptedEncryptSwaps();
      // Converts legacy libSQL/DiskANN shards (also recovers interrupted re-embed swaps).
      await runLegacyTursoMigration();
      await runDatabaseEncryptionMigration();
      const { shardPathMigrationService } =
        await import("../../memory/shard-path-migration-service.js");
      await shardPathMigrationService.recoverInterruptedSwap();
      await tursoShardManager.getAllShards("user", "");
      // Sync (if configured) only starts after local migrations and shard
      // discovery so first-enable sees every existing file. Ship-dark: this is
      // a no-op when tursoSyncUrl/tursoSyncAuthToken are unset.
      try {
        await startTursoSync();
      } catch (error) {
        // Sync must never take local storage down; log with rollback context.
        log("Turso Cloud sync failed to start; continuing local-only", {
          error: error instanceof Error ? error.message : String(error),
        });
      }
      isReady = true;
    } catch (error) {
      initPromise = null;
      log("Turso ready gate failed", { error: String(error) });
      throw error;
    }
  })();

  return initPromise;
}

export function resetTursoReady(): void {
  isReady = false;
  initPromise = null;
}
