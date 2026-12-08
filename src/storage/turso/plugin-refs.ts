/**
 * Lease count for live plugin instances that share this module's Turso pool.
 *
 * OpenCode Desktop hosts several sessions in one process; each session may load
 * its own plugin instance from the same package evaluation. Disposing one must
 * not close the shared Turso pool while siblings from this copy are alive (#443).
 *
 * The counter is module-scoped on purpose. A host hot-reload of a newer package
 * install evaluates a second copy of this module with its own counter and pool.
 * A process-wide Symbol.for lease would let the new copy's retain keep the old
 * copy from closing, leaving stale -shm/-tshm handles mapped while the new
 * engine opens the same paths.
 *
 * Crossing package copies is handled separately by `plugin-generation.ts`:
 * - Sibling locations from the same package install share a generation and do
 *   not block each other.
 * - A newer package install waits (bounded) for the previous install to finish
 *   closing storage before its first claim (0→1) proceeds.
 *
 * Kept free of manager imports so `index.ts` can retain without pulling the
 * full Turso lifecycle graph at module load.
 */
import {
  beginPluginGeneration,
  normalizePackageKey,
  type PluginGenerationLease,
} from "./plugin-generation.js";

type PluginTursoRefs = { count: number };

const pluginTursoRefsState: PluginTursoRefs = { count: 0 };
const PLUGIN_PACKAGE_KEY = normalizePackageKey(import.meta.url);

/** Active generation lease held by this module copy while refs.count > 0. */
let generationLease: PluginGenerationLease | null = null;

/** Coalesces concurrent 0→1 claims within the same module evaluation. */
let claimInFlight: Promise<boolean> | null = null;

function pluginTursoRefs(): PluginTursoRefs {
  return pluginTursoRefsState;
}

/**
 * Claim a lease, joining any live sibling location of the same package install
 * or waiting for a previous package install to release storage when this is the
 * first live instance of the current module evaluation.
 *
 * @returns `{ joinedExisting }` — true when another location of this package is
 *   already live in this process (so cross-process storage handoff can be skipped).
 */
export async function claimPluginTurso(): Promise<{ joinedExisting: boolean }> {
  const refs = pluginTursoRefs();
  if (refs.count > 0) {
    refs.count += 1;
    return { joinedExisting: true };
  }

  if (!claimInFlight) {
    claimInFlight = (async () => {
      const lease = await beginPluginGeneration(PLUGIN_PACKAGE_KEY);
      generationLease = lease;
      return lease.joinedExisting;
    })().finally(() => {
      claimInFlight = null;
    });
  }

  const joinedExisting = await claimInFlight;
  refs.count += 1;
  return { joinedExisting };
}

/**
 * Synchronous retain for tests / callers that already waited on the generation
 * gate. Prefer {@link claimPluginTurso} at plugin startup.
 */
export function retainPluginTurso(): void {
  pluginTursoRefs().count += 1;
}

/**
 * Drop one plugin-instance lease.
 * @returns `true` when the caller should close this module's Turso pool
 *   (last live instance, or no retain was recorded — tests / direct close)
 */
export function releasePluginTursoLease(): boolean {
  const refs = pluginTursoRefs();
  if (refs.count > 0) {
    refs.count -= 1;
    return refs.count === 0;
  }
  // No retain recorded (tests calling memoryClient.close() directly) — close.
  return true;
}

/** After the pool is closed, release the process-wide generation handoff. */
export function releasePluginGenerationIfHeld(): void {
  const lease = generationLease;
  generationLease = null;
  lease?.release();
}

/** Current live plugin-instance lease count (test / diagnostics). */
export function pluginTursoRefCount(): number {
  return pluginTursoRefs().count;
}

/** Reset lease count without touching connections (tests). */
export function resetPluginTursoRefsForTests(): void {
  pluginTursoRefs().count = 0;
  generationLease = null;
  claimInFlight = null;
}
