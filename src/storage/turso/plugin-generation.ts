/**
 * Process-wide handoff between package copies during an OpenCode hot-reload.
 *
 * Module-local Turso leases (#443) correctly isolate each install's connection
 * pool, but OpenCode v2's shared `serve --service` also evaluates a fresh copy
 * of the *same* package per open project location (`LocationServiceMap`).
 *
 * - Concurrent evaluations of the **same** package install (same normalized
 *   module URL, ignoring cache-busting query/hash) are sibling locations in one
 *   process: they share the active generation and increment its peer count
 *   instead of waiting on each other.
 * - A **different** package install (e.g. a hot-reload to a newer npm cache
 *   version) waits for the active generation to finish releasing — bounded by a
 *   timeout so a non-disposing sibling can never deadlock startup.
 *
 * Uses Symbol.for so every evaluated copy of this file shares one gate.
 */

const PLUGIN_GENERATION_KEY = Symbol.for("opencode-mem.plugin.generation");
const DEFAULT_HANDOFF_TIMEOUT_MS = 5_000;

export type PluginGenerationLease = {
  /** True when this caller joined an already-active generation with the same package key. */
  joinedExisting: boolean;
  /** Release this caller's slot in its generation (idempotent). */
  release: () => void;
};

type ActiveGeneration = {
  /** Normalized package key (URL without query/hash), or undefined for anonymous callers. */
  key: string | undefined;
  /** Number of live module evaluations sharing this generation. */
  activeCount: number;
  /** Resolves once activeCount drops to 0. */
  done: Promise<void>;
  resolveDone: () => void;
};

type PluginGenerationGate = {
  current: ActiveGeneration | null;
};

function generationGate(): PluginGenerationGate {
  const g = globalThis as typeof globalThis & {
    [PLUGIN_GENERATION_KEY]?: PluginGenerationGate;
  };
  if (!g[PLUGIN_GENERATION_KEY]) {
    g[PLUGIN_GENERATION_KEY] = { current: null };
  }
  return g[PLUGIN_GENERATION_KEY];
}

/**
 * Normalize a module URL by stripping query/hash so cache-busted per-location
 * evaluations of the same on-disk install share one package key, while a newer
 * npm cache install gets a distinct key.
 */
export function normalizePackageKey(moduleUrl: string): string {
  try {
    const url = new URL(moduleUrl);
    url.search = "";
    url.hash = "";
    return url.href;
  } catch {
    return moduleUrl;
  }
}

function createRelease(gate: PluginGenerationGate, gen: ActiveGeneration): () => void {
  let released = false;
  return () => {
    if (released) return;
    released = true;
    if (gen.activeCount > 0) {
      gen.activeCount -= 1;
    }
    if (gen.activeCount === 0) {
      if (gate.current === gen) {
        gate.current = null;
      }
      gen.resolveDone();
    }
  };
}

function waitWithTimeout(promise: Promise<void>, timeoutMs: number): Promise<void> {
  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
    return Promise.resolve();
  }
  return new Promise<void>((resolve) => {
    let settled = false;
    const finish = () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(finish, timeoutMs);
    timer.unref?.();
    promise.then(finish, finish);
  });
}

/**
 * Join the active generation if it matches `packageKey`, or wait (up to
 * `timeoutMs`) for a different prior package copy to finish closing storage,
 * then become the active generation.
 */
export async function beginPluginGeneration(
  packageKey?: string,
  options: { timeoutMs?: number } = {}
): Promise<PluginGenerationLease> {
  const gate = generationGate();
  const timeoutMs = options.timeoutMs ?? DEFAULT_HANDOFF_TIMEOUT_MS;

  const existing = gate.current;
  if (existing && packageKey !== undefined && existing.key === packageKey) {
    existing.activeCount += 1;
    return {
      joinedExisting: true,
      release: createRelease(gate, existing),
    };
  }

  if (existing) {
    await waitWithTimeout(existing.done, timeoutMs);
  }

  // Re-check after awaiting: a concurrent sibling with the same packageKey may
  // have already activated the new generation while we waited.
  const afterWait = gate.current;
  if (afterWait && packageKey !== undefined && afterWait.key === packageKey) {
    afterWait.activeCount += 1;
    return {
      joinedExisting: true,
      release: createRelease(gate, afterWait),
    };
  }

  let resolveDone!: () => void;
  const done = new Promise<void>((r) => {
    resolveDone = r;
  });
  const next: ActiveGeneration = {
    key: packageKey,
    activeCount: 1,
    done,
    resolveDone,
  };
  gate.current = next;

  return {
    joinedExisting: false,
    release: createRelease(gate, next),
  };
}

/**
 * Signal that the active package copy has closed its Turso pool.
 * Prefer calling `lease.release()` returned by {@link beginPluginGeneration};
 * this zero-arg helper remains for legacy callers and tests.
 */
export function endPluginGeneration(): void {
  const gate = generationGate();
  const current = gate.current;
  if (!current) return;
  if (current.activeCount > 0) {
    current.activeCount -= 1;
  }
  if (current.activeCount === 0) {
    gate.current = null;
    current.resolveDone();
  }
}

/** Test helper: clear the process-wide handoff gate. */
export function resetPluginGenerationForTests(): void {
  const g = globalThis as typeof globalThis & {
    [PLUGIN_GENERATION_KEY]?: PluginGenerationGate;
  };
  const prev = g[PLUGIN_GENERATION_KEY]?.current;
  g[PLUGIN_GENERATION_KEY] = { current: null };
  prev?.resolveDone();
}
