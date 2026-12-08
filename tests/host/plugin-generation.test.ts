import { afterEach, describe, expect, it } from "bun:test";

describe("plugin generation handoff", () => {
  afterEach(async () => {
    const { resetPluginTursoRefsForTests } = await import("../../src/storage/turso/lifecycle.js");
    resetPluginTursoRefsForTests();
  });

  it("waits for the previous generation to release before the next claim", async () => {
    const {
      claimPluginTurso,
      releasePluginTurso,
      resetPluginTursoRefsForTests,
      closeTursoAndInvalidateCaches,
    } = await import("../../src/storage/turso/lifecycle.js");
    const { beginPluginGeneration, endPluginGeneration, resetPluginGenerationForTests } =
      await import("../../src/storage/turso/plugin-generation.js");

    await closeTursoAndInvalidateCaches();
    resetPluginTursoRefsForTests();
    resetPluginGenerationForTests();

    // Simulate an older package copy that still holds storage.
    await beginPluginGeneration();

    let nextClaimed = false;
    const nextClaim = claimPluginTurso().then(() => {
      nextClaimed = true;
    });

    await Promise.resolve();
    expect(nextClaimed).toBe(false);

    endPluginGeneration();
    await nextClaim;
    expect(nextClaimed).toBe(true);

    const closed = await releasePluginTurso();
    expect(closed).toBe(true);
  });

  it("allows concurrent sibling locations from the same package install without deadlocking", async () => {
    const { beginPluginGeneration, normalizePackageKey, resetPluginGenerationForTests } =
      await import("../../src/storage/turso/plugin-generation.js");

    resetPluginGenerationForTests();

    const loc1Key = normalizePackageKey("file:///pkg/opencode-mem/dist/plugin-refs.js?loc=1");
    const loc2Key = normalizePackageKey("file:///pkg/opencode-mem/dist/plugin-refs.js?loc=2");
    expect(loc1Key).toBe(loc2Key);

    const lease1 = await beginPluginGeneration(loc1Key);
    expect(lease1.joinedExisting).toBe(false);

    // Second module evaluation of the same install joins immediately.
    const lease2 = await beginPluginGeneration(loc2Key);
    expect(lease2.joinedExisting).toBe(true);

    // A genuinely different install (hot-reload) waits until BOTH sibling locations release.
    const nextVersionKey = normalizePackageKey("file:///pkg/opencode-mem-v2/dist/plugin-refs.js");
    let nextEntered = false;
    const nextPromise = beginPluginGeneration(nextVersionKey, { timeoutMs: 2000 }).then((lease) => {
      nextEntered = true;
      return lease;
    });

    await Promise.resolve();
    expect(nextEntered).toBe(false);

    lease1.release();
    await Promise.resolve();
    expect(nextEntered).toBe(false);

    lease2.release();
    const nextLease = await nextPromise;
    expect(nextEntered).toBe(true);
    expect(nextLease.joinedExisting).toBe(false);
    nextLease.release();
  });

  it("coalesces concurrent claimPluginTurso calls within the same module copy", async () => {
    const {
      claimPluginTurso,
      releasePluginTurso,
      pluginTursoRefCount,
      resetPluginTursoRefsForTests,
      closeTursoAndInvalidateCaches,
    } = await import("../../src/storage/turso/lifecycle.js");

    await closeTursoAndInvalidateCaches();
    resetPluginTursoRefsForTests();

    const [a, b, c] = await Promise.all([
      claimPluginTurso(),
      claimPluginTurso(),
      claimPluginTurso(),
    ]);
    expect(a.joinedExisting).toBe(false);
    expect(b.joinedExisting).toBe(false);
    expect(c.joinedExisting).toBe(false);
    expect(pluginTursoRefCount()).toBe(3);

    expect(await releasePluginTurso()).toBe(false);
    expect(await releasePluginTurso()).toBe(false);
    expect(await releasePluginTurso()).toBe(true);
    expect(pluginTursoRefCount()).toBe(0);
  });

  it("times out a cross-install handoff instead of deadlocking forever", async () => {
    const { beginPluginGeneration, resetPluginGenerationForTests } =
      await import("../../src/storage/turso/plugin-generation.js");

    resetPluginGenerationForTests();

    const oldLease = await beginPluginGeneration("file:///pkg/v1/plugin-refs.js");
    const started = Date.now();
    const newLease = await beginPluginGeneration("file:///pkg/v2/plugin-refs.js", {
      timeoutMs: 40,
    });
    expect(Date.now() - started).toBeGreaterThanOrEqual(30);
    expect(newLease.joinedExisting).toBe(false);

    // Late release of the old generation must not clobber the active v2 generation.
    oldLease.release();
    const siblingV2 = await beginPluginGeneration("file:///pkg/v2/plugin-refs.js");
    expect(siblingV2.joinedExisting).toBe(true);

    siblingV2.release();
    newLease.release();
  });
});
