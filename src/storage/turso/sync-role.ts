/**
 * Process-local view of this process's Turso sync role, set by the coordinator
 * and read by the connection manager / diagnostics.
 *
 * This is deliberately separate from `sync-leader.ts` so `connection-manager`
 * can report/dispatch by role without importing the coordinator (which imports
 * the connection manager).
 */
export type TursoSyncRole = "disabled" | "follower" | "leader" | "suspended";

let role: TursoSyncRole = "disabled";

export function getTursoSyncRole(): TursoSyncRole {
  return role;
}

export function setTursoSyncRole(next: TursoSyncRole): void {
  role = next;
}

export function resetTursoSyncRole(): void {
  role = "disabled";
}
