// Every handle a restart resume moved a Dispatch off, with the binding that rebind committed. A resumed
// worker's brief still names its first handle; only a handle recorded here can speak for the new terminal.
import type { OrchestrationDb } from '../orchestration-db'

export const WORKER_REBOUND_HANDLE_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS worker_rebound_handles (
  prior_handle        TEXT NOT NULL,
  dispatch_id         TEXT NOT NULL,
  -- The binding the latest rebind of this Dispatch committed; every row of the Dispatch follows it.
  terminal_handle     TEXT NOT NULL,
  pane_key            TEXT NOT NULL,
  process_incarnation TEXT NOT NULL,
  consumer_generation INTEGER NOT NULL,
  created_at          TEXT NOT NULL DEFAULT (datetime('now')),
  PRIMARY KEY (prior_handle, dispatch_id)
);
CREATE INDEX IF NOT EXISTS idx_worker_rebound_handles_dispatch
  ON worker_rebound_handles(dispatch_id);
`

export type WorkerReboundBinding = {
  dispatch_id: string
  terminal_handle: string
  pane_key: string
  process_incarnation: string
  consumer_generation: number
}

/**
 * Runs inside the rebind's own transaction. Each earlier handle of the Dispatch now names the new
 * binding, and the handle it moved off joins them; an in-place rebind under the same handle adds none.
 */
export function recordWorkerReboundHandle(
  db: OrchestrationDb,
  binding: WorkerReboundBinding & { priorHandle: string | null }
): void {
  const values = [
    binding.terminal_handle,
    binding.pane_key,
    binding.process_incarnation,
    binding.consumer_generation
  ]
  db.db
    .prepare(
      `UPDATE worker_rebound_handles
          SET terminal_handle = ?, pane_key = ?, process_incarnation = ?, consumer_generation = ?
        WHERE dispatch_id = ?`
    )
    .run(...values, binding.dispatch_id)
  if (binding.priorHandle && binding.priorHandle !== binding.terminal_handle) {
    db.db
      .prepare(
        `INSERT OR REPLACE INTO worker_rebound_handles
           (prior_handle, dispatch_id, terminal_handle, pane_key, process_incarnation,
            consumer_generation)
         VALUES (?, ?, ?, ?, ?, ?)`
      )
      .run(binding.priorHandle, binding.dispatch_id, ...values)
  }
}

/** The Dispatches a handle was rebound away from; more than one is never unambiguous. */
export function readWorkerReboundHandles(
  db: OrchestrationDb,
  priorHandle: string
): WorkerReboundBinding[] {
  return db.db
    .prepare(
      `SELECT dispatch_id, terminal_handle, pane_key, process_incarnation, consumer_generation
         FROM worker_rebound_handles WHERE prior_handle = ? LIMIT 2`
    )
    .all(priorHandle)
    .flatMap((row) =>
      typeof row.dispatch_id === 'string' &&
      typeof row.terminal_handle === 'string' &&
      typeof row.pane_key === 'string' &&
      typeof row.process_incarnation === 'string' &&
      typeof row.consumer_generation === 'number'
        ? [
            {
              dispatch_id: row.dispatch_id,
              terminal_handle: row.terminal_handle,
              pane_key: row.pane_key,
              process_incarnation: row.process_incarnation,
              consumer_generation: row.consumer_generation
            }
          ]
        : []
    )
}
