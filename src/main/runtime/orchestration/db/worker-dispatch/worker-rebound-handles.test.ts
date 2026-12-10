import { afterEach, describe, expect, it } from 'vitest'
import { OrchestrationDb } from '../orchestration-db'
import { rebindRestartedWorkerTerminal } from './worker-restart-resume'
import { readWorkerReboundHandles } from './worker-rebound-handles'

let db: OrchestrationDb | undefined
afterEach(() => db?.close())

function readyWorker(): { db: OrchestrationDb; dispatchId: string } {
  db = new OrchestrationDb(':memory:')
  const run = db.createRun({
    objective: 'reboot',
    coordinatorHandle: 'term_coordinator',
    coordinatorPaneKey: 'tab_c:leaf_c'
  })
  const task = db.createTask({ spec: 'keep working', runId: run.id })
  const { dispatch } = db.createStartingWorkerDispatch({
    creator: { kind: 'system' },
    maxDepth: Number.MAX_SAFE_INTEGER,
    taskId: task.id,
    startOptions: { topology: 'current', agent: 'claude' }
  })
  db.prepareStartingWorkerAuthority({
    dispatchId: dispatch.id,
    handle: 'term_brief',
    paneKey: 'tab_a:leaf_a',
    processIncarnation: 'pty-a:1',
    worktreeId: 'repo::/tmp/repo',
    setupState: 'not_applicable',
    effects: [],
    terminalOwnership: 'created'
  })
  db.markWorkerDispatchReady(dispatch.id)
  return { db, dispatchId: dispatch.id }
}

function rebind(
  orchestrationDb: OrchestrationDb,
  dispatchId: string,
  handle: string,
  processIncarnation: string
): boolean {
  return rebindRestartedWorkerTerminal(orchestrationDb, {
    dispatchId,
    handle,
    paneKey: `tab_${handle}:leaf`,
    processIncarnation
  })
}

describe('worker rebound handles', () => {
  it('keeps every handle a Dispatch was rebound off, each naming its latest binding', () => {
    const { db: orchestrationDb, dispatchId } = readyWorker()

    expect(rebind(orchestrationDb, dispatchId, 'term_first', 'pty-b:1')).toBe(true)
    expect(rebind(orchestrationDb, dispatchId, 'term_second', 'pty-c:1')).toBe(true)

    const generation = orchestrationDb.getDispatchContextById(dispatchId)?.consumer_generation
    const latest = {
      dispatch_id: dispatchId,
      terminal_handle: 'term_second',
      pane_key: 'tab_term_second:leaf',
      process_incarnation: 'pty-c:1',
      consumer_generation: generation
    }
    expect(readWorkerReboundHandles(orchestrationDb, 'term_brief')).toEqual([latest])
    expect(readWorkerReboundHandles(orchestrationDb, 'term_first')).toEqual([latest])
    expect(readWorkerReboundHandles(orchestrationDb, 'term_second')).toEqual([])
  })

  it('moves earlier handles along with an in-place rebind that keeps its handle', () => {
    const { db: orchestrationDb, dispatchId } = readyWorker()
    rebind(orchestrationDb, dispatchId, 'term_first', 'pty-b:1')

    expect(rebind(orchestrationDb, dispatchId, 'term_first', 'pty-b:2')).toBe(true)

    expect(readWorkerReboundHandles(orchestrationDb, 'term_brief')).toEqual([
      expect.objectContaining({
        terminal_handle: 'term_first',
        process_incarnation: 'pty-b:2',
        consumer_generation: orchestrationDb.getDispatchContextById(dispatchId)?.consumer_generation
      })
    ])
    expect(readWorkerReboundHandles(orchestrationDb, 'term_first')).toEqual([])
  })

  it('records nothing for a rebind its settled Dispatch refused', () => {
    const { db: orchestrationDb, dispatchId } = readyWorker()
    orchestrationDb.db
      .prepare(`UPDATE dispatch_contexts SET status = 'completed' WHERE id = ?`)
      .run(dispatchId)

    expect(rebind(orchestrationDb, dispatchId, 'term_first', 'pty-b:1')).toBe(false)

    expect(readWorkerReboundHandles(orchestrationDb, 'term_brief')).toEqual([])
  })
})
