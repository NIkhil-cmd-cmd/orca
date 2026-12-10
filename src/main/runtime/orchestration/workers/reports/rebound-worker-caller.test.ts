import { afterEach, describe, expect, it } from 'vitest'
import { OrchestrationDb } from '../../db/orchestration-db'
import {
  rebindRestartedWorkerTerminal,
  WORKER_RESTART_OFFERED_STAGE
} from '../../db/worker-dispatch/worker-restart-resume'
import type { paneConversation } from '../restart-resume/pane-runs-conversation'
import { resolveReboundWorkerCaller } from './rebound-worker-caller'

const BRIEF_HANDLE = 'term_brief'
const NEW_HANDLE = 'term_resumed'
const NEW_PANE = 'tab_new:leaf_new'
const NEW_PROCESS = 'pty-new:1'
const CONVERSATION = 'worker-conversation'

type PaneRows = ReturnType<Parameters<typeof paneConversation>[0]['getAgentStatusRowsForPane']>
type Terminal = { handle: string; paneKey: string; processIncarnation: string }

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
    handle: BRIEF_HANDLE,
    paneKey: 'tab_old:leaf_old',
    processIncarnation: 'pty-old:1',
    worktreeId: 'repo::/tmp/repo',
    setupState: 'not_applicable',
    effects: [],
    terminalOwnership: 'created'
  })
  db.markWorkerDispatchReady(dispatch.id)
  db.db
    .prepare('UPDATE worker_terminal_resources SET resume_session = ? WHERE owner_dispatch_id = ?')
    .run(
      JSON.stringify({
        agent: 'claude',
        providerSession: { key: 'session_id', id: CONVERSATION },
        connectionId: null
      }),
      dispatch.id
    )
  return { db, dispatchId: dispatch.id }
}

function reboundWorker(): { db: OrchestrationDb; dispatchId: string } {
  const worker = readyWorker()
  rebindRestartedWorkerTerminal(worker.db, {
    dispatchId: worker.dispatchId,
    handle: NEW_HANDLE,
    paneKey: NEW_PANE,
    processIncarnation: NEW_PROCESS
  })
  return worker
}

/** The terminals this runtime hosts, and the conversations its pane hooks reported (none: unknown). */
function runtime(
  terminals: readonly Terminal[] = [
    { handle: NEW_HANDLE, paneKey: NEW_PANE, processIncarnation: NEW_PROCESS }
  ],
  paneSessions: readonly string[] = []
) {
  const terminal = (handle: string) => terminals.find((t) => t.handle === handle)
  return {
    getExistingOrchestrationDb: () => db ?? null,
    getTerminalPaneKey: (handle: string) => terminal(handle)?.paneKey ?? null,
    getTerminalProcessIncarnation: (handle: string) => terminal(handle)?.processIncarnation ?? null,
    getAgentStatusRowsForPane: (): PaneRows =>
      paneSessions.map((id) => ({ providerSession: { key: 'session_id', id } }))
  }
}

const env = { terminalHandle: NEW_HANDLE, paneKey: NEW_PANE }

describe('resolveReboundWorkerCaller', () => {
  it('admits a worker whose agent never reported a conversation through its rebind receipt', () => {
    const { db: orchestrationDb, dispatchId } = reboundWorker()

    const rebound = resolveReboundWorkerCaller(runtime(), BRIEF_HANDLE, env)

    expect(rebound).toMatchObject({
      dispatchId,
      handle: NEW_HANDLE,
      paneKey: NEW_PANE,
      processIncarnation: NEW_PROCESS,
      consumerGeneration: orchestrationDb.getDispatchContextById(dispatchId)?.consumer_generation
    })
  })

  it('admits a worker whose own conversation reports from the pane', () => {
    reboundWorker()

    expect(
      resolveReboundWorkerCaller(runtime(undefined, [CONVERSATION]), BRIEF_HANDLE, env)
    ).toMatchObject({ handle: NEW_HANDLE })
  })

  it('refuses once another conversation runs in the rebound pane', () => {
    reboundWorker()

    expect(
      resolveReboundWorkerCaller(runtime(undefined, ['another-agent']), BRIEF_HANDLE, env)
    ).toBe('refused')
  })

  it('names nothing for an offered worker its pane has not rebound yet', () => {
    const { db: orchestrationDb, dispatchId } = readyWorker()
    orchestrationDb.db
      .prepare('UPDATE worker_dispatches SET stage = ? WHERE dispatch_id = ?')
      .run(WORKER_RESTART_OFFERED_STAGE, dispatchId)

    expect(
      resolveReboundWorkerCaller(runtime(undefined, [CONVERSATION]), BRIEF_HANDLE, env)
    ).toBeNull()
  })

  it('leaves a handle that still names a terminal as it is', () => {
    reboundWorker()
    const live = runtime([
      { handle: BRIEF_HANDLE, paneKey: 'tab_old:leaf_old', processIncarnation: 'pty-old:2' },
      { handle: NEW_HANDLE, paneKey: NEW_PANE, processIncarnation: NEW_PROCESS }
    ])

    expect(resolveReboundWorkerCaller(live, BRIEF_HANDLE, env)).toBeNull()
  })

  const refusals: { label: string; terminals?: Terminal[]; evidence?: typeof env }[] = [
    {
      label: 'a replacement process in the pane',
      terminals: [{ handle: NEW_HANDLE, paneKey: NEW_PANE, processIncarnation: 'pty-new:2' }],
      evidence: env
    },
    {
      label: 'the rebound terminal in another pane',
      terminals: [
        { handle: NEW_HANDLE, paneKey: 'tab_moved:leaf', processIncarnation: NEW_PROCESS }
      ],
      evidence: env
    },
    {
      label: 'env naming another terminal',
      evidence: { terminalHandle: 'term_x', paneKey: NEW_PANE }
    },
    {
      label: 'env naming another pane',
      evidence: { terminalHandle: NEW_HANDLE, paneKey: 'tab_x:y' }
    },
    { label: 'no env' }
  ]
  it.each(refusals)('refuses $label', ({ terminals, evidence }) => {
    reboundWorker()

    expect(resolveReboundWorkerCaller(runtime(terminals), BRIEF_HANDLE, evidence)).toBe('refused')
  })

  it.each([
    { label: 'settled', sql: `UPDATE dispatch_contexts SET status = 'completed'` },
    { label: 'released', sql: `UPDATE worker_terminal_resources SET release_state = 'requested'` }
  ])('refuses a Dispatch its coordinator $label', ({ sql }) => {
    reboundWorker().db.db.exec(sql)

    expect(resolveReboundWorkerCaller(runtime(), BRIEF_HANDLE, env)).toBe('refused')
  })

  it('keeps every earlier handle across repeated rebinds, each pinned to the latest binding', () => {
    const { db: orchestrationDb, dispatchId } = reboundWorker()
    const first = resolveReboundWorkerCaller(runtime(), BRIEF_HANDLE, env)
    rebindRestartedWorkerTerminal(orchestrationDb, {
      dispatchId,
      handle: 'term_second',
      paneKey: 'tab_second:leaf',
      processIncarnation: 'pty-second:1'
    })
    const second = runtime([
      { handle: 'term_second', paneKey: 'tab_second:leaf', processIncarnation: 'pty-second:1' }
    ])
    const secondEnv = { terminalHandle: 'term_second', paneKey: 'tab_second:leaf' }

    expect(first !== 'refused' && first?.current()).toBe(false)
    for (const handle of [BRIEF_HANDLE, NEW_HANDLE]) {
      expect(resolveReboundWorkerCaller(second, handle, secondEnv)).toMatchObject({
        dispatchId,
        handle: 'term_second',
        consumerGeneration: orchestrationDb.getDispatchContextById(dispatchId)?.consumer_generation
      })
    }
  })

  it('stops proving a pinned caller once an in-place rebind moves the same terminal on', () => {
    const { db: orchestrationDb, dispatchId } = reboundWorker()
    const terminals = [{ handle: NEW_HANDLE, paneKey: NEW_PANE, processIncarnation: NEW_PROCESS }]
    const pinned = resolveReboundWorkerCaller(runtime(terminals), BRIEF_HANDLE, env)
    rebindRestartedWorkerTerminal(orchestrationDb, {
      dispatchId,
      handle: NEW_HANDLE,
      paneKey: NEW_PANE,
      processIncarnation: NEW_PROCESS
    })

    expect(pinned !== 'refused' && pinned?.current()).toBe(false)
  })
})
