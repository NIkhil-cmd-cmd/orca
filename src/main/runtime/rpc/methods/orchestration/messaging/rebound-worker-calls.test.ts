// A reboot or terminal daemon loss rebinds a terminal worker's Dispatch to the terminal its conversation
// resumed in, while its brief still names the old handle. Only a recorded rebind lets that handle act,
// pinned to the exact binding it recorded for the whole call.
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { RpcContext } from '../../../core'
import type { OrchestrationDb } from '../../../../orchestration/db/orchestration-db'
import type { OrcaRuntimeService } from '../../../../orca-runtime'
import { rebindRestartedWorkerTerminal } from '../../../../orchestration/db/worker-dispatch/worker-restart-resume'
import { MessageWake } from '../../../../orchestration/mailbox/runtime-message-waiters'
import { RpcDispatcher } from '../../../dispatcher'
import { ORCHESTRATION_METHODS } from '../orchestration'
import { ORCHESTRATION_CONTRACT_VERSION } from '../../../../../../shared/orchestration/orchestration-runtime-capabilities'
import { createOrchestrationRpcHarness } from '../rpc-test-harness'
import { createRootDispatch } from '../../../../orchestration/db/root-dispatch-test-fixture'

// Local placement stands in for its waits (workspace, launch, preflight), then binds the helper's
// Task as every local start does first; the test moves the worker during that wait.
const placement = vi.hoisted(() => ({ wait: async (): Promise<void> => {} }))
vi.mock('../worker/start/local-worker-start', async (original) => ({
  ...(await original<object>()),
  startLocalWorker: async (args: { bindRun: () => unknown }) => {
    await placement.wait()
    args.bindRun()
    return undefined
  }
}))

// A follow-up's placement stands in for its terminal inspection, then takes the last admission
// check before it would close the settled worker's leftover shell.
const followUpShell = vi.hoisted(() => ({ released: false }))
vi.mock('../worker/follow-up/worker-follow-up-choice', async (original) => ({
  ...(await original<object>()),
  chooseWorkerFollowUpPlacement: async (
    _runtime: unknown,
    _db: unknown,
    _latest: unknown,
    _found: unknown,
    release: { admit: () => void }
  ) => {
    await placement.wait()
    release.admit()
    followUpShell.released = true
    return { delivery: 'started_fresh', worktreeId: 'repo::/tmp/repo', agent: 'claude' }
  }
}))

const BRIEF_HANDLE = 'term_brief-before-reboot'
const NEW_HANDLE = 'term_resumed-after-reboot'
const NEW_PANE = 'tab_resumed:33333333-3333-4333-8333-333333333333'
const NEW_PROCESS = 'pty-resumed:inc-1'

describe('a terminal worker rebound after a restart, calling under its brief handle', () => {
  const harness = createOrchestrationRpcHarness()
  let db: OrchestrationDb
  let runtime: OrcaRuntimeService
  let ctx: RpcContext
  let dir: string | undefined
  // What the runtime records for the resumed terminal; a test swaps it to model a replacement process.
  let liveProcess = NEW_PROCESS

  afterEach(() => {
    harness.cleanup()
    placement.wait = async () => {}
    followUpShell.released = false
    liveProcess = NEW_PROCESS
    if (dir) {
      rmSync(dir, { recursive: true, force: true })
      dir = undefined
    }
  })

  /** A ready worker whose agent never emits hooks, rebound once to its resumed terminal. */
  function setup(path = ':memory:'): { taskId: string; dispatchId: string } {
    ;({ db, runtime, ctx } = harness.setup(true, null, path))
    const task = db.createTask({ spec: 'worker spanning a reboot' })
    const { dispatch } = db.createStartingWorkerDispatch({
      creator: { kind: 'system' },
      maxDepth: Number.MAX_SAFE_INTEGER,
      taskId: task.id,
      startOptions: { topology: 'current', agent: 'claude' }
    })
    db.prepareStartingWorkerAuthority({
      dispatchId: dispatch.id,
      handle: BRIEF_HANDLE,
      paneKey: 'tab_lost:44444444-4444-4444-8444-444444444444',
      processIncarnation: 'pty-lost:inc-1',
      worktreeId: 'repo::/tmp/repo',
      setupState: 'not_applicable',
      effects: [],
      terminalOwnership: 'created'
    })
    db.markWorkerDispatchReady(dispatch.id)
    db.db
      .prepare(
        'UPDATE worker_terminal_resources SET resume_session = ? WHERE owner_dispatch_id = ?'
      )
      .run(
        JSON.stringify({
          agent: 'claude',
          providerSession: { key: 'session_id', id: 'worker-conversation' },
          connectionId: null
        }),
        dispatch.id
      )
    rebind(dispatch.id, NEW_PROCESS)
    vi.mocked(runtime.getTerminalPaneKey).mockImplementation((handle) =>
      handle === 'term_coord' ? harness.coordinatorPaneKey : handle === NEW_HANDLE ? NEW_PANE : null
    )
    vi.mocked(runtime.getTerminalProcessIncarnation).mockImplementation((handle) =>
      handle === 'term_coord'
        ? 'runtime_test:term_coord:1'
        : handle === NEW_HANDLE
          ? liveProcess
          : null
    )
    vi.spyOn(runtime, 'getAgentStatusRowsForPane').mockReturnValue([])
    vi.spyOn(runtime, 'notifyMessageArrived').mockImplementation(() => {})
    vi.spyOn(runtime, 'waitForMessage').mockResolvedValue('timed_out')
    return { taskId: task.id, dispatchId: dispatch.id }
  }

  function rebind(dispatchId: string, processIncarnation: string, handle = NEW_HANDLE): void {
    expect(
      rebindRestartedWorkerTerminal(db, {
        dispatchId,
        handle,
        paneKey: NEW_PANE,
        processIncarnation
      })
    ).toBe(true)
  }

  const evidence = { terminalHandle: NEW_HANDLE, paneKey: NEW_PANE, launchToken: 'launch-token' }
  const workerEnv = (): RpcContext => ({ ...ctx, orchestrationCompatibilityEvidence: evidence })
  const messageCount = () => db.db.prepare('SELECT COUNT(*) AS n FROM messages').get()

  /** The access check's proof sees the rebound process; every later read sees its replacement. */
  function replaceProcessAfterProof(): void {
    let proofs = 0
    vi.mocked(runtime.getTerminalProcessIncarnation).mockImplementation((handle) =>
      handle === NEW_HANDLE ? (proofs++ === 0 ? NEW_PROCESS : 'pty-resumed:inc-2') : null
    )
  }

  const workerDone = (taskId: string, dispatchId: string) =>
    harness.call(
      'orchestration.send',
      {
        from: BRIEF_HANDLE,
        subject: 'Done',
        type: 'worker_done',
        payload: JSON.stringify({ taskId, dispatchId, outcome: 'succeeded' })
      },
      workerEnv()
    )

  it('settles worker_done from a worker that never reported a conversation', async () => {
    const { taskId, dispatchId } = setup()

    await expect(workerDone(taskId, dispatchId)).resolves.toMatchObject({
      message: { type: 'worker_done' }
    })
    expect(db.getDispatchContextById(dispatchId)?.status).toBe('completed')
    expect(db.getTask(taskId)?.status).toBe('completed')
  })

  it('refuses a replacement process in the rebound pane before anything is written', async () => {
    const { taskId, dispatchId } = setup()
    liveProcess = 'pty-resumed:inc-replacement'

    await expect(workerDone(taskId, dispatchId)).rejects.toMatchObject({
      code: 'dispatch_inactive'
    })
    expect(db.getDispatchContextById(dispatchId)?.status).not.toBe('completed')
  })

  it('refuses a recorded stale handle that names no pane, before anything is written', async () => {
    const { dispatchId } = setup()
    const runId = db.getDispatchContextById(dispatchId)?.run_id

    await expect(
      harness.call(
        'orchestration.send',
        { from: BRIEF_HANDLE, to: `run:${runId}`, type: 'status', subject: 'progress' },
        ctx
      )
    ).rejects.toMatchObject({ code: 'dispatch_inactive' })
    expect(messageCount()).toEqual({ n: 0 })
  })

  describe('a status note to its own Run', () => {
    const status = (runId: string | undefined) =>
      harness.call(
        'orchestration.send',
        { from: BRIEF_HANDLE, to: `run:${runId}`, type: 'status', subject: 'halfway' },
        workerEnv()
      )

    it('records the note while its binding holds', async () => {
      const { dispatchId } = setup()
      const runId = db.getDispatchContextById(dispatchId)?.run_id

      await expect(status(runId)).resolves.toMatchObject({ recorded: { dispatchId } })
      expect(db.getDispatchContextById(dispatchId)?.progress_note).toContain('halfway')
    })

    it('writes nothing once its terminal runs another process after the access check', async () => {
      const { dispatchId } = setup()
      const runId = db.getDispatchContextById(dispatchId)?.run_id
      replaceProcessAfterProof()

      await expect(status(runId)).rejects.toMatchObject({ code: 'consumer_fenced' })
      expect(db.getDispatchContextById(dispatchId)?.progress_note).toBeNull()
    })
  })

  describe('an immediate send to another Dispatch', () => {
    const PEER_PANE = 'tab_peer:55555555-5555-4555-8555-555555555555'
    const sendNow = (peerDispatchId: string) =>
      harness.call(
        'orchestration.send',
        {
          from: BRIEF_HANDLE,
          to: `dispatch:${peerDispatchId}`,
          type: 'status',
          subject: 'heads up',
          delivery: 'immediate'
        },
        workerEnv()
      )
    const peerMail = (peerDispatchId: string) =>
      db.getUnreadMessages(`dispatch:${peerDispatchId}`).map((m) => m.subject)

    function setupPeer(replaceDuringAdmission: boolean): string {
      setup()
      const peer = createRootDispatch(
        db,
        db.createTask({ spec: 'peer' }).id,
        'term_peer',
        PEER_PANE
      )
      // The peer's terminal is idle and takes mail now.
      vi.spyOn(runtime, 'readTerminalMailHold').mockReturnValue(null)
      vi.spyOn(runtime, 'readSleepingMailHold').mockImplementation(async () => {
        if (replaceDuringAdmission) {
          liveProcess = 'pty-resumed:inc-replacement'
        }
        return null
      })
      return peer.id
    }

    it('stores nothing once its terminal runs another process during admission', async () => {
      const peerDispatchId = setupPeer(true)

      await expect(sendNow(peerDispatchId)).rejects.toMatchObject({ code: 'consumer_fenced' })
      expect(peerMail(peerDispatchId)).toEqual([])
    })

    it('sends while its binding holds (control)', async () => {
      const peerDispatchId = setupPeer(false)

      await sendNow(peerDispatchId)
      expect(peerMail(peerDispatchId)).toEqual(['heads up'])
    })
  })

  describe('a reply to its coordinator', () => {
    function mailFromCoordinator(): string {
      const { dispatchId } = setup()
      return db.insertMessage({
        from: 'term_coord',
        to: `dispatch:${dispatchId}`,
        subject: 'Status?',
        body: 'How far along?',
        runId: db.getDispatchContextById(dispatchId)?.run_id
      }).id
    }
    const reply = (id: string) =>
      harness.call('orchestration.reply', { id, from: BRIEF_HANDLE, body: 'On it' }, workerEnv())

    it('stores the reply while its binding holds (control)', async () => {
      const id = mailFromCoordinator()

      await reply(id)
      expect(messageCount()).toEqual({ n: 2 })
    })

    it('stores nothing once its terminal runs another process during the reply', async () => {
      const id = mailFromCoordinator()
      replaceProcessAfterProof()

      await expect(reply(id)).rejects.toMatchObject({ code: 'consumer_fenced' })
      expect(messageCount()).toEqual({ n: 1 })
      expect(db.getMessageById(id)?.read).toBe(0)
    })
  })

  it('binds no helper Task once its terminal runs another process during placement', async () => {
    setup()
    const tasks = () => db.db.prepare('SELECT COUNT(*) AS n FROM tasks').get()
    const before = tasks()
    placement.wait = async () => {
      liveProcess = 'pty-resumed:inc-replacement'
    }

    await expect(
      harness.call(
        'orchestration.workerStart',
        { from: BRIEF_HANDLE, spec: 'Check the docs build', agent: 'claude' },
        workerEnv()
      )
    ).rejects.toMatchObject({
      code: 'consumer_fenced',
      message: expect.stringContaining('rebound to another terminal process')
    })
    expect(tasks()).toEqual(before)
  })

  it("closes no settled helper's shell once its terminal runs another process during the follow-up", async () => {
    const { dispatchId } = setup()
    const runId = db.getDispatchContextById(dispatchId)?.run_id
    const { dispatch: helper } = db.createStartingWorkerDispatch({
      creator: {
        kind: 'terminal',
        handle: NEW_HANDLE,
        paneKey: NEW_PANE,
        processIncarnation: NEW_PROCESS
      },
      maxDepth: Number.MAX_SAFE_INTEGER,
      taskSpec: 'Earlier helper work',
      taskRunId: runId,
      startOptions: { topology: 'current', agent: 'claude' }
    })
    db.prepareStartingWorkerAuthority({
      dispatchId: helper.id,
      handle: 'term_helper',
      paneKey: 'tab_helper:77777777-7777-4777-8777-777777777777',
      processIncarnation: 'pty-helper:inc-1',
      worktreeId: 'repo::/tmp/repo',
      setupState: 'not_applicable',
      effects: [],
      terminalOwnership: 'created'
    })
    db.markWorkerDispatchReady(helper.id)
    db.completeDispatch(helper.id)
    const dispatches = () => db.db.prepare('SELECT COUNT(*) AS n FROM dispatch_contexts').get()
    const before = dispatches()
    placement.wait = async () => {
      liveProcess = 'pty-resumed:inc-replacement'
    }

    await expect(
      harness.call(
        'orchestration.send',
        { from: BRIEF_HANDLE, to: `dispatch:${helper.id}`, subject: 'One more thing' },
        workerEnv()
      )
    ).rejects.toMatchObject({
      code: 'consumer_fenced',
      message: expect.stringContaining('rebound to another terminal process')
    })
    expect(followUpShell.released).toBe(false)
    expect(db.getWorkerTerminalResourceByOwner(helper.id)?.ownership_state).toBe('owned')
    expect(dispatches()).toEqual(before)
  })

  it('dispatches nothing once its terminal runs another process while the assignee is probed', async () => {
    const { dispatchId } = setup()
    const PEER_PANE = 'tab_peer:55555555-5555-4555-8555-555555555555'
    // The rebound worker coordinates a Run of its own, which a Task waits in.
    const run = db.createRun({
      objective: 'nested',
      coordinatorHandle: NEW_HANDLE,
      coordinatorPaneKey: NEW_PANE
    })
    const task = db.createTask({ spec: 'peer work', runId: run.id })
    vi.spyOn(runtime, 'getOrchestrationDispatchAuthority').mockImplementation((handle) =>
      handle === 'term_peer'
        ? {
            runtimeId: runtime.getRuntimeId(),
            terminalHandle: handle,
            ptyId: 'pty-peer',
            worktreeId: 'repo::/tmp/repo',
            processIncarnation: 'pty-peer:inc-1',
            paneKey: PEER_PANE,
            launchTokenHash: null,
            hostScope: { kind: 'local', hostId: 'local' }
          }
        : null
    )
    vi.spyOn(runtime, 'isTerminalRunningAgent').mockImplementation(async () => {
      liveProcess = 'pty-resumed:inc-replacement'
      return true
    })

    await expect(
      harness.call(
        'orchestration.dispatch',
        { from: BRIEF_HANDLE, task: task.id, to: 'term_peer', run: run.id, inject: true },
        workerEnv()
      )
    ).rejects.toMatchObject({
      code: 'consumer_fenced',
      message: expect.stringContaining('rebound to another terminal process')
    })
    expect(db.getDispatchContext(task.id)).toBeUndefined()
    expect(db.getDispatchContextById(dispatchId)?.status).toBe('dispatched')
  })

  it('sends no group mail once its terminal runs another process while statuses are read', async () => {
    const { dispatchId } = setup()
    const runId = db.getDispatchContextById(dispatchId)?.run_id
    const peerTask = db.createTask({ spec: 'peer', runId })
    createRootDispatch(
      db,
      peerTask.id,
      'term_peer',
      'tab_peer:55555555-5555-4555-8555-555555555555'
    )
    vi.spyOn(runtime, 'getAgentStatusForHandle').mockImplementation(async () => {
      liveProcess = 'pty-resumed:inc-replacement'
      return 'idle'
    })

    await expect(
      harness.call(
        'orchestration.send',
        { from: BRIEF_HANDLE, to: '@idle', type: 'status', subject: 'anyone free?' },
        workerEnv()
      )
    ).rejects.toMatchObject({ code: 'consumer_fenced' })
    expect(messageCount()).toEqual({ n: 0 })
  })

  it('reads its Dispatch mail, and a refused proof reads nothing even with a pane key', async () => {
    const { dispatchId } = setup()
    const runId = db.getDispatchContextById(dispatchId)?.run_id
    db.insertMessage({
      from: 'term_coord',
      to: `dispatch:${dispatchId}`,
      subject: 'next',
      body: 'Next instructions',
      runId
    })
    const check = () =>
      harness.call(
        'orchestration.check',
        { terminal: BRIEF_HANDLE, terminalPaneKey: NEW_PANE, peek: true },
        workerEnv()
      )

    await expect(check()).resolves.toMatchObject({
      messages: [expect.objectContaining({ body: 'Next instructions' })]
    })
    liveProcess = 'pty-resumed:inc-replacement'
    await expect(check()).rejects.toMatchObject({ code: 'dispatch_inactive' })
    expect(db.getUnreadMessages(`dispatch:${dispatchId}`).map((m) => m.body)).toEqual([
      'Next instructions'
    ])
  })

  describe('a waiting ask', () => {
    const askedQuestionId = (dispatchId: string): string => {
      const row: unknown = db.db
        .prepare('SELECT message_id FROM question_threads WHERE dispatch_id = ?')
        .get(dispatchId)
      return row && typeof row === 'object' && 'message_id' in row ? String(row.message_id) : ''
    }
    const answerRead = (questionId: string) => {
      const answer = db.getQuestion(questionId)?.answer_message_id
      return answer ? db.getMessageById(answer)?.read : undefined
    }
    const ask = () =>
      harness.call(
        'orchestration.ask',
        { from: BRIEF_HANDLE, question: 'Proceed?', timeoutMs: 60_000 },
        workerEnv()
      )

    it('leaves the answer unread when a later rebind moved the worker mid-wait', async () => {
      const { dispatchId } = setup()
      let questionId = ''
      vi.spyOn(runtime, 'waitForMessage').mockImplementation(async () => {
        questionId = askedQuestionId(dispatchId)
        // The same terminal now runs a newly bound process the Dispatch records as current.
        liveProcess = 'pty-resumed:inc-2'
        rebind(dispatchId, liveProcess)
        await harness.call(
          'orchestration.reply',
          { id: questionId, body: 'Late answer', from: 'term_coord' },
          ctx
        )
        return new MessageWake()
      })

      await expect(ask()).rejects.toMatchObject({ code: 'consumer_fenced' })
      expect(answerRead(questionId)).toBe(0)
    })

    it('takes the answer while its binding holds (control)', async () => {
      const { dispatchId } = setup()
      vi.spyOn(runtime, 'waitForMessage').mockImplementation(async () => {
        await harness.call(
          'orchestration.reply',
          { id: askedQuestionId(dispatchId), body: 'Go ahead', from: 'term_coord' },
          ctx
        )
        return new MessageWake()
      })

      await expect(ask()).resolves.toMatchObject({ answer: 'Go ahead' })
    })
  })

  it('replays an accepted report under its declared handle after a later rebind', async () => {
    dir = mkdtempSync(join(tmpdir(), 'orca-rebound-replay-'))
    const { taskId, dispatchId } = setup(join(dir, 'orchestration.db'))
    const dispatcher = new RpcDispatcher({ runtime, methods: ORCHESTRATION_METHODS })
    const request = {
      id: 'escalate_once',
      authToken: 'local',
      orchestrationContractVersion: ORCHESTRATION_CONTRACT_VERSION,
      orchestrationRequestId: 'rebound_escalation',
      orchestrationCompatibilityEvidence: evidence,
      method: 'orchestration.send',
      params: {
        from: BRIEF_HANDLE,
        subject: 'Blocked',
        type: 'escalation',
        payload: JSON.stringify({ taskId, dispatchId })
      }
    }

    const accepted = await dispatcher.dispatch(request)
    rebind(dispatchId, 'pty-third:inc-1', 'term_third')
    const replayed = await dispatcher.dispatch(request)

    const reports = db.db.prepare(`SELECT id FROM messages WHERE type = 'escalation'`).all()
    expect(reports).toHaveLength(1)
    const message = { id: reports[0]?.id, type: 'escalation' }
    expect(accepted).toMatchObject({ ok: true, result: { message, mutation: { replayed: false } } })
    expect(replayed).toMatchObject({ ok: true, result: { message, mutation: { replayed: true } } })
  })
})
