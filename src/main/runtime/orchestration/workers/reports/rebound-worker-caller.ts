import type { OrchestrationCompatibilityEvidence } from '../../../../../shared/orchestration/orchestration-compatibility-evidence'
import { isTerminalHandle } from '../../../../../shared/terminal/terminal-handle-prefix'
import type { OrcaRuntimeService } from '../../../orca-runtime'
import type { OrchestrationDb } from '../../db/orchestration-db'
import { OrchestrationError } from '../../orchestration-error'
import { isEquivalentPaneKey } from '../../db/pane-key-match'
import { readWorkerResumeSession } from '../../db/dispatch-context/worker-follow-up-lineage'
import { isWorkerRestartResumeOpen } from '../../db/worker-dispatch/worker-restart-resume'
import {
  readWorkerReboundHandles,
  type WorkerReboundBinding
} from '../../db/worker-dispatch/worker-rebound-handles'
import { paneConversation } from '../restart-resume/pane-runs-conversation'

type ReboundRuntime = Pick<
  OrcaRuntimeService,
  'getTerminalPaneKey' | 'getTerminalProcessIncarnation' | 'getExistingOrchestrationDb'
> &
  Parameters<typeof paneConversation>[0]

/** A worker a restart resume moved to a new terminal, calling under a handle its Dispatch held before. */
export type ReboundWorkerCaller = {
  dispatchId: string
  /** The terminal the Dispatch is bound to now, which the call acts as. */
  handle: string
  paneKey: string
  processIncarnation: string
  consumerGeneration: number
  /** Re-proves this same binding; false once the Dispatch, its process, pane or generation moved,
   *  or another conversation runs in its pane. */
  current: () => boolean
}

/**
 * Who calls under a stale terminal handle a recorded rebind moved its Dispatch off. Null for a handle
 * that still names a terminal, or that no rebind recorded: the call keeps its declared handle. Refused
 * when the record cannot be proven, so no weaker pane, mailbox or Run lookup stands in for it.
 *
 * The rebind is the receipt: it is committed only after the launch resumed the Dispatch's own
 * conversation or that conversation's hooks reported from the pane, so an agent that never reports
 * stays admitted. The receipt holds only while the Dispatch's binding is exactly the one it recorded,
 * the terminal still runs that process in that pane, the caller's env names that terminal and pane,
 * and no hook reports another conversation there. The env is caller-selected consistency evidence; the
 * profile's runtime token stays the trust boundary.
 */
export function resolveReboundWorkerCaller(
  runtime: ReboundRuntime,
  from: string,
  evidence: OrchestrationCompatibilityEvidence | undefined
): ReboundWorkerCaller | 'refused' | null {
  // Runs on every orchestration call: only a terminal handle that names no terminal reads the database.
  if (
    !isTerminalHandle(from) ||
    runtime.getTerminalPaneKey(from) ||
    runtime.getTerminalProcessIncarnation(from)
  ) {
    return null
  }
  const db = runtime.getExistingOrchestrationDb()
  const recorded = db ? readWorkerReboundHandles(db, from) : []
  if (recorded.length === 0) {
    return null
  }
  const binding = recorded.length === 1 ? recorded[0] : undefined
  const current = (): boolean =>
    binding !== undefined && db !== null && holdsReboundBinding(runtime, db, binding, evidence)
  return binding && current()
    ? {
        dispatchId: binding.dispatch_id,
        handle: binding.terminal_handle,
        paneKey: binding.pane_key,
        processIncarnation: binding.process_incarnation,
        consumerGeneration: binding.consumer_generation,
        current
      }
    : 'refused'
}

function holdsReboundBinding(
  runtime: ReboundRuntime,
  db: OrchestrationDb,
  binding: WorkerReboundBinding,
  evidence: OrchestrationCompatibilityEvidence | undefined
): boolean {
  const dispatch = db.getDispatchContextById(binding.dispatch_id)
  const paneKey = runtime.getTerminalPaneKey(binding.terminal_handle)
  if (
    !dispatch?.assignee_pane_key ||
    !paneKey ||
    !evidence?.paneKey ||
    dispatch.assignee_handle !== binding.terminal_handle ||
    dispatch.process_incarnation !== binding.process_incarnation ||
    dispatch.consumer_generation !== binding.consumer_generation ||
    evidence.terminalHandle !== binding.terminal_handle ||
    runtime.getTerminalProcessIncarnation(binding.terminal_handle) !==
      binding.process_incarnation ||
    ![dispatch.assignee_pane_key, paneKey, evidence.paneKey].every((key) =>
      isEquivalentPaneKey(key, binding.pane_key)
    ) ||
    !isWorkerRestartResumeOpen(db, dispatch.id)
  ) {
    return false
  }
  // The pane's only working owner, and still running the Dispatch's conversation as far as hooks say.
  const session = readWorkerResumeSession(db.getWorkerTerminalResourceByOwner(dispatch.id))
  return (
    db.getActiveDispatchForIdentity(binding.terminal_handle, paneKey)?.id === dispatch.id &&
    !db.findActiveRemoteAttachmentForPane(paneKey) &&
    session !== null &&
    paneConversation(runtime, paneKey, session.providerSession.id) !== 'other'
  )
}

/** Refuses a rebound caller whose pinned binding moved since the access check, before any effect. */
export function refuseMovedReboundCaller(
  rebound: ReboundWorkerCaller | null | undefined,
  outcome = 'Nothing was done.'
): void {
  if (rebound && !rebound.current()) {
    throw new OrchestrationError(
      'consumer_fenced',
      `This worker was rebound to another terminal process while the call ran. ${outcome}`,
      { effectsApplied: false }
    )
  }
}

/** Refuses a rebound sender that moved; the returned check refuses it again, with `also`, after a later wait. */
export function refuseMovedReboundSender(
  rebound: ReboundWorkerCaller | null | undefined,
  also?: () => unknown
): () => void {
  refuseMovedReboundCaller(rebound)
  return () => {
    refuseMovedReboundCaller(rebound)
    also?.()
  }
}
