// A paired send re-proves its sender just before the frame is written; a sender that moved by then
// sends nothing, and says so in words true at that point (the conversation may already be open).
import { afterEach, describe, expect, it, vi } from 'vitest'
import { OrcaRuntimeService } from '../../../orca-runtime'
import type { PairedRuntimeConnection } from '../../../../../shared/remote-runtime/pairing/paired-runtime-connection'
import { refuseMovedReboundCaller } from '../../workers/reports/rebound-worker-caller'
import { deliverPeerMail } from './peer-mail-delivery'

const CONNECTION: PairedRuntimeConnection = {
  endpoint: 'wss://build-box.invalid',
  hostPublicKeyB64: 'host-key',
  credential: { kind: 'token', deviceToken: 'device-token' }
}
const SERVER = { environmentId: 'env_b', name: 'Build Box', peerFingerprint: 'fp_b' }
const CONVERSATION = {
  conversation_id: 'conv_1',
  role: 'home' as const,
  environment_id: 'env_b',
  peer_fingerprint: 'fp_b',
  local_party: 'term_worker',
  local_pane_key: null,
  created_at: '2026-01-01T00:00:00.000Z'
}
const MESSAGE = {
  id: 'msg_1',
  to: 'term_peer',
  senderLabel: 'worker',
  subject: 'heads up',
  sender: { name: null, computer: 'Mac' }
}
const rebound = (current: boolean) => ({
  dispatchId: 'ctx_1',
  handle: 'term_worker',
  paneKey: 'tab_1:11111111-1111-4111-8111-111111111111',
  processIncarnation: 'pty:inc-1',
  consumerGeneration: 2,
  current: () => current
})

describe('a paired send from a restart-rebound worker', () => {
  afterEach(() => vi.restoreAllMocks())

  /** A transport that runs the send's guard, then writes the frame, as the paired socket does. */
  function pairedRuntime(frames: string[]): OrcaRuntimeService {
    const runtime = new OrcaRuntimeService(null)
    vi.spyOn(runtime, 'callOrchestrationWorkerServer').mockImplementation(
      async (_selector, method, _params, _timeoutMs, _envelope, internal) => {
        const commit = await internal?.prepareGuard?.(CONNECTION)
        commit?.()
        frames.push(method)
        return { warnings: [] }
      }
    )
    return runtime
  }

  it('writes no frame once its binding moved before the write', async () => {
    const frames: string[] = []
    const guard = () => refuseMovedReboundCaller(rebound(false), 'No message was sent.')

    await expect(
      deliverPeerMail(pairedRuntime(frames), SERVER, CONVERSATION, MESSAGE, guard)
    ).rejects.toMatchObject({
      code: 'consumer_fenced',
      message: expect.stringMatching(/rebound to another terminal process.*No message was sent\.$/)
    })
    expect(frames).toEqual([])
  })

  it('writes the frame while its binding holds (control)', async () => {
    const frames: string[] = []
    const guard = () => refuseMovedReboundCaller(rebound(true), 'No message was sent.')

    await deliverPeerMail(pairedRuntime(frames), SERVER, CONVERSATION, MESSAGE, guard)
    expect(frames).toEqual(['orchestration.peerMailDeliver'])
  })
})
