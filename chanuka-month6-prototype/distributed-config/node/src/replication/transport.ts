/**
 * HTTP transport for Raft RPCs.
 *
 * Every outbound call goes through three layers, in this order:
 *   1. fault injection  - reproducible chaos on the consensus path only
 *   2. circuit breaker   - cascade prevention when a peer is down
 *   3. deadline'd POST   - hard rpcTimeoutMs budget, keep-alive pooled
 *
 * Failures are always reported as rejections; the Raft core treats any
 * rejection as "no response", which is exactly the model the protocol assumes.
 */

import type { Logger } from '../observability/logger.ts';
import type { Metrics } from '../observability/metrics.ts';
import { postJson } from '../util/http.ts';
import { BREAKER_STATE_CODE, CircuitBreaker, CircuitOpenError } from './circuit-breaker.ts';
import { FaultInjector, NetworkBlockedError } from './faults.ts';
import type {
  AppendEntriesRequest,
  AppendEntriesResponse,
  InstallSnapshotRequest,
  InstallSnapshotResponse,
  NodeId,
  RaftTransport,
  RequestVoteRequest,
  RequestVoteResponse,
  RpcName,
  TimeoutNowRequest,
  TimeoutNowResponse,
} from '../consensus/types.ts';

export type TransportOptions = {
  nodeId: NodeId;
  peers: Map<NodeId, string>;
  rpcTimeoutMs: number;
  breaker: { enabled: boolean; failureThreshold: number; openMs: number; halfOpenSuccesses: number };
  metrics: Metrics;
  logger: Logger;
  faults: FaultInjector;
};

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

export class HttpRaftTransport implements RaftTransport {
  private readonly breakers = new Map<NodeId, CircuitBreaker>();
  private readonly options: TransportOptions;

  constructor(options: TransportOptions) {
    this.options = options;
    for (const peerId of options.peers.keys()) {
      if (peerId === options.nodeId) continue;
      this.breakers.set(peerId, this.createBreaker(peerId));
      options.metrics.breakerState.set(0, { node: options.nodeId, peer: peerId });
    }
  }

  private createBreaker(peerId: NodeId): CircuitBreaker {
    const { metrics, logger, nodeId, breaker } = this.options;
    return new CircuitBreaker({
      failureThreshold: breaker.failureThreshold,
      openMs: breaker.openMs,
      halfOpenSuccesses: breaker.halfOpenSuccesses,
      onStateChange: (from, to) => {
        metrics.breakerState.set(BREAKER_STATE_CODE[to], { node: nodeId, peer: peerId });
        if (to === 'open') {
          metrics.breakerTrips.inc({ node: nodeId, peer: peerId });
          logger.warn('circuit breaker opened', { peer: peerId, from });
        } else {
          logger.info('circuit breaker state change', { peer: peerId, from, to });
        }
      },
    });
  }

  breakerStats(): Record<string, { state: string; consecutiveFailures: number; trips: number; shortCircuits: number }> {
    const out: Record<string, { state: string; consecutiveFailures: number; trips: number; shortCircuits: number }> = {};
    for (const [peerId, breaker] of this.breakers) out[peerId] = breaker.stats();
    return out;
  }

  private endpoint(peer: NodeId, rpc: RpcName): string {
    const address = this.options.peers.get(peer);
    if (!address) throw new Error(`unknown peer: ${peer}`);
    return `http://${address}/raft/${rpc}`;
  }

  private async call<TReq, TRes>(rpc: RpcName, peer: NodeId, body: TReq): Promise<TRes> {
    const { metrics, nodeId, faults, rpcTimeoutMs, breaker: breakerConfig } = this.options;
    const labels = { node: nodeId, rpc, peer };
    const started = process.hrtime.bigint();

    const record = (result: string): number => {
      const seconds = Number(process.hrtime.bigint() - started) / 1e9;
      metrics.rpcDuration.observe(seconds, { ...labels, result });
      return seconds;
    };

    const invoke = async (): Promise<TRes> => {
      if (faults.isBlockedOutbound(peer)) {
        // A blackhole partition looks like a timeout to the sender, so burn the
        // RPC deadline rather than failing instantly.
        await sleep(rpcTimeoutMs);
        throw new NetworkBlockedError(peer, 'outbound');
      }
      if (faults.shouldDrop()) {
        await sleep(rpcTimeoutMs);
        throw new NetworkBlockedError(peer, 'outbound');
      }
      const injected = faults.latencyMs();
      if (injected > 0) await sleep(injected);
      return postJson<TRes>(this.endpoint(peer, rpc), body, { timeoutMs: rpcTimeoutMs });
    };

    const breaker = breakerConfig.enabled ? this.breakers.get(peer) : undefined;

    try {
      const response = breaker ? await breaker.execute(invoke) : await invoke();
      record('success');
      return response;
    } catch (err) {
      const reason =
        err instanceof CircuitOpenError
          ? 'circuit_open'
          : err instanceof NetworkBlockedError
            ? 'network_blocked'
            : (err as { message?: string }).message?.includes('timeout')
              ? 'timeout'
              : 'error';
      record(reason);
      metrics.rpcFailures.inc({ node: nodeId, rpc, peer, reason });
      if (err instanceof CircuitOpenError) {
        metrics.breakerShortCircuits.inc({ node: nodeId, peer });
      }
      throw err;
    }
  }

  requestVote(peer: NodeId, req: RequestVoteRequest): Promise<RequestVoteResponse> {
    return this.call<RequestVoteRequest, RequestVoteResponse>('requestVote', peer, req);
  }

  appendEntries(peer: NodeId, req: AppendEntriesRequest): Promise<AppendEntriesResponse> {
    return this.call<AppendEntriesRequest, AppendEntriesResponse>('appendEntries', peer, req);
  }

  installSnapshot(peer: NodeId, req: InstallSnapshotRequest): Promise<InstallSnapshotResponse> {
    return this.call<InstallSnapshotRequest, InstallSnapshotResponse>('installSnapshot', peer, req);
  }

  timeoutNow(peer: NodeId, req: TimeoutNowRequest): Promise<TimeoutNowResponse> {
    return this.call<TimeoutNowRequest, TimeoutNowResponse>('timeoutNow', peer, req);
  }
}
