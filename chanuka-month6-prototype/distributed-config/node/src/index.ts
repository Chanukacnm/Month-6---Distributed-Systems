/**
 * Node bootstrap.
 *
 * Wires the layers together and owns process lifecycle:
 *   config -> storage -> state machine -> raft -> transport -> HTTP servers
 *
 * Shutdown is ordered so a rolling restart is safe: stop accepting new client
 * work, hand leadership to a follower if we hold it, then stop consensus and
 * fsync. That turns a deploy from an election into a leadership transfer.
 */

import { fileURLToPath } from 'node:url';
import { dirname, join, resolve } from 'node:path';
import { createApiServer, type ApiDeps } from './api/server.ts';
import { ConfigService } from './api/service.ts';
import { loadConfig, type NodeConfig } from './config/index.ts';
import { RaftNode } from './consensus/raft.ts';
import { createLogger, type Level } from './observability/logger.ts';
import { createMetrics } from './observability/metrics.ts';
import { FaultInjector } from './replication/faults.ts';
import { createPeerServer } from './replication/peer-server.ts';
import { HttpRaftTransport } from './replication/transport.ts';
import { DegradationMonitor } from './resilience/degradation.ts';
import { KeyValueStore } from './storage/kv.ts';
import { Storage } from './storage/persistence.ts';

const here = dirname(fileURLToPath(import.meta.url));

function configPath(): string {
  const fromArgs = process.argv.slice(2).find((arg) => !arg.startsWith('-'));
  if (fromArgs) return resolve(fromArgs);
  if (process.env.CONFIG_PATH) return resolve(process.env.CONFIG_PATH);
  return join(here, '..', 'config.yaml');
}

function listen(server: import('node:http').Server, port: number): Promise<void> {
  return new Promise((resolvePromise, rejectPromise) => {
    server.once('error', rejectPromise);
    server.listen(port, '0.0.0.0', () => {
      server.removeListener('error', rejectPromise);
      resolvePromise();
    });
  });
}

function closeServer(server: import('node:http').Server): Promise<void> {
  return new Promise((resolvePromise) => {
    server.closeIdleConnections?.();
    server.close(() => resolvePromise());
    // Do not let a lingering keep-alive socket block shutdown.
    setTimeout(() => {
      server.closeAllConnections?.();
      resolvePromise();
    }, 2000).unref();
  });
}

export async function main(): Promise<void> {
  const path = configPath();
  const config: NodeConfig = await loadConfig(path);

  const logger = createLogger({
    level: config.observability.logLevel as Level,
    bindings: { service: 'distributed-config', node_id: config.node.id },
  });
  logger.info('configuration loaded', {
    config_path: path,
    members: config.cluster.peers.map((p) => p.id),
    api_port: config.server.apiPort,
    peer_port: config.server.peerPort,
    election_timeout_ms: [config.raft.electionTimeoutMinMs, config.raft.electionTimeoutMaxMs],
    heartbeat_ms: config.raft.heartbeatIntervalMs,
    pre_vote: config.raft.preVote,
    chaos_enabled: config.chaos.enabled,
  });

  const metrics = createMetrics(config.node.id);
  const store = new KeyValueStore();
  const storage = new Storage({ dataDir: config.storage.dataDir, fsync: config.raft.fsync });
  const faults = new FaultInjector();

  const transport = new HttpRaftTransport({
    nodeId: config.node.id,
    peers: new Map(config.cluster.peers.map((p) => [p.id, p.address])),
    rpcTimeoutMs: config.raft.rpcTimeoutMs,
    breaker: config.resilience.circuitBreaker,
    metrics,
    logger,
    faults,
  });

  const raft = new RaftNode({
    nodeId: config.node.id,
    members: config.cluster.peers.map((p) => p.id),
    transport,
    storage,
    stateMachine: store,
    metrics,
    logger,
    timing: config.raft,
    faults,
  });

  const degradation = new DegradationMonitor({
    metrics,
    logger,
    nodeId: config.node.id,
    // One-shot on entering degradation: compacting the log is the cheapest way
    // to release retained memory without giving up this node's vote.
    onDegraded: () => {
      void raft.takeSnapshot().catch((err: unknown) => logger.warn('degradation snapshot failed', { err }));
    },
    // Level-triggered: a degraded node must not lead, and "must not" is a
    // standing condition, not a one-time event. Handing off only at the moment
    // pressure begins leaves the case where this node is elected *later* while
    // still degraded - and a degraded leader makes the cluster unwritable,
    // because every other node forwards its writes here.
    onSample: (level) => {
      if (level === 'normal' || !raft.isLeader()) return;
      logger.error('degraded while leading, transferring leadership away', { level });
      void raft
        .transferLeadership({ timeoutMs: config.raft.electionTimeoutMaxMs * 2 })
        .then((target) => logger.warn('leadership transferred due to memory pressure', { target }))
        .catch((err: unknown) => logger.warn('could not shed leadership under memory pressure', { err: (err as Error).message }));
    },
  });

  const service = new ConfigService({
    raft,
    store,
    metrics,
    logger,
    timeoutMs: config.server.requestTimeoutMs,
  });

  // Keep pull-style gauges fresh for followers, not just for the leader's
  // heartbeat tick.
  metrics.registry.onCollect(() => raft.refreshMetrics());

  const deps: ApiDeps = {
    config,
    raft,
    service,
    store,
    metrics,
    logger,
    transport,
    faults,
    degradation,
    startedAt: Date.now(),
  };

  const peerServer = createPeerServer({
    raft,
    port: config.server.peerPort,
    logger,
    keepAliveTimeoutMs: config.server.keepAliveTimeoutMs,
  });
  const apiServer = createApiServer(deps);

  // The peer port must accept RPCs before consensus starts, otherwise the first
  // heartbeats of a restarting node are rejected and cost an extra election.
  await listen(peerServer, config.server.peerPort);
  await raft.start();
  await listen(apiServer, config.server.apiPort);
  degradation.start();

  logger.info('node ready', { api_port: config.server.apiPort, peer_port: config.server.peerPort });

  let shuttingDown = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.warn('shutdown requested', { signal });
    degradation.stop();

    // Order matters, and the obvious order is wrong.
    //
    // 1. Hand leadership off FIRST. This costs about one round trip. Draining the
    //    client listener first (the original order) delayed the handover by however
    //    long the drain took - measured at 2.0s against a 1.5s *unplanned*
    //    failover, i.e. the graceful path was slower than the crash path.
    //    Handing off early is safe precisely because any node can serve clients:
    //    once we are a follower we simply forward writes to the new leader.
    if (raft.isLeader()) {
      try {
        const target = await raft.transferLeadership({ timeoutMs: config.raft.electionTimeoutMaxMs });
        logger.warn('leadership transferred during shutdown', { target });
      } catch (err) {
        logger.warn('could not transfer leadership during shutdown', { err });
      }
    }

    // 2. Now stop taking client work and let in-flight requests finish.
    await closeServer(apiServer);

    // 3. Finally stop consensus and flush to disk.
    await raft.stop();
    await closeServer(peerServer);
    logger.info('shutdown complete');
    process.exit(0);
  };

  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('unhandledRejection', (reason) => logger.error('unhandled rejection', { err: reason }));
  process.on('uncaughtException', (err) => {
    logger.error('uncaught exception, exiting', { err });
    process.exit(1);
  });
}

// Only run when executed directly, so tests can import the modules freely.
const invokedDirectly = process.argv[1] !== undefined && resolve(process.argv[1]) === resolve(fileURLToPath(import.meta.url));
if (invokedDirectly) {
  main().catch((err: unknown) => {
    process.stderr.write(`${JSON.stringify({ level: 'error', msg: 'startup failed', err: (err as Error).message, stack: (err as Error).stack })}\n`);
    process.exit(1);
  });
}
