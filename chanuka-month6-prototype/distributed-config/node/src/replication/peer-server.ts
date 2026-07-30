/**
 * Inbound Raft RPC endpoint.
 *
 * Runs on a dedicated port (`server.peerPort`) so that consensus traffic can be
 * disrupted independently of client traffic. That separation is what lets the
 * chaos experiments answer "what does a client see while consensus is broken?"
 * instead of only "what happens when the whole container disappears?".
 */

import http from 'node:http';
import type { RaftNode } from '../consensus/raft.ts';
import type { Logger } from '../observability/logger.ts';
import { HttpError, readJsonBody, sendJson } from '../util/http.ts';
import type {
  AppendEntriesRequest,
  InstallSnapshotRequest,
  RequestVoteRequest,
  TimeoutNowRequest,
} from '../consensus/types.ts';

export type PeerServerOptions = {
  raft: RaftNode;
  port: number;
  logger: Logger;
  keepAliveTimeoutMs: number;
};

export function createPeerServer(options: PeerServerOptions): http.Server {
  const { raft, logger } = options;

  const server = http.createServer((req, res) => {
    void (async () => {
      const url = req.url ?? '/';
      try {
        if (req.method === 'GET' && url === '/raft/health') {
          sendJson(res, 200, { status: 'ok', node: raft.nodeId });
          return;
        }
        if (req.method !== 'POST' || !url.startsWith('/raft/')) {
          sendJson(res, 404, { error: 'not found' });
          return;
        }

        const rpc = url.slice('/raft/'.length);
        const body = await readJsonBody<unknown>(req);
        if (body === undefined) throw new HttpError(400, 'missing request body');

        switch (rpc) {
          case 'requestVote':
            sendJson(res, 200, await raft.handleRequestVote(body as RequestVoteRequest));
            return;
          case 'appendEntries':
            sendJson(res, 200, await raft.handleAppendEntries(body as AppendEntriesRequest));
            return;
          case 'installSnapshot':
            sendJson(res, 200, await raft.handleInstallSnapshot(body as InstallSnapshotRequest));
            return;
          case 'timeoutNow':
            sendJson(res, 200, await raft.handleTimeoutNow(body as TimeoutNowRequest));
            return;
          default:
            sendJson(res, 404, { error: `unknown rpc: ${rpc}` });
            return;
        }
      } catch (err) {
        const status = err instanceof HttpError ? err.status || 500 : 503;
        // Injected faults are expected noise during experiments; log at debug.
        const isInjected = (err as Error).message?.includes('injected fault');
        if (isInjected) logger.debug('rpc dropped by fault injection', { url });
        else logger.warn('raft rpc failed', { url, err: (err as Error).message });
        if (!res.headersSent) sendJson(res, status, { error: (err as Error).message });
      }
    })();
  });

  server.keepAliveTimeout = options.keepAliveTimeoutMs;
  server.on('clientError', (_err, socket) => {
    if (socket.writable) socket.end('HTTP/1.1 400 Bad Request\r\n\r\n');
  });
  return server;
}
