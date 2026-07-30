/**
 * Small HTTP helpers built directly on node:http.
 *
 * We use node:http rather than fetch for the consensus path because heartbeats
 * run every 150ms per peer and need a pinned keep-alive pool plus a hard,
 * per-request deadline that also covers connect and response-body time.
 */

import http from 'node:http';
import type { IncomingMessage, ServerResponse } from 'node:http';

export const peerAgent = new http.Agent({
  keepAlive: true,
  keepAliveMsecs: 1000,
  maxSockets: 64,
  maxFreeSockets: 16,
});

export class HttpError extends Error {
  readonly status: number;
  readonly body: unknown;

  constructor(status: number, message: string, body?: unknown) {
    super(message);
    this.name = 'HttpError';
    this.status = status;
    this.body = body;
  }
}

export type PostJsonOptions = {
  timeoutMs: number;
  agent?: http.Agent;
  headers?: Record<string, string>;
};

/** POSTs JSON and parses a JSON response, failing hard on timeout or non-2xx. */
export function postJson<TResponse>(url: string, body: unknown, options: PostJsonOptions): Promise<TResponse> {
  return requestJson<TResponse>('POST', url, body, options);
}

export function getJson<TResponse>(url: string, options: PostJsonOptions): Promise<TResponse> {
  return requestJson<TResponse>('GET', url, undefined, options);
}

/** Turns a completed response into either a parsed body or an HttpError. */
function decodeResponse<T>(status: number, text: string, url: string): { value?: T; error?: Error } {
  let parsed: unknown = undefined;
  if (text.length > 0) {
    try {
      parsed = JSON.parse(text);
    } catch {
      return { error: new HttpError(status, `non-JSON response from ${url}`) };
    }
  }
  if (status < 200 || status >= 300) {
    return { error: new HttpError(status, `HTTP ${status} from ${url}`, parsed) };
  }
  return { value: parsed as T };
}

export function requestJson<TResponse>(
  method: string,
  url: string,
  body: unknown,
  options: PostJsonOptions,
): Promise<TResponse> {
  const payload = body === undefined ? null : Buffer.from(JSON.stringify(body));
  const target = new URL(url);

  return new Promise<TResponse>((resolve, reject) => {
    let settled = false;
    const finish = (fn: () => void): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      fn();
    };

    const onResponse = (response: IncomingMessage): void => {
      const chunks: Buffer[] = [];
      const onEnd = (): void => {
        const decoded = decodeResponse<TResponse>(
          response.statusCode ?? 0,
          Buffer.concat(chunks).toString('utf8'),
          url,
        );
        finish(() => (decoded.error ? reject(decoded.error) : resolve(decoded.value as TResponse)));
      };
      response.on('data', (chunk: Buffer) => chunks.push(chunk));
      response.on('end', onEnd);
      response.on('error', (err) => finish(() => reject(err)));
    };

    const request = http.request(
      {
        method,
        protocol: target.protocol,
        hostname: target.hostname,
        port: target.port,
        path: `${target.pathname}${target.search}`,
        agent: options.agent ?? peerAgent,
        headers: {
          accept: 'application/json',
          ...(payload ? { 'content-type': 'application/json', 'content-length': String(payload.byteLength) } : {}),
          ...options.headers,
        },
      },
      onResponse,
    );

    const timer = setTimeout(() => {
      finish(() => {
        request.destroy();
        reject(new HttpError(0, `timeout after ${options.timeoutMs}ms calling ${url}`));
      });
    }, options.timeoutMs);
    // Do not hold the event loop open on a pending RPC during shutdown.
    if (typeof timer.unref === 'function') timer.unref();

    request.on('error', (err) => finish(() => reject(err)));
    if (payload) request.write(payload);
    request.end();
  });
}

/** Reads and parses a JSON request body, with a hard size cap. */
export async function readJsonBody<T>(req: IncomingMessage, maxBytes = 1024 * 1024): Promise<T | undefined> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    const buffer = chunk as Buffer;
    size += buffer.byteLength;
    if (size > maxBytes) throw new HttpError(413, 'request body too large');
    chunks.push(buffer);
  }
  if (size === 0) return undefined;
  const text = Buffer.concat(chunks).toString('utf8');
  try {
    return JSON.parse(text) as T;
  } catch {
    throw new HttpError(400, 'request body is not valid JSON');
  }
}

export function sendJson(res: ServerResponse, status: number, body: unknown, headers: Record<string, string> = {}): void {
  const payload = Buffer.from(JSON.stringify(body ?? null));
  res.writeHead(status, {
    'content-type': 'application/json',
    'content-length': String(payload.byteLength),
    'cache-control': 'no-store',
    ...headers,
  });
  res.end(payload);
}

export function sendText(res: ServerResponse, status: number, body: string, contentType = 'text/plain; charset=utf-8'): void {
  const payload = Buffer.from(body);
  res.writeHead(status, { 'content-type': contentType, 'content-length': String(payload.byteLength) });
  res.end(payload);
}
