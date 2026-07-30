/** Timed HTTP client for the load generator and chaos harness. */

export type Attempt<T = unknown> = {
  ok: boolean;
  status: number;
  ms: number;
  body: T | null;
  /** Application error code (`NO_LEADER`, `NO_QUORUM`, ...) or a transport reason. */
  code: string | null;
  servedBy: string | null;
};

export async function request<T = unknown>(
  url: string,
  options: { method?: string; body?: unknown; timeoutMs?: number } = {},
): Promise<Attempt<T>> {
  const method = options.method ?? 'GET';
  const timeoutMs = options.timeoutMs ?? 5000;
  const startedAt = performance.now();
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(url, {
      method,
      signal: controller.signal,
      ...(options.body === undefined
        ? {}
        : { body: JSON.stringify(options.body), headers: { 'content-type': 'application/json' } }),
    });
    const text = await response.text();
    let parsed: unknown = null;
    if (text.length > 0) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = { raw: text };
      }
    }
    const code = (parsed as { code?: string } | null)?.code ?? null;
    return {
      ok: response.ok,
      status: response.status,
      ms: performance.now() - startedAt,
      body: parsed as T,
      code: response.ok ? null : code,
      servedBy: response.headers.get('x-config-node'),
    };
  } catch (err) {
    const aborted = (err as Error).name === 'AbortError';
    return {
      ok: false,
      status: 0,
      ms: performance.now() - startedAt,
      body: null,
      code: aborted ? 'CLIENT_TIMEOUT' : 'CONNECTION_ERROR',
      servedBy: null,
    };
  } finally {
    clearTimeout(timer);
  }
}

export const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

export async function waitUntil(
  predicate: () => boolean | Promise<boolean>,
  options: { timeoutMs: number; intervalMs?: number; description: string },
): Promise<number> {
  const interval = options.intervalMs ?? 50;
  const startedAt = Date.now();
  const deadline = startedAt + options.timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return Date.now() - startedAt;
    await sleep(interval);
  }
  throw new Error(`timed out after ${options.timeoutMs}ms waiting for ${options.description}`);
}
