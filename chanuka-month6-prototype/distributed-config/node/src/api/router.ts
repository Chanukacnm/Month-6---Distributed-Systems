/**
 * Minimal path router with `:param` segments.
 *
 * Routes carry a stable `template` used as the Prometheus `route` label, which
 * keeps metric cardinality bounded no matter how many config keys exist.
 */

import type { IncomingMessage, ServerResponse } from 'node:http';

export type RouteContext = {
  req: IncomingMessage;
  res: ServerResponse;
  params: Record<string, string>;
  query: URLSearchParams;
  pathname: string;
  route: string;
  /** Raw request body, read once by the server so it can also be proxied. */
  raw: Buffer | null;
  /** Parses `raw` as JSON. Throws HttpError(400) on malformed input. */
  json<T>(): T | undefined;
};

export type Handler = (ctx: RouteContext) => Promise<void> | void;

type Route = { method: string; segments: string[]; template: string; handler: Handler };

export class Router {
  private readonly routes: Route[] = [];

  add(method: string, template: string, handler: Handler): this {
    this.routes.push({
      method: method.toUpperCase(),
      segments: template.split('/').filter((s) => s !== ''),
      template,
      handler,
    });
    return this;
  }

  get(template: string, handler: Handler): this {
    return this.add('GET', template, handler);
  }

  put(template: string, handler: Handler): this {
    return this.add('PUT', template, handler);
  }

  post(template: string, handler: Handler): this {
    return this.add('POST', template, handler);
  }

  delete(template: string, handler: Handler): this {
    return this.add('DELETE', template, handler);
  }

  /** Attempts to bind `parts` to a route's segments, returning captured params. */
  private static bind(route: Route, parts: string[]): Record<string, string> | null {
    const hasWildcard = route.segments.at(-1)?.startsWith('*') ?? false;
    if (hasWildcard ? parts.length < route.segments.length : route.segments.length !== parts.length) return null;

    const params: Record<string, string> = {};
    for (let i = 0; i < route.segments.length; i++) {
      const segment = route.segments[i] as string;
      if (segment.startsWith('*')) {
        // Trailing wildcard: capture the rest of the path, so hierarchical
        // config keys like `app/feature/flag` stay a single key.
        params[segment.slice(1)] = parts.slice(i).map(decodeURIComponent).join('/');
        return params;
      }
      const part = parts[i] as string;
      if (segment.startsWith(':')) params[segment.slice(1)] = decodeURIComponent(part);
      else if (segment !== part) return null;
    }
    return params;
  }

  match(method: string, pathname: string): { route: Route; params: Record<string, string> } | null {
    const parts = pathname.split('/').filter((s) => s !== '');
    const wanted = method.toUpperCase();
    for (const route of this.routes) {
      if (route.method !== wanted) continue;
      const params = Router.bind(route, parts);
      if (params) return { route, params };
    }
    return null;
  }

  /** True when the path exists under a different method (for a 405 response). */
  pathExists(pathname: string): boolean {
    const parts = pathname.split('/').filter((s) => s !== '');
    return this.routes.some((route) => Router.bind(route, parts) !== null);
  }
}
