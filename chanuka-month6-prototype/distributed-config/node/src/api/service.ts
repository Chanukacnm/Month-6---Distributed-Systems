/**
 * Configuration service: the client-facing semantics layered over Raft.
 *
 * Consistency contract
 * --------------------
 * Writes  - go through Raft. A 2xx means the entry is committed on a quorum and
 *           applied locally, so it is durable across the loss of any one node.
 * Reads   - `linearizable` (default) uses ReadIndex, so a read never observes a
 *           state older than any write that completed before it started.
 *           `stale` reads local state without a quorum check: cheaper and
 *           available in a minority partition, but may be arbitrarily behind.
 *           Every response states which mode served it.
 */

import type { RaftNode } from '../consensus/raft.ts';
import type { Logger } from '../observability/logger.ts';
import type { Metrics } from '../observability/metrics.ts';
import type { ConfigRecord, KeyValueStore } from '../storage/kv.ts';

export type ReadConsistency = 'linearizable' | 'stale';

export class ValidationError extends Error {
  readonly code = 'INVALID_ARGUMENT';

  constructor(message: string) {
    super(message);
    this.name = 'ValidationError';
  }
}

export const KEY_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._\-/]{0,255}$/;
export const MAX_VALUE_BYTES = 64 * 1024;

export type WriteOutcome = {
  key: string;
  value: string;
  version: number;
  raftIndex: number;
  term: number;
};

export type ReadOutcome = {
  record: ConfigRecord | null;
  consistency: ReadConsistency;
  readIndex: number;
};

export type ServiceOptions = {
  raft: RaftNode;
  store: KeyValueStore;
  metrics: Metrics;
  logger: Logger;
  timeoutMs: number;
};

export class ConfigService {
  private readonly raft: RaftNode;
  private readonly store: KeyValueStore;
  private readonly metrics: Metrics;
  private readonly logger: Logger;
  private readonly timeoutMs: number;

  constructor(options: ServiceOptions) {
    this.raft = options.raft;
    this.store = options.store;
    this.metrics = options.metrics;
    this.logger = options.logger;
    this.timeoutMs = options.timeoutMs;
  }

  static validateKey(key: string): void {
    if (typeof key !== 'string' || !KEY_PATTERN.test(key)) {
      throw new ValidationError(
        'key must be 1-256 characters of [A-Za-z0-9._-/] and start with an alphanumeric character',
      );
    }
    if (key.includes('//') || key.endsWith('/')) {
      throw new ValidationError('key must not contain empty path segments');
    }
  }

  /**
   * A list prefix is laxer than a key: it may end with `/` so that `app/`
   * selects a whole subtree, and the empty prefix means "everything".
   */
  static validatePrefix(prefix: string): void {
    if (prefix === '') return;
    if (prefix.length > 256 || !/^[A-Za-z0-9][A-Za-z0-9._\-/]*$/.test(prefix) || prefix.includes('//')) {
      throw new ValidationError('prefix must be up to 256 characters of [A-Za-z0-9._-/] with no empty path segments');
    }
  }

  static validateValue(value: unknown): string {
    if (typeof value !== 'string') throw new ValidationError('body must be {"value": "<string>"}');
    const size = Buffer.byteLength(value, 'utf8');
    if (size > MAX_VALUE_BYTES) {
      throw new ValidationError(`value must be at most ${MAX_VALUE_BYTES} bytes, got ${size}`);
    }
    return value;
  }

  async set(key: string, rawValue: unknown, requestId?: string): Promise<WriteOutcome> {
    ConfigService.validateKey(key);
    const value = ConfigService.validateValue(rawValue);

    const proposal = await this.raft.propose(
      { op: 'set', key, value },
      { timeoutMs: this.timeoutMs, ...(requestId ? { requestId } : {}) },
    );
    const result = proposal.result;
    if (result.op !== 'set') {
      throw new Error(`unexpected apply result for set: ${result.op}`);
    }
    this.logger.info('config write committed', {
      key,
      version: result.record.version,
      raft_index: proposal.index,
      request_id: requestId,
    });
    return {
      key,
      value: result.record.value,
      version: result.record.version,
      raftIndex: proposal.index,
      term: proposal.term,
    };
  }

  async delete(key: string, requestId?: string): Promise<{ deleted: boolean; raftIndex: number; term: number }> {
    ConfigService.validateKey(key);
    const proposal = await this.raft.propose(
      { op: 'delete', key },
      { timeoutMs: this.timeoutMs, ...(requestId ? { requestId } : {}) },
    );
    const result = proposal.result;
    if (result.op !== 'delete') throw new Error(`unexpected apply result for delete: ${result.op}`);
    this.logger.info('config delete committed', { key, deleted: result.deleted, raft_index: proposal.index });
    return { deleted: result.deleted, raftIndex: proposal.index, term: proposal.term };
  }

  async get(key: string, consistency: ReadConsistency): Promise<ReadOutcome> {
    ConfigService.validateKey(key);
    if (consistency === 'stale') {
      this.metrics.staleReads.inc({ node: this.raft.nodeId });
      return { record: this.store.get(key) ?? null, consistency, readIndex: this.store.lastApplied };
    }
    const readIndex = await this.raft.readIndex({ timeoutMs: this.timeoutMs });
    return { record: this.store.get(key) ?? null, consistency, readIndex };
  }

  async list(prefix: string | undefined, consistency: ReadConsistency): Promise<{ records: ConfigRecord[]; consistency: ReadConsistency; readIndex: number }> {
    if (prefix !== undefined) ConfigService.validatePrefix(prefix);
    if (consistency === 'stale') {
      this.metrics.staleReads.inc({ node: this.raft.nodeId });
      return { records: this.store.list(prefix), consistency, readIndex: this.store.lastApplied };
    }
    const readIndex = await this.raft.readIndex({ timeoutMs: this.timeoutMs });
    return { records: this.store.list(prefix), consistency, readIndex };
  }

  /** Local, quorum-free view of applied state. Used by admin diff tooling. */
  digest(): { digest: string; keys: number; lastApplied: number } {
    return { digest: this.store.digest(), keys: this.store.size(), lastApplied: this.store.lastApplied };
  }
}

export function parseConsistency(value: string | null): ReadConsistency {
  if (value === null || value === '' || value === 'linearizable' || value === 'strong') return 'linearizable';
  if (value === 'stale' || value === 'eventual' || value === 'local') return 'stale';
  throw new ValidationError(`unknown consistency "${value}", expected "linearizable" or "stale"`);
}
