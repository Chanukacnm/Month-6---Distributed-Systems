/**
 * Durable storage for Raft's persistent state.
 *
 * Raft requires currentTerm, votedFor and the log to survive a crash *before*
 * an RPC is answered (§5.1, Figure 2 "Persistent state on all servers"). This
 * module provides that with three artefacts under `dataDir`:
 *
 *   meta.json      { currentTerm, votedFor }  - atomically replaced
 *   log.jsonl      one JSON entry per line, append-only
 *   snapshot.json  { lastIncludedIndex, lastIncludedTerm, state }
 *
 * Appends from concurrent proposals are coalesced into a single write + fsync
 * (group commit), which keeps write amplification low without weakening the
 * durability guarantee: a proposal is only acknowledged after its own fsync
 * has completed.
 */

import { createReadStream } from 'node:fs';
import { open, mkdir, readFile, rename, rm, stat, writeFile, type FileHandle } from 'node:fs/promises';
import { createInterface } from 'node:readline';
import { join } from 'node:path';
import type { LogEntry } from '../consensus/types.ts';

export type PersistentMeta = { currentTerm: number; votedFor: string | null };

export type SnapshotRecord = {
  lastIncludedIndex: number;
  lastIncludedTerm: number;
  state: unknown;
  createdAt: number;
};

export type StorageOptions = { dataDir: string; fsync?: boolean };

export type LoadedState = {
  meta: PersistentMeta;
  entries: LogEntry[];
  snapshot: SnapshotRecord | null;
  /** Human-readable description of any damage repaired while loading. */
  repairs: string[];
};

type AppendTask = { kind: 'append'; entries: LogEntry[]; resolve: () => void; reject: (err: unknown) => void };
type RewriteTask = { kind: 'rewrite'; snapshot: () => LogEntry[]; resolve: () => void; reject: (err: unknown) => void };
type Task = AppendTask | RewriteTask;

export class Storage {
  private readonly dataDir: string;
  private readonly fsyncEnabled: boolean;
  private readonly metaPath: string;
  private readonly logPath: string;
  private readonly snapshotPath: string;

  private logHandle: FileHandle | null = null;
  /**
   * Single ordered queue for *every* mutation of the log file.
   *
   * Appends and whole-file rewrites (compaction, follower truncation) must never
   * interleave. They used to run independently, and chaos experiment 5 caught
   * the consequence: a rewrite swapped the file out from under an append that
   * was still queued, and the node came back with a gap in its log
   * ("expected index 4364, found 4365") and refused to start.
   */
  private queue: Task[] = [];
  private draining = false;
  private closed = false;
  private bytesWritten = 0;
  /**
   * Highest index known to be in the file. An append task skips entries at or
   * below it, which is what makes an append that was enqueued *after* a rewrite
   * (and is therefore already contained in the rewrite's payload) idempotent
   * instead of a duplicate.
   */
  private durableThroughIndex = 0;

  constructor(options: StorageOptions) {
    this.dataDir = options.dataDir;
    this.fsyncEnabled = options.fsync ?? true;
    this.metaPath = join(this.dataDir, 'meta.json');
    this.logPath = join(this.dataDir, 'log.jsonl');
    this.snapshotPath = join(this.dataDir, 'snapshot.json');
  }

  /** Recovers persistent state from disk, tolerating a torn final log line. */
  async load(): Promise<LoadedState> {
    await mkdir(this.dataDir, { recursive: true });

    const meta = await this.readMeta();
    const snapshot = await this.readSnapshot();
    // readLog may repair a torn or discontinuous tail, which opens the handle.
    const { entries, repairs } = await this.readLog();

    this.logHandle ??= await open(this.logPath, 'a');
    this.bytesWritten = await this.fileSize(this.logPath);
    this.durableThroughIndex = entries[entries.length - 1]?.index ?? snapshot?.lastIncludedIndex ?? 0;

    return { meta, entries, snapshot, repairs };
  }

  private async fileSize(path: string): Promise<number> {
    try {
      return (await stat(path)).size;
    } catch {
      return 0;
    }
  }

  private async readMeta(): Promise<PersistentMeta> {
    try {
      const parsed = JSON.parse(await readFile(this.metaPath, 'utf8')) as PersistentMeta;
      if (typeof parsed.currentTerm !== 'number' || parsed.currentTerm < 0) throw new Error('corrupt meta.json');
      return { currentTerm: parsed.currentTerm, votedFor: parsed.votedFor ?? null };
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return { currentTerm: 0, votedFor: null };
      throw err;
    }
  }

  private async readSnapshot(): Promise<SnapshotRecord | null> {
    try {
      return JSON.parse(await readFile(this.snapshotPath, 'utf8')) as SnapshotRecord;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null;
      throw err;
    }
  }

  /**
   * Reads and, if necessary, repairs the log.
   *
   * Two kinds of damage are tolerated, and both are repaired by truncating at
   * the damaged record and rewriting the file:
   *
   *   torn record   - the process was killed mid-append. That entry was never
   *                   acknowledged, so discarding it is exactly right.
   *   discontinuity - a gap or duplicate index. Raft's Log Matching property
   *                   requires a contiguous log, so nothing after the break can
   *                   be trusted or even interpreted.
   *
   * Truncating is safe rather than lossy: anything genuinely committed exists on
   * a majority of members, and the leader's AppendEntries consistency check will
   * detect the shortfall and back-fill from the truncation point. Refusing to
   * start instead - the previous behaviour - turned recoverable damage into a
   * crash loop that needed an operator.
   */
  private async readLog(): Promise<{ entries: LogEntry[]; repairs: string[] }> {
    if ((await this.fileSize(this.logPath)) === 0) return { entries: [], repairs: [] };
    const entries: LogEntry[] = [];
    const repairs: string[] = [];
    const stream = createReadStream(this.logPath, { encoding: 'utf8' });
    const reader = createInterface({ input: stream, crlfDelay: Infinity });
    let lineNo = 0;
    let expectedIndex: number | null = null;
    let damaged = false;

    try {
      for await (const line of reader) {
        lineNo++;
        if (line.trim() === '') continue;
        if (damaged) continue; // everything after the break is discarded

        let entry: LogEntry;
        try {
          entry = JSON.parse(line) as LogEntry;
          if (typeof entry.index !== 'number' || typeof entry.term !== 'number' || !entry.command) {
            throw new Error('missing required fields');
          }
        } catch {
          repairs.push(`log.jsonl line ${lineNo}: unreadable record, truncated from here (kept ${entries.length} entries)`);
          damaged = true;
          continue;
        }

        if (expectedIndex !== null && entry.index !== expectedIndex) {
          repairs.push(
            `log.jsonl line ${lineNo}: expected index ${expectedIndex}, found ${entry.index}; truncated from here (kept ${entries.length} entries)`,
          );
          damaged = true;
          continue;
        }

        entries.push(entry);
        expectedIndex = entry.index + 1;
      }
    } finally {
      reader.close();
      stream.close();
    }

    if (damaged) await this.rewriteLog(entries);
    return { entries, repairs };
  }

  async saveMeta(meta: PersistentMeta): Promise<void> {
    const tmp = `${this.metaPath}.tmp`;
    const handle = await open(tmp, 'w');
    try {
      await handle.writeFile(JSON.stringify(meta), 'utf8');
      if (this.fsyncEnabled) await handle.sync();
    } finally {
      await handle.close();
    }
    await rename(tmp, this.metaPath);
  }

  /**
   * Appends entries durably. Concurrent callers are batched into one write and
   * one fsync; each caller's promise resolves only once that fsync returns.
   */
  async appendEntries(entries: LogEntry[]): Promise<void> {
    if (this.closed) throw new Error('storage is closed');
    if (entries.length === 0) return;
    return new Promise<void>((resolve, reject) => {
      this.queue.push({ kind: 'append', entries, resolve, reject });
      void this.drain();
    });
  }

  /**
   * Replaces the whole log file. Used when a follower truncates conflicting
   * entries and after compaction, both rare compared to appends.
   *
   * The payload is supplied as a *callback* rather than an array so it is
   * sampled at execution time, once every previously queued append has landed.
   * Passing an array would capture the log as it looked when the rewrite was
   * requested, which is not the same thing.
   */
  async rewriteLog(entries: LogEntry[] | (() => LogEntry[])): Promise<void> {
    if (this.closed) throw new Error('storage is closed');
    const snapshot = typeof entries === 'function' ? entries : () => entries;
    return new Promise<void>((resolve, reject) => {
      this.queue.push({ kind: 'rewrite', snapshot, resolve, reject });
      void this.drain();
    });
  }

  /**
   * Executes queued tasks strictly in order. Consecutive appends are coalesced
   * into a single write + fsync (group commit), but a rewrite is always executed
   * alone, so it can never overlap an append.
   */
  private async drain(): Promise<void> {
    if (this.draining) return;
    this.draining = true;
    try {
      while (this.queue.length > 0) {
        const next = this.queue[0] as Task;
        if (next.kind === 'append') {
          const batch: AppendTask[] = [];
          while (this.queue.length > 0 && (this.queue[0] as Task).kind === 'append') {
            batch.push(this.queue.shift() as AppendTask);
          }
          await this.runAppend(batch);
        } else {
          this.queue.shift();
          await this.runRewrite(next);
        }
      }
    } finally {
      this.draining = false;
    }
  }

  private async runAppend(batch: AppendTask[]): Promise<void> {
    // Skip anything a rewrite has already put in the file.
    const fresh = batch.flatMap((task) => task.entries).filter((entry) => entry.index > this.durableThroughIndex);
    if (fresh.length === 0) {
      for (const task of batch) task.resolve();
      return;
    }
    const payload = fresh.map((entry) => JSON.stringify(entry) + '\n').join('');
    try {
      const handle = this.logHandle;
      if (!handle) throw new Error('storage not opened');
      await handle.write(payload);
      if (this.fsyncEnabled) await handle.sync();
      this.bytesWritten += Buffer.byteLength(payload);
      this.durableThroughIndex = Math.max(this.durableThroughIndex, fresh[fresh.length - 1]?.index ?? 0);
      for (const task of batch) task.resolve();
    } catch (err) {
      for (const task of batch) task.reject(err);
    }
  }

  private async runRewrite(task: RewriteTask): Promise<void> {
    try {
      const entries = task.snapshot();
      const payload = entries.map((entry) => JSON.stringify(entry) + '\n').join('');
      const tmp = `${this.logPath}.tmp`;
      const handle = await open(tmp, 'w');
      try {
        await handle.writeFile(payload, 'utf8');
        if (this.fsyncEnabled) await handle.sync();
      } finally {
        await handle.close();
      }
      if (this.logHandle) {
        await this.logHandle.close();
        this.logHandle = null;
      }
      await rename(tmp, this.logPath);
      this.logHandle = await open(this.logPath, 'a');
      this.bytesWritten = Buffer.byteLength(payload);
      // After a truncation the file may end *earlier* than before, so this is a
      // plain assignment rather than a max().
      this.durableThroughIndex = entries[entries.length - 1]?.index ?? 0;
      task.resolve();
    } catch (err) {
      task.reject(err);
    }
  }

  /**
   * Writes a snapshot atomically and durably.
   *
   * The fsync is not optional even when `fsync` is disabled for log appends:
   * the caller truncates the log immediately after this returns, so a snapshot
   * still sitting in the page cache when the machine loses power would take the
   * only copy of that data with it.
   */
  async saveSnapshot(snapshot: SnapshotRecord): Promise<void> {
    const tmp = `${this.snapshotPath}.tmp`;
    const handle = await open(tmp, 'w');
    try {
      await handle.writeFile(JSON.stringify(snapshot), 'utf8');
      await handle.sync();
    } finally {
      await handle.close();
    }
    await rename(tmp, this.snapshotPath);
  }

  logSizeBytes(): number {
    return this.bytesWritten;
  }

  async destroy(): Promise<void> {
    await this.close();
    await rm(this.dataDir, { recursive: true, force: true });
  }

  async close(): Promise<void> {
    this.closed = true;
    // Let the queue finish so no caller is left with an unresolved promise and
    // no half-written rewrite is left behind.
    while (this.draining) await new Promise((r) => setTimeout(r, 1));
    if (this.logHandle) {
      await this.logHandle.close();
      this.logHandle = null;
    }
  }
}

/** In-memory storage used by unit tests and the in-process integration harness. */
export class MemoryStorage {
  private meta: PersistentMeta = { currentTerm: 0, votedFor: null };
  private entries: LogEntry[] = [];
  private snapshot: SnapshotRecord | null = null;

  async load(): Promise<LoadedState> {
    return { meta: { ...this.meta }, entries: [...this.entries], snapshot: this.snapshot, repairs: [] };
  }

  async saveMeta(meta: PersistentMeta): Promise<void> {
    this.meta = { ...meta };
  }

  async appendEntries(entries: LogEntry[]): Promise<void> {
    this.entries.push(...entries);
  }

  async rewriteLog(entries: LogEntry[] | (() => LogEntry[])): Promise<void> {
    this.entries = typeof entries === 'function' ? [...entries()] : [...entries];
  }

  async saveSnapshot(snapshot: SnapshotRecord): Promise<void> {
    this.snapshot = snapshot;
  }

  logSizeBytes(): number {
    return this.entries.reduce((sum, e) => sum + JSON.stringify(e).length + 1, 0);
  }

  async close(): Promise<void> {
    // Nothing to flush: this implementation never leaves the process.
  }

  async destroy(): Promise<void> {
    this.entries = [];
    this.snapshot = null;
    this.meta = { currentTerm: 0, votedFor: null };
  }
}

export type StorageLike = Pick<Storage, 'load' | 'saveMeta' | 'appendEntries' | 'rewriteLog' | 'saveSnapshot' | 'logSizeBytes' | 'close'>;
