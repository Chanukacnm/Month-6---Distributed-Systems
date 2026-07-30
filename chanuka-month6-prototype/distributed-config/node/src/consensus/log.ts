/**
 * Raft log with snapshot-aware indexing.
 *
 * Indices are 1-based and global. After compaction the first `lastIncludedIndex`
 * entries no longer exist in memory, so all lookups translate a global index to
 * an offset in `entries` and return `null` for anything below the snapshot
 * boundary. `termAt(lastIncludedIndex)` still answers, because AppendEntries
 * consistency checks need the term at the snapshot boundary.
 */

import type { LogEntry } from './types.ts';

export class RaftLog {
  private entries: LogEntry[] = [];
  private lastIncludedIndex = 0;
  private lastIncludedTerm = 0;

  static from(entries: LogEntry[], lastIncludedIndex = 0, lastIncludedTerm = 0): RaftLog {
    const log = new RaftLog();
    log.lastIncludedIndex = lastIncludedIndex;
    log.lastIncludedTerm = lastIncludedTerm;
    log.entries = entries.filter((e) => e.index > lastIncludedIndex).sort((a, b) => a.index - b.index);
    log.assertContiguous();
    return log;
  }

  private assertContiguous(): void {
    let expected = this.lastIncludedIndex + 1;
    for (const entry of this.entries) {
      if (entry.index !== expected) {
        throw new Error(`log is not contiguous: expected index ${expected}, found ${entry.index}`);
      }
      expected++;
    }
  }

  get snapshotIndex(): number {
    return this.lastIncludedIndex;
  }

  get snapshotTerm(): number {
    return this.lastIncludedTerm;
  }

  /** First index still present in memory. */
  get firstIndex(): number {
    return this.lastIncludedIndex + 1;
  }

  get lastIndex(): number {
    const last = this.entries[this.entries.length - 1];
    return last ? last.index : this.lastIncludedIndex;
  }

  get lastTerm(): number {
    const last = this.entries[this.entries.length - 1];
    return last ? last.term : this.lastIncludedTerm;
  }

  get length(): number {
    return this.entries.length;
  }

  /** Number of entries the log conceptually holds, including compacted ones. */
  get totalEntries(): number {
    return this.lastIndex;
  }

  entryAt(index: number): LogEntry | null {
    if (index <= this.lastIncludedIndex || index > this.lastIndex) return null;
    return this.entries[index - this.lastIncludedIndex - 1] ?? null;
  }

  /** Term at `index`, or null when the index is unknown (compacted away or in the future). */
  termAt(index: number): number | null {
    if (index === 0) return 0;
    if (index === this.lastIncludedIndex) return this.lastIncludedTerm;
    return this.entryAt(index)?.term ?? null;
  }

  has(index: number, term: number): boolean {
    return this.termAt(index) === term;
  }

  /** Entries in [from, from + max). Empty when `from` is beyond the log. */
  slice(from: number, max: number): LogEntry[] {
    if (from <= this.lastIncludedIndex) return [];
    const start = from - this.lastIncludedIndex - 1;
    if (start < 0 || start >= this.entries.length) return [];
    return this.entries.slice(start, start + max);
  }

  all(): LogEntry[] {
    return [...this.entries];
  }

  /** Appends entries that must continue directly from `lastIndex`. */
  append(entries: LogEntry[]): void {
    for (const entry of entries) {
      if (entry.index !== this.lastIndex + 1) {
        throw new Error(`append out of order: log ends at ${this.lastIndex}, got index ${entry.index}`);
      }
      this.entries.push(entry);
    }
  }

  /** Drops every entry with index >= `index`. Returns the number removed. */
  truncateFrom(index: number): number {
    if (index > this.lastIndex) return 0;
    const keep = Math.max(0, index - this.lastIncludedIndex - 1);
    const removed = this.entries.length - keep;
    this.entries.length = keep;
    return removed;
  }

  /**
   * Merges follower-side entries from a leader (AppendEntries §5.3):
   *  - identical entries are skipped,
   *  - the first conflicting entry and everything after it is deleted,
   *  - remaining new entries are appended.
   *
   * Returns the entries that were actually written, so the caller only pays for
   * fsync on genuinely new data, and whether a truncation occurred.
   */
  mergeFromLeader(entries: LogEntry[]): { appended: LogEntry[]; truncated: boolean } {
    let truncated = false;
    let firstNew = 0;
    for (; firstNew < entries.length; firstNew++) {
      const incoming = entries[firstNew] as LogEntry;
      const localTerm = this.termAt(incoming.index);
      if (localTerm === null) break;
      if (localTerm !== incoming.term) {
        this.truncateFrom(incoming.index);
        truncated = true;
        break;
      }
    }
    const remaining = entries.slice(firstNew);
    if (remaining.length > 0) this.append(remaining);
    return { appended: remaining, truncated };
  }

  /**
   * Compacts the log up to and including `index`, which must already be applied
   * to the state machine.
   */
  compactTo(index: number, term: number): void {
    if (index <= this.lastIncludedIndex) return;
    if (index > this.lastIndex) {
      throw new Error(`cannot compact past the end of the log (index ${index} > last ${this.lastIndex})`);
    }
    const keepFrom = index - this.lastIncludedIndex;
    this.entries = this.entries.slice(keepFrom);
    this.lastIncludedIndex = index;
    this.lastIncludedTerm = term;
  }

  /** Discards all entries and rebases the log onto an installed snapshot. */
  resetToSnapshot(index: number, term: number): void {
    this.entries = [];
    this.lastIncludedIndex = index;
    this.lastIncludedTerm = term;
  }

  /**
   * Candidate log comparison (§5.4.1): a log is at least as up to date if its
   * last term is higher, or the terms match and it is at least as long.
   */
  isUpToDateAgainst(lastLogTerm: number, lastLogIndex: number): boolean {
    if (lastLogTerm !== this.lastTerm) return lastLogTerm > this.lastTerm;
    return lastLogIndex >= this.lastIndex;
  }

  /** First index of the term that owns `index`; used for fast conflict back-off. */
  firstIndexOfTerm(index: number): number {
    const term = this.termAt(index);
    if (term === null) return this.firstIndex;
    let cursor = index;
    while (cursor > this.firstIndex && this.termAt(cursor - 1) === term) cursor--;
    return cursor;
  }
}
