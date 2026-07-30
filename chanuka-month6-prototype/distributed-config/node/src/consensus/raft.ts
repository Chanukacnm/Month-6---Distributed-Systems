/**
 * Raft consensus module.
 *
 * Implements the core protocol from "In Search of an Understandable Consensus
 * Algorithm" (Ongaro & Ousterhout, 2014) plus four extensions from Ongaro's
 * dissertation that matter operationally:
 *
 *   §5.2  leader election with randomised timeouts
 *   §5.3  log replication with the Log Matching property
 *   §5.4  election restriction + no-op commit, giving Leader Completeness
 *   §7    log compaction / snapshots with InstallSnapshot
 *   §6.4  ReadIndex, giving linearizable reads without writing to the log
 *   §9.6  PreVote, so a partitioned member cannot inflate terms on rejoin
 *   §6.2  CheckQuorum, so a partitioned leader steps down instead of serving reads
 *   §3.10 leadership transfer (TimeoutNow) for zero-downtime planned failover
 *
 * Safety properties relied on by the rest of the service:
 *   - Election Safety:      at most one leader per term
 *   - Log Matching:         same index + same term => same command, same prefix
 *   - Leader Completeness:  a committed entry is present in every future leader
 *   - State Machine Safety: no node applies a different command at a given index
 */

import { quorum } from '../config/index.ts';
import type { Logger } from '../observability/logger.ts';
import type { Metrics } from '../observability/metrics.ts';
import type { ApplyResult, KeyValueStore, KvSnapshot } from '../storage/kv.ts';
import type { SnapshotRecord, StorageLike } from '../storage/persistence.ts';
import type { FaultInjector } from '../replication/faults.ts';
import { RaftLog } from './log.ts';
import {
  LeadershipLostError,
  NoQuorumError,
  NotLeaderError,
  TimeoutError,
  type AppendEntriesRequest,
  type AppendEntriesResponse,
  type Command,
  type InstallSnapshotRequest,
  type InstallSnapshotResponse,
  type LogEntry,
  type NodeId,
  type RaftRole,
  type RaftTransport,
  type RequestVoteRequest,
  type RequestVoteResponse,
  type TimeoutNowRequest,
  type TimeoutNowResponse,
} from './types.ts';

export type RaftTiming = {
  heartbeatIntervalMs: number;
  electionTimeoutMinMs: number;
  electionTimeoutMaxMs: number;
  rpcTimeoutMs: number;
  failureDetectorTimeoutMs: number;
  checkQuorumTimeoutMs: number;
  preVote: boolean;
  maxEntriesPerAppend: number;
  snapshotThresholdEntries: number;
};

export type RaftOptions = {
  nodeId: NodeId;
  /** Every member of the cluster, including this node. */
  members: NodeId[];
  transport: RaftTransport;
  storage: StorageLike;
  stateMachine: KeyValueStore;
  metrics: Metrics;
  logger: Logger;
  timing: RaftTiming;
  faults?: FaultInjector;
  random?: () => number;
  clock?: () => number;
};

export type PeerStatus = {
  id: NodeId;
  nextIndex: number;
  matchIndex: number;
  lagEntries: number;
  lastContactMsAgo: number | null;
  reachable: boolean;
};

export type RaftStatus = {
  nodeId: NodeId;
  role: RaftRole;
  term: number;
  leaderId: NodeId | null;
  votedFor: NodeId | null;
  commitIndex: number;
  lastApplied: number;
  lastLogIndex: number;
  lastLogTerm: number;
  /** Highest fsynced index. A gap to lastLogIndex means the disk is behind. */
  persistedIndex: number;
  snapshotIndex: number;
  members: NodeId[];
  quorumSize: number;
  peers: PeerStatus[];
  healthyMembers: number;
  quorumAvailable: boolean;
  leaderSince: number | null;
  lastLeaderContactMsAgo: number | null;
  leaderChanges: number;
  electionsStarted: number;
  transferring: boolean;
};

export type ProposalResult = { index: number; term: number; result: ApplyResult };

type Pending = { term: number; resolve: (result: ApplyResult) => void; reject: (err: unknown) => void };

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

export class RaftNode {
  readonly nodeId: NodeId;
  readonly members: NodeId[];
  readonly peers: NodeId[];
  readonly quorumSize: number;

  private readonly transport: RaftTransport;
  private readonly storage: StorageLike;
  private readonly stateMachine: KeyValueStore;
  private readonly metrics: Metrics;
  private readonly logger: Logger;
  private readonly timing: RaftTiming;
  private readonly faults: FaultInjector | undefined;
  private readonly random: () => number;
  private readonly now: () => number;

  // --- persistent state (Figure 2) ------------------------------------------
  private currentTerm = 0;
  private votedFor: NodeId | null = null;
  private log = new RaftLog();

  // --- volatile state -------------------------------------------------------
  private role: RaftRole = 'follower';
  private commitIndex = 0;
  /**
   * Highest index this node has fsynced. Tracked separately from the in-memory
   * log so the leader can ship an entry to followers while its own fsync is
   * still in flight, and only count itself towards the quorum once the write is
   * durable. Overlapping the two turns a write from fsync + RTT into
   * max(fsync, RTT).
   */
  private persistedIndex = 0;
  private leaderId: NodeId | null = null;
  private leaderSince: number | null = null;
  private lastLeaderContactAt: number | null = null;

  // --- leader state ---------------------------------------------------------
  private readonly nextIndex = new Map<NodeId, number>();
  private readonly matchIndex = new Map<NodeId, number>();
  private readonly lastContactAt = new Map<NodeId, number>();
  private readonly replicating = new Set<NodeId>();
  private readonly pending = new Map<number, Pending>();
  private noopIndex = 0;
  private transferring = false;
  private snapshotInProgress = false;

  // --- timers / lifecycle ---------------------------------------------------
  private electionTimer: NodeJS.Timeout | null = null;
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private started = false;
  private stopped = false;
  private campaignInFlight = false;

  // --- counters for /status -------------------------------------------------
  private leaderChanges = 0;
  private electionsStarted = 0;

  constructor(options: RaftOptions) {
    this.nodeId = options.nodeId;
    this.members = [...options.members];
    this.peers = this.members.filter((id) => id !== this.nodeId);
    this.quorumSize = quorum(this.members.length);
    this.transport = options.transport;
    this.storage = options.storage;
    this.stateMachine = options.stateMachine;
    this.metrics = options.metrics;
    this.timing = options.timing;
    this.faults = options.faults;
    this.random = options.random ?? Math.random;
    this.now = options.clock ?? Date.now;
    this.logger = options.logger.child({ node_id: this.nodeId });
    this.logger.setContextProvider(() => ({ term: this.currentTerm, role: this.role }));
  }

  // =========================================================================
  // Lifecycle
  // =========================================================================

  async start(): Promise<void> {
    if (this.started) throw new Error('raft node already started');
    this.started = true;

    const { meta, entries, snapshot, repairs } = await this.storage.load();
    this.currentTerm = meta.currentTerm;
    this.votedFor = meta.votedFor;

    for (const repair of repairs) {
      // Loud, because it means this node lost log records and will need the
      // leader to back-fill them.
      this.logger.error('repaired damaged log on startup', { repair });
    }

    if (snapshot) {
      this.stateMachine.restore(snapshot.state as KvSnapshot);
      this.log = RaftLog.from(entries, snapshot.lastIncludedIndex, snapshot.lastIncludedTerm);
      // commitIndex is volatile: everything in the snapshot is committed by
      // construction, entries after it must be re-committed by a leader.
      this.commitIndex = snapshot.lastIncludedIndex;
      this.metrics.snapshotIndex.set(snapshot.lastIncludedIndex, { node: this.nodeId });
    } else {
      this.log = RaftLog.from(entries);
      this.commitIndex = 0;
    }
    // Everything recovered from disk is by definition durable.
    this.persistedIndex = this.log.lastIndex;

    this.setRoleMetrics();
    this.metrics.currentTerm.set(this.currentTerm, { node: this.nodeId });
    this.refreshLogMetrics();
    for (const peer of this.peers) {
      this.metrics.peerUp.set(0, { node: this.nodeId, peer });
      this.metrics.replicationLagEntries.set(0, { node: this.nodeId, peer });
    }

    this.logger.info('raft node started', {
      members: this.members,
      quorum: this.quorumSize,
      restored_entries: entries.length,
      snapshot_index: this.log.snapshotIndex,
      last_log_index: this.log.lastIndex,
    });

    this.resetElectionTimer();
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.clearElectionTimer();
    this.clearHeartbeatTimer();
    for (const [, entry] of this.pending) entry.reject(new LeadershipLostError('node is shutting down'));
    this.pending.clear();
    await this.storage.close();
    this.logger.info('raft node stopped');
  }

  // =========================================================================
  // Timers
  // =========================================================================

  private randomElectionTimeout(): number {
    const { electionTimeoutMinMs, electionTimeoutMaxMs } = this.timing;
    return Math.floor(electionTimeoutMinMs + this.random() * (electionTimeoutMaxMs - electionTimeoutMinMs));
  }

  /**
   * Consensus timers are deliberately NOT unref'd. An election timeout that
   * cannot fire because the event loop drained is indistinguishable from a
   * hung cluster, and `stop()` clears every timer, so a shut-down node still
   * lets the process exit.
   */
  private resetElectionTimer(): void {
    this.clearElectionTimer();
    if (this.stopped || this.role === 'leader') return;
    const delay = this.randomElectionTimeout();
    this.electionTimer = setTimeout(() => {
      this.electionTimer = null;
      void this.onElectionTimeout();
    }, delay);
  }

  private clearElectionTimer(): void {
    if (this.electionTimer) {
      clearTimeout(this.electionTimer);
      this.electionTimer = null;
    }
  }

  private startHeartbeat(): void {
    this.clearHeartbeatTimer();
    this.heartbeatTimer = setInterval(() => {
      if (this.role !== 'leader' || this.stopped) return;
      this.checkQuorum();
      for (const peer of this.peers) this.replicatePeer(peer);
      this.refreshPeerMetrics();
    }, this.timing.heartbeatIntervalMs);
  }

  private clearHeartbeatTimer(): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }

  private async onElectionTimeout(): Promise<void> {
    if (this.stopped || this.role === 'leader') return;
    this.logger.warn('election timeout, starting campaign', {
      last_leader: this.leaderId,
      last_leader_contact_ms_ago: this.lastLeaderContactAt === null ? null : this.now() - this.lastLeaderContactAt,
    });
    await this.campaign({ skipPreVote: false });
  }

  // =========================================================================
  // Role transitions
  // =========================================================================

  private setRoleMetrics(): void {
    for (const role of ['follower', 'candidate', 'leader'] as RaftRole[]) {
      this.metrics.role.set(this.role === role ? 1 : 0, { node: this.nodeId, role });
    }
    this.metrics.isLeader.set(this.role === 'leader' ? 1 : 0, { node: this.nodeId });
  }

  private noteLeader(leaderId: NodeId | null): void {
    if (leaderId !== null && leaderId !== this.leaderId) {
      this.leaderChanges++;
      this.metrics.leaderChanges.inc({ node: this.nodeId });
      this.logger.info('observed new leader', { leader: leaderId, previous: this.leaderId });
    }
    this.leaderId = leaderId;
  }

  private async persistMeta(): Promise<void> {
    await this.storage.saveMeta({ currentTerm: this.currentTerm, votedFor: this.votedFor });
  }

  private becomeFollower(term: number, leaderId: NodeId | null, reason: string): void {
    const termChanged = term > this.currentTerm;
    const roleChanged = this.role !== 'follower';
    if (termChanged) {
      this.currentTerm = term;
      this.votedFor = null;
      this.metrics.currentTerm.set(term, { node: this.nodeId });
      this.metrics.termsObserved.inc({ node: this.nodeId });
    }
    this.role = 'follower';
    this.transferring = false;
    this.leaderSince = null;
    this.noteLeader(leaderId);
    this.clearHeartbeatTimer();
    this.setRoleMetrics();
    if (roleChanged || termChanged) {
      this.logger.info('became follower', { reason, term: this.currentTerm, leader: leaderId });
    }
    this.resetElectionTimer();
  }

  private async becomeLeader(): Promise<void> {
    if (this.role !== 'candidate') return;
    this.role = 'leader';
    this.leaderSince = this.now();
    this.transferring = false;
    this.noteLeader(this.nodeId);
    this.clearElectionTimer();
    this.setRoleMetrics();

    const startIndex = this.log.lastIndex + 1;
    for (const peer of this.peers) {
      this.nextIndex.set(peer, startIndex);
      this.matchIndex.set(peer, 0);
      // Treat election as fresh contact so CheckQuorum does not fire instantly.
      this.lastContactAt.set(peer, this.now());
    }
    this.matchIndex.set(this.nodeId, this.persistedIndex);

    this.logger.warn('became leader', { term: this.currentTerm, last_log_index: this.log.lastIndex });
    this.startHeartbeat();

    // §5.4.2: commit a no-op of the current term so that entries carried over
    // from previous terms become committed and readable. Until this commits the
    // leader must not serve linearizable reads.
    //
    // The commit is not awaited here: if the cluster has lost quorum it will
    // never land, and blocking would prevent this node from ever campaigning
    // again. `readIndex` waits on it instead, with a deadline.
    const proposal = this.appendLocal({ op: 'noop' });
    this.noopIndex = proposal.index;
    for (const peer of this.peers) this.replicatePeer(peer);
    this.advanceCommitIndex();
    proposal.promise.then(
      () => this.logger.info('leader ready', { term: this.currentTerm, noop_index: this.noopIndex }),
      (err: unknown) => this.logger.warn('leader no-op did not commit', { err }),
    );
  }

  // =========================================================================
  // Elections
  // =========================================================================

  /**
   * Runs one campaign. With PreVote enabled the node first asks whether it
   * *could* win without touching its own term, which stops a node returning
   * from a partition from forcing the cluster through a term change.
   */
  private async campaign(options: { skipPreVote: boolean }): Promise<void> {
    if (this.stopped || this.role === 'leader' || this.campaignInFlight) return;
    this.campaignInFlight = true;
    try {
      if (this.timing.preVote && !options.skipPreVote) {
        const granted = await this.collectVotes({
          term: this.currentTerm + 1,
          preVote: true,
          leadershipTransfer: false,
        });
        if (!granted) {
          this.logger.info('pre-vote failed, staying follower', { attempted_term: this.currentTerm + 1 });
          this.metrics.leaderElections.inc({ node: this.nodeId, result: 'prevote_failed' });
          this.resetElectionTimer();
          return;
        }
      }

      this.currentTerm += 1;
      this.votedFor = this.nodeId;
      this.role = 'candidate';
      this.leaderSince = null;
      // A candidate has no leader. Clearing this makes /ready fail during an
      // election, so a load balancer stops sending writes here immediately.
      this.leaderId = null;
      this.electionsStarted++;
      this.metrics.currentTerm.set(this.currentTerm, { node: this.nodeId });
      this.metrics.termsObserved.inc({ node: this.nodeId });
      this.setRoleMetrics();
      await this.persistMeta();
      this.resetElectionTimer();

      const campaignTerm = this.currentTerm;
      this.logger.warn('campaigning', { term: campaignTerm, skip_pre_vote: options.skipPreVote });

      const won = await this.collectVotes({
        term: campaignTerm,
        preVote: false,
        leadershipTransfer: options.skipPreVote,
      });

      if (this.stopped) return;
      if (this.currentTerm !== campaignTerm || this.role !== 'candidate') {
        this.metrics.leaderElections.inc({ node: this.nodeId, result: 'superseded' });
        return;
      }
      if (won) {
        this.metrics.leaderElections.inc({ node: this.nodeId, result: 'won' });
        await this.becomeLeader();
      } else {
        this.metrics.leaderElections.inc({ node: this.nodeId, result: 'lost' });
        this.logger.warn('election lost or inconclusive', { term: campaignTerm });
        this.resetElectionTimer();
      }
    } finally {
      this.campaignInFlight = false;
    }
  }

  /** Sends RequestVote to all peers and resolves as soon as a quorum is reached. */
  private collectVotes(options: { term: number; preVote: boolean; leadershipTransfer: boolean }): Promise<boolean> {
    const request: RequestVoteRequest = {
      term: options.term,
      candidateId: this.nodeId,
      lastLogIndex: this.log.lastIndex,
      lastLogTerm: this.log.lastTerm,
      preVote: options.preVote,
      leadershipTransfer: options.leadershipTransfer,
    };

    return new Promise<boolean>((resolve) => {
      let granted = 1; // vote for self
      let settled = false;
      const finish = (won: boolean): void => {
        if (settled) return;
        settled = true;
        resolve(won);
      };

      if (granted >= this.quorumSize) {
        finish(true);
        return;
      }

      const deadline = setTimeout(() => finish(false), this.timing.electionTimeoutMinMs);

      let outstanding = this.peers.length;
      for (const peer of this.peers) {
        this.transport
          .requestVote(peer, request)
          .then((response) => {
            if (settled) return;
            // A response carrying a newer term always wins, in both rounds.
            if (response.term > this.currentTerm) {
              this.becomeFollower(response.term, null, `higher term in ${options.preVote ? 'pre-vote' : 'vote'} response`);
              clearTimeout(deadline);
              finish(false);
              return;
            }
            if (response.voteGranted) {
              granted++;
              this.logger.debug('vote granted', { peer, pre_vote: options.preVote, term: options.term });
              if (granted >= this.quorumSize) {
                clearTimeout(deadline);
                finish(true);
              }
            } else {
              this.logger.debug('vote denied', { peer, reason: response.reason, pre_vote: options.preVote });
            }
          })
          .catch((err: unknown) => {
            this.logger.debug('vote rpc failed', { peer, err: (err as Error).message });
          })
          .finally(() => {
            outstanding--;
            // Once every peer has answered and quorum is impossible, stop early
            // instead of waiting out the election timeout.
            if (outstanding === 0 && granted < this.quorumSize) {
              clearTimeout(deadline);
              finish(false);
            }
          });
      }
    });
  }

  // =========================================================================
  // RPC handlers (inbound)
  // =========================================================================

  /** Applies the inbound half of an injected partition. */
  private inboundBlocked(from: NodeId): boolean {
    return this.faults?.isBlockedInbound(from) ?? false;
  }

  async handleRequestVote(req: RequestVoteRequest): Promise<RequestVoteResponse> {
    if (this.inboundBlocked(req.candidateId)) throw new Error('injected fault: inbound traffic blocked');

    const deny = (reason: string, term = this.currentTerm): RequestVoteResponse => ({
      term,
      voteGranted: false,
      voterId: this.nodeId,
      reason,
    });

    const logUpToDate = this.log.isUpToDateAgainst(req.lastLogTerm, req.lastLogIndex);

    // ---- PreVote round: never mutates persistent state (§9.6) --------------
    if (req.preVote) {
      if (req.term <= this.currentTerm) return deny('stale_term');
      if (!logUpToDate) return deny('log_behind');
      // Do not disturb a leader we heard from recently. This is the property
      // that keeps a rejoining minority node from triggering an election.
      if (!req.leadershipTransfer && this.hasRecentLeaderContact()) return deny('leader_alive');
      return { term: this.currentTerm, voteGranted: true, voterId: this.nodeId };
    }

    // ---- Real vote --------------------------------------------------------
    if (req.term < this.currentTerm) return deny('stale_term');

    if (req.term > this.currentTerm) {
      this.currentTerm = req.term;
      this.votedFor = null;
      this.metrics.currentTerm.set(this.currentTerm, { node: this.nodeId });
      this.metrics.termsObserved.inc({ node: this.nodeId });
      if (this.role !== 'follower') {
        this.becomeFollower(req.term, null, 'higher term in RequestVote');
      } else {
        this.leaderId = null;
        this.setRoleMetrics();
      }
      await this.persistMeta();
    }

    if (this.votedFor !== null && this.votedFor !== req.candidateId) return deny('already_voted');
    if (!logUpToDate) return deny('log_behind');

    this.votedFor = req.candidateId;
    await this.persistMeta();
    this.resetElectionTimer();
    this.logger.info('granted vote', { candidate: req.candidateId, term: this.currentTerm });
    return { term: this.currentTerm, voteGranted: true, voterId: this.nodeId };
  }

  private hasRecentLeaderContact(): boolean {
    if (this.role === 'leader') return true;
    if (this.leaderId === null || this.lastLeaderContactAt === null) return false;
    return this.now() - this.lastLeaderContactAt < this.timing.electionTimeoutMinMs;
  }

  async handleAppendEntries(req: AppendEntriesRequest): Promise<AppendEntriesResponse> {
    if (this.inboundBlocked(req.leaderId)) throw new Error('injected fault: inbound traffic blocked');

    const reject = (extra: Partial<AppendEntriesResponse> = {}): AppendEntriesResponse => ({
      term: this.currentTerm,
      success: false,
      followerId: this.nodeId,
      lastLogIndex: this.log.lastIndex,
      ...extra,
    });

    // §5.1: reply false if the leader's term is stale.
    if (req.term < this.currentTerm) return reject();

    if (req.term > this.currentTerm) {
      this.becomeFollower(req.term, req.leaderId, 'higher term in AppendEntries');
      await this.persistMeta();
    } else if (this.role !== 'follower') {
      // Same term: a candidate that sees a legitimate leader steps down.
      this.becomeFollower(req.term, req.leaderId, 'leader detected for current term');
    }

    this.noteLeader(req.leaderId);
    this.lastLeaderContactAt = this.now();
    this.resetElectionTimer();

    // The leader is behind our snapshot: tell it to jump forward.
    if (req.prevLogIndex < this.log.snapshotIndex) {
      return reject({ conflictIndex: this.log.snapshotIndex + 1 });
    }

    // §5.3 consistency check.
    const localPrevTerm = this.log.termAt(req.prevLogIndex);
    if (localPrevTerm === null) {
      return reject({ conflictIndex: this.log.lastIndex + 1, needsSnapshot: req.prevLogIndex < this.log.snapshotIndex });
    }
    if (localPrevTerm !== req.prevLogTerm) {
      return reject({
        conflictIndex: this.log.firstIndexOfTerm(req.prevLogIndex),
        conflictTerm: localPrevTerm,
      });
    }

    if (req.entries.length > 0) {
      const { appended, truncated } = this.log.mergeFromLeader(req.entries);
      if (truncated) {
        this.logger.warn('truncated conflicting log entries', { from_index: req.entries[0]?.index });
        // Deferred snapshot: sampled when the rewrite actually runs, after any
        // append already queued ahead of it.
        await this.storage.rewriteLog(() => this.log.all());
      } else if (appended.length > 0) {
        // Durable before acknowledging: the leader may count this ack towards
        // commitment, so the entry must survive a crash here.
        await this.storage.appendEntries(appended);
      }
      // The leader may count this acknowledgement towards commitment, so the
      // response must not be sent until the entries are durable here.
      this.persistedIndex = this.log.lastIndex;
      if (appended.length > 0) {
        this.logger.debug('appended entries', { count: appended.length, last_index: this.log.lastIndex });
      }
    }

    if (req.leaderCommit > this.commitIndex) {
      const next = Math.min(req.leaderCommit, this.log.lastIndex);
      if (next > this.commitIndex) this.setCommitIndex(next);
    }

    this.refreshLogMetrics();
    return { term: this.currentTerm, success: true, followerId: this.nodeId, lastLogIndex: this.log.lastIndex };
  }

  async handleInstallSnapshot(req: InstallSnapshotRequest): Promise<InstallSnapshotResponse> {
    if (this.inboundBlocked(req.leaderId)) throw new Error('injected fault: inbound traffic blocked');

    if (req.term < this.currentTerm) {
      return { term: this.currentTerm, success: false, followerId: this.nodeId };
    }
    if (req.term > this.currentTerm) {
      this.becomeFollower(req.term, req.leaderId, 'higher term in InstallSnapshot');
      await this.persistMeta();
    }
    this.noteLeader(req.leaderId);
    this.lastLeaderContactAt = this.now();
    this.resetElectionTimer();

    if (req.lastIncludedIndex <= this.log.snapshotIndex) {
      return { term: this.currentTerm, success: true, followerId: this.nodeId };
    }

    this.stateMachine.restore(req.data as KvSnapshot);
    this.log.resetToSnapshot(req.lastIncludedIndex, req.lastIncludedTerm);
    this.commitIndex = req.lastIncludedIndex;
    this.persistedIndex = req.lastIncludedIndex;

    const record: SnapshotRecord = {
      lastIncludedIndex: req.lastIncludedIndex,
      lastIncludedTerm: req.lastIncludedTerm,
      state: req.data,
      createdAt: this.now(),
    };
    await this.storage.saveSnapshot(record);
    await this.storage.rewriteLog([]);

    this.metrics.snapshotIndex.set(req.lastIncludedIndex, { node: this.nodeId });
    this.metrics.commitIndex.set(this.commitIndex, { node: this.nodeId });
    this.metrics.lastApplied.set(this.stateMachine.lastApplied, { node: this.nodeId });
    this.refreshLogMetrics();
    this.logger.warn('installed snapshot from leader', {
      leader: req.leaderId,
      last_included_index: req.lastIncludedIndex,
      keys: this.stateMachine.size(),
    });
    return { term: this.currentTerm, success: true, followerId: this.nodeId };
  }

  async handleTimeoutNow(req: TimeoutNowRequest): Promise<TimeoutNowResponse> {
    if (this.inboundBlocked(req.leaderId)) throw new Error('injected fault: inbound traffic blocked');
    if (req.term < this.currentTerm) {
      return { term: this.currentTerm, accepted: false, followerId: this.nodeId };
    }
    this.logger.warn('received TimeoutNow, campaigning immediately', { from: req.leaderId });
    // Leadership transfer bypasses PreVote: the outgoing leader has already
    // verified this node is caught up and has stopped accepting writes.
    void this.campaign({ skipPreVote: true });
    return { term: this.currentTerm, accepted: true, followerId: this.nodeId };
  }

  // =========================================================================
  // Replication (leader side)
  // =========================================================================

  /**
   * Runs (or joins) the replication loop for one peer. At most one AppendEntries
   * per peer is in flight; on success the loop continues immediately while the
   * peer is behind, which pipelines catch-up without waiting for heartbeats.
   */
  private replicatePeer(peer: NodeId): void {
    if (this.replicating.has(peer) || this.role !== 'leader' || this.stopped) return;
    this.replicating.add(peer);
    void (async () => {
      try {
        while (this.role === 'leader' && !this.stopped) {
          const shouldContinue = await this.replicateOnce(peer);
          if (!shouldContinue) break;
        }
      } finally {
        this.replicating.delete(peer);
      }
    })();
  }

  /** Returns true when the peer is still behind and another round should run. */
  private async replicateOnce(peer: NodeId): Promise<boolean> {
    const term = this.currentTerm;
    const next = this.nextIndex.get(peer) ?? this.log.lastIndex + 1;

    if (next <= this.log.snapshotIndex) {
      return this.sendSnapshot(peer);
    }

    const prevLogIndex = next - 1;
    const prevLogTerm = this.log.termAt(prevLogIndex);
    if (prevLogTerm === null) {
      // We compacted past what this peer needs; ship a snapshot instead.
      return this.sendSnapshot(peer);
    }

    const entries = this.log.slice(next, this.timing.maxEntriesPerAppend);
    const request: AppendEntriesRequest = {
      term,
      leaderId: this.nodeId,
      prevLogIndex,
      prevLogTerm,
      entries,
      leaderCommit: this.commitIndex,
    };

    let response: AppendEntriesResponse;
    try {
      response = await this.transport.appendEntries(peer, request);
      this.metrics.appendEntries.inc({ node: this.nodeId, peer, result: 'ok' });
      if (entries.length > 0) this.metrics.entriesReplicated.inc({ node: this.nodeId, peer }, entries.length);
    } catch (err) {
      this.metrics.appendEntries.inc({ node: this.nodeId, peer, result: 'error' });
      this.logger.debug('append entries failed', { peer, err: (err as Error).message });
      return false;
    }

    if (this.role !== 'leader' || this.currentTerm !== term) return false;

    if (response.term > this.currentTerm) {
      this.becomeFollower(response.term, null, 'higher term in AppendEntries response');
      await this.persistMeta();
      return false;
    }

    this.lastContactAt.set(peer, this.now());

    if (response.success) {
      const replicatedTo = prevLogIndex + entries.length;
      const previousMatch = this.matchIndex.get(peer) ?? 0;
      if (replicatedTo > previousMatch) {
        this.matchIndex.set(peer, replicatedTo);
        this.nextIndex.set(peer, replicatedTo + 1);
        this.advanceCommitIndex();
      }
      return this.log.lastIndex > (this.matchIndex.get(peer) ?? 0);
    }

    // Fast back-off using the follower's conflict hint (§5.3 optimisation).
    // The hint is clamped so a malformed or unhelpful response still makes
    // progress by decrementing nextIndex, which is the paper's fallback.
    const previousNext = this.nextIndex.get(peer) ?? next;
    const hint = Math.max(1, Math.min(response.conflictIndex ?? response.lastLogIndex + 1, response.lastLogIndex + 1));
    const newNext = hint < previousNext ? hint : Math.max(1, previousNext - 1);
    this.nextIndex.set(peer, newNext);
    this.logger.debug('append entries rejected, backing off', {
      peer,
      from: previousNext,
      to: newNext,
      conflict_term: response.conflictTerm,
    });
    return newNext < previousNext;
  }

  private async sendSnapshot(peer: NodeId): Promise<boolean> {
    const term = this.currentTerm;
    const snapshot = this.stateMachine.snapshot();
    const lastIncludedIndex = this.log.snapshotIndex > 0 ? this.log.snapshotIndex : this.stateMachine.lastApplied;
    const lastIncludedTerm = this.log.termAt(lastIncludedIndex) ?? this.log.snapshotTerm;

    this.logger.info('sending snapshot to peer', { peer, last_included_index: lastIncludedIndex });
    try {
      const response = await this.transport.installSnapshot(peer, {
        term,
        leaderId: this.nodeId,
        lastIncludedIndex,
        lastIncludedTerm,
        data: snapshot,
      });
      if (response.term > this.currentTerm) {
        this.becomeFollower(response.term, null, 'higher term in InstallSnapshot response');
        await this.persistMeta();
        return false;
      }
      if (response.success) {
        this.matchIndex.set(peer, lastIncludedIndex);
        this.nextIndex.set(peer, lastIncludedIndex + 1);
        this.lastContactAt.set(peer, this.now());
        this.advanceCommitIndex();
        return this.log.lastIndex > lastIncludedIndex;
      }
      return false;
    } catch (err) {
      this.logger.warn('install snapshot failed', { peer, err: (err as Error).message });
      return false;
    }
  }

  /**
   * Advances commitIndex to the highest index replicated on a quorum (§5.3),
   * but only for entries from the current term (§5.4.2). Earlier entries commit
   * indirectly once the current-term no-op commits.
   */
  private advanceCommitIndex(): void {
    if (this.role !== 'leader') return;
    // Self counts at persistedIndex, never at log.lastIndex: an entry that is
    // only in memory here must not be counted towards its own commit quorum.
    this.matchIndex.set(this.nodeId, this.persistedIndex);
    const sorted = this.members
      .map((id) => this.matchIndex.get(id) ?? 0)
      .sort((a, b) => b - a);
    const candidate = sorted[this.quorumSize - 1] ?? 0;
    if (candidate > this.commitIndex && this.log.termAt(candidate) === this.currentTerm) {
      this.setCommitIndex(candidate);
    }
  }

  private setCommitIndex(index: number): void {
    this.commitIndex = index;
    this.metrics.commitIndex.set(index, { node: this.nodeId });
    this.applyCommitted();
  }

  /** Applies every newly committed entry to the state machine, in index order. */
  private applyCommitted(): void {
    while (this.stateMachine.lastApplied < this.commitIndex) {
      const nextIndex = this.stateMachine.lastApplied + 1;
      const entry = this.log.entryAt(nextIndex);
      if (!entry) break;
      const result = this.stateMachine.apply(entry);
      this.metrics.entriesApplied.inc({ node: this.nodeId });
      this.resolvePending(entry, result);
    }
    this.metrics.lastApplied.set(this.stateMachine.lastApplied, { node: this.nodeId });
    this.metrics.keys.set(this.stateMachine.size(), { node: this.nodeId });
    void this.maybeSnapshot();
  }

  private resolvePending(entry: LogEntry, result: ApplyResult): void {
    const waiter = this.pending.get(entry.index);
    if (!waiter) return;
    this.pending.delete(entry.index);
    if (waiter.term === entry.term) waiter.resolve(result);
    else waiter.reject(new LeadershipLostError(`index ${entry.index} was overwritten by term ${entry.term}`));
  }

  /**
   * Triggers compaction when the log has grown past the threshold.
   *
   * Guarded: this runs on every apply, and a snapshot takes several disk
   * operations. Without the guard, every apply between crossing the threshold
   * and the compaction landing would start another full snapshot, and the
   * pile-up shows up directly as a write-latency tail.
   */
  private async maybeSnapshot(): Promise<void> {
    if (this.snapshotInProgress) return;
    const applied = this.stateMachine.lastApplied;
    if (applied - this.log.snapshotIndex < this.timing.snapshotThresholdEntries) return;
    if (applied > this.commitIndex) return;
    try {
      await this.takeSnapshot();
    } catch (err) {
      this.logger.error('snapshot failed', { err });
    }
  }

  /** Compacts the log into a snapshot at the last applied index. */
  async takeSnapshot(): Promise<SnapshotRecord> {
    if (this.snapshotInProgress) throw new Error('a snapshot is already in progress');
    this.snapshotInProgress = true;
    try {
      return await this.writeSnapshot();
    } finally {
      this.snapshotInProgress = false;
    }
  }

  private async writeSnapshot(): Promise<SnapshotRecord> {
    const index = this.stateMachine.lastApplied;
    const term = this.log.termAt(index) ?? this.log.snapshotTerm;
    const record: SnapshotRecord = {
      lastIncludedIndex: index,
      lastIncludedTerm: term,
      state: this.stateMachine.snapshot(),
      createdAt: this.now(),
    };
    // Snapshot first, then compact: the log must not be truncated until the
    // snapshot that supersedes it is durable.
    await this.storage.saveSnapshot(record);
    if (index > this.log.snapshotIndex) {
      this.log.compactTo(index, term);
      await this.storage.rewriteLog(() => this.log.all());
    }
    this.metrics.snapshotsTotal.inc({ node: this.nodeId });
    this.metrics.snapshotIndex.set(index, { node: this.nodeId });
    this.refreshLogMetrics();
    this.logger.info('snapshot taken', { last_included_index: index, keys: this.stateMachine.size() });
    return record;
  }

  async restoreSnapshot(record: SnapshotRecord): Promise<void> {
    if (this.role === 'leader') throw new Error('restore must be performed while not leading');
    this.stateMachine.restore(record.state as KvSnapshot);
    this.log.resetToSnapshot(record.lastIncludedIndex, record.lastIncludedTerm);
    this.commitIndex = record.lastIncludedIndex;
    this.persistedIndex = record.lastIncludedIndex;
    await this.storage.saveSnapshot(record);
    await this.storage.rewriteLog([]);
    this.refreshLogMetrics();
    this.logger.warn('state restored from snapshot', { last_included_index: record.lastIncludedIndex });
  }

  // =========================================================================
  // Failure detection
  // =========================================================================

  /**
   * CheckQuorum (§6.2). A leader that has not heard from a quorum within
   * checkQuorumTimeoutMs steps down. Without this, a leader isolated in a
   * minority partition keeps believing it leads and would answer reads from
   * state that the majority has already moved past.
   */
  private checkQuorum(): void {
    if (this.role !== 'leader') return;
    const now = this.now();
    let reachable = 1; // self
    for (const peer of this.peers) {
      const last = this.lastContactAt.get(peer);
      if (last !== undefined && now - last <= this.timing.checkQuorumTimeoutMs) reachable++;
    }
    if (reachable < this.quorumSize) {
      this.logger.error('lost contact with quorum, stepping down', {
        reachable,
        quorum: this.quorumSize,
        term: this.currentTerm,
      });
      this.becomeFollower(this.currentTerm, null, 'check quorum failed');
    }
  }

  private peerReachable(peer: NodeId): boolean {
    const last = this.lastContactAt.get(peer);
    if (last === undefined) return false;
    return this.now() - last <= this.timing.failureDetectorTimeoutMs;
  }

  private refreshPeerMetrics(): void {
    const now = this.now();
    let healthy = 1;
    for (const peer of this.peers) {
      const match = this.matchIndex.get(peer) ?? 0;
      const last = this.lastContactAt.get(peer);
      const up = this.peerReachable(peer);
      if (up) healthy++;
      this.metrics.replicationLagEntries.set(Math.max(0, this.log.lastIndex - match), { node: this.nodeId, peer });
      this.metrics.replicationLagSeconds.set(last === undefined ? 0 : (now - last) / 1000, { node: this.nodeId, peer });
      this.metrics.peerUp.set(up ? 1 : 0, { node: this.nodeId, peer });
    }
    this.metrics.healthyMembers.set(healthy, { node: this.nodeId });
    this.metrics.quorumAvailable.set(healthy >= this.quorumSize ? 1 : 0, { node: this.nodeId });
  }

  private refreshLogMetrics(): void {
    this.metrics.logLastIndex.set(this.log.lastIndex, { node: this.nodeId });
    this.metrics.logSizeBytes.set(this.storage.logSizeBytes(), { node: this.nodeId });
  }

  /**
   * Recomputes pull-style gauges. Registered as a Prometheus collect hook so a
   * follower's exposition is fresh too, not just the leader's heartbeat tick.
   */
  refreshMetrics(): void {
    this.refreshLogMetrics();
    this.refreshPeerMetrics();
    this.setRoleMetrics();
    this.metrics.currentTerm.set(this.currentTerm, { node: this.nodeId });
    this.metrics.commitIndex.set(this.commitIndex, { node: this.nodeId });
    this.metrics.lastApplied.set(this.stateMachine.lastApplied, { node: this.nodeId });
    this.metrics.keys.set(this.stateMachine.size(), { node: this.nodeId });
  }

  // =========================================================================
  // Client-facing operations
  // =========================================================================

  isLeader(): boolean {
    return this.role === 'leader' && !this.transferring;
  }

  currentLeader(): NodeId | null {
    return this.leaderId;
  }

  /**
   * Appends an entry to the in-memory log, starts its durable write, and
   * registers a waiter for its commit.
   *
   * Returns synchronously so the caller can begin replication immediately: the
   * fsync and the AppendEntries round trip then overlap, and `persistedIndex`
   * (not `log.lastIndex`) is what counts this node towards the commit quorum,
   * so durability is never traded away for the latency win.
   */
  private appendLocal(command: Command, requestId?: string): { index: number; term: number; promise: Promise<ApplyResult> } {
    const entry: LogEntry = {
      index: this.log.lastIndex + 1,
      term: this.currentTerm,
      command,
      proposedAt: this.now(),
      ...(requestId ? { requestId } : {}),
    };
    this.log.append([entry]);

    const promise = new Promise<ApplyResult>((resolve, reject) => {
      this.pending.set(entry.index, { term: entry.term, resolve, reject });
    });

    void this.storage.appendEntries([entry]).then(
      () => {
        if (entry.index > this.persistedIndex) this.persistedIndex = entry.index;
        this.advanceCommitIndex();
      },
      (err: unknown) => {
        // A leader that cannot write its own log must not keep leading. The
        // entry is deliberately NOT truncated: it may already be replicated,
        // and a future leader is entitled to commit it.
        this.logger.error('failed to persist log entry, stepping down', { index: entry.index, err });
        const waiter = this.pending.get(entry.index);
        this.pending.delete(entry.index);
        waiter?.reject(err);
        this.becomeFollower(this.currentTerm, null, 'local log persistence failed');
      },
    );

    this.refreshLogMetrics();
    return { index: entry.index, term: entry.term, promise };
  }

  /**
   * Proposes a state-machine command. Resolves once the entry is committed by a
   * quorum and applied locally, which is the point at which the write is
   * linearizable and durable.
   */
  async propose(command: Command, options: { requestId?: string; timeoutMs: number }): Promise<ProposalResult> {
    if (!this.isLeader()) throw new NotLeaderError(this.leaderId);

    const started = process.hrtime.bigint();
    const { index, term, promise } = this.appendLocal(command, options.requestId);
    // Ship it before our own fsync completes; both are required for commit, but
    // they do not need to be sequential.
    for (const peer of this.peers) this.replicatePeer(peer);
    this.advanceCommitIndex();

    try {
      const result = await this.withTimeout(promise, options.timeoutMs, index);
      this.metrics.proposalDuration.observe(Number(process.hrtime.bigint() - started) / 1e9, { node: this.nodeId });
      this.metrics.proposals.inc({ node: this.nodeId, result: 'committed' });
      return { index, term, result };
    } catch (err) {
      this.metrics.proposals.inc({
        node: this.nodeId,
        result: err instanceof TimeoutError ? 'timeout' : err instanceof LeadershipLostError ? 'leadership_lost' : 'error',
      });
      throw err;
    }
  }

  private withTimeout<T>(promise: Promise<T>, timeoutMs: number, index: number): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(index);
        reject(new TimeoutError(`entry ${index} did not commit within ${timeoutMs}ms`));
      }, timeoutMs);
      promise.then(
        (value) => {
          clearTimeout(timer);
          resolve(value);
        },
        (err) => {
          clearTimeout(timer);
          reject(err);
        },
      );
    });
  }

  /**
   * ReadIndex (§6.4). Establishes a read point that is guaranteed to reflect
   * every write committed before the read started, without appending to the log:
   *
   *   1. only the leader may serve it, and only after its term's no-op committed
   *   2. record readIndex = commitIndex
   *   3. confirm with a quorum of heartbeats that we are still the leader
   *   4. wait until the state machine has applied readIndex
   *
   * Step 3 is what makes a stale leader fail instead of returning stale data.
   */
  async readIndex(options: { timeoutMs: number }): Promise<number> {
    if (!this.isLeader()) throw new NotLeaderError(this.leaderId);
    const started = process.hrtime.bigint();

    if (this.commitIndex < this.noopIndex) {
      await this.waitForApplied(this.noopIndex, options.timeoutMs);
    }

    const readIndex = this.commitIndex;
    const term = this.currentTerm;

    const confirmed = await this.confirmLeadership(options.timeoutMs);
    if (!confirmed) throw new NoQuorumError('could not confirm leadership with a quorum');
    if (this.role !== 'leader' || this.currentTerm !== term) throw new NotLeaderError(this.leaderId);

    await this.waitForApplied(readIndex, options.timeoutMs);
    this.metrics.readIndexDuration.observe(Number(process.hrtime.bigint() - started) / 1e9, { node: this.nodeId });
    return readIndex;
  }

  /**
   * Sends a no-entry AppendEntries probe to every peer and waits for a quorum of
   * same-term successes. Anchoring the probe at matchIndex means it can never
   * fail the consistency check, so a failure genuinely means "unreachable".
   */
  private confirmLeadership(timeoutMs: number): Promise<boolean> {
    const term = this.currentTerm;
    return new Promise<boolean>((resolve) => {
      let acks = 1; // self
      let settled = false;
      let outstanding = this.peers.length;
      const finish = (ok: boolean): void => {
        if (settled) return;
        settled = true;
        resolve(ok);
      };
      if (acks >= this.quorumSize) {
        finish(true);
        return;
      }
      const timer = setTimeout(() => finish(false), Math.min(timeoutMs, this.timing.rpcTimeoutMs * 2));

      for (const peer of this.peers) {
        const anchor = this.probeAnchor(peer);
        this.transport
          .appendEntries(peer, {
            term,
            leaderId: this.nodeId,
            prevLogIndex: anchor.index,
            prevLogTerm: anchor.term,
            entries: [],
            leaderCommit: this.commitIndex,
          })
          .then((response) => {
            if (response.term > this.currentTerm) {
              this.becomeFollower(response.term, null, 'higher term during read-index confirmation');
              clearTimeout(timer);
              finish(false);
              return;
            }
            if (response.success && response.term === term) {
              this.lastContactAt.set(peer, this.now());
              acks++;
              if (acks >= this.quorumSize) {
                clearTimeout(timer);
                finish(true);
              }
            }
          })
          .catch(() => {})
          .finally(() => {
            outstanding--;
            if (outstanding === 0 && acks < this.quorumSize) {
              clearTimeout(timer);
              finish(false);
            }
          });
      }
    });
  }

  private probeAnchor(peer: NodeId): { index: number; term: number } {
    const match = this.matchIndex.get(peer) ?? 0;
    const term = this.log.termAt(match);
    if (term !== null) return { index: match, term };
    return { index: this.log.snapshotIndex, term: this.log.snapshotTerm };
  }

  private async waitForApplied(index: number, timeoutMs: number): Promise<void> {
    const deadline = this.now() + timeoutMs;
    while (this.stateMachine.lastApplied < index) {
      if (this.now() > deadline) throw new TimeoutError(`state machine did not reach index ${index} within ${timeoutMs}ms`);
      if (this.stopped) throw new LeadershipLostError('node is shutting down');
      await sleep(2);
    }
  }

  /**
   * Graceful leadership transfer (§3.10). The leader stops accepting writes,
   * brings the target fully up to date, then tells it to campaign immediately.
   * Client impact is one RTT rather than a full election timeout.
   */
  async transferLeadership(options: { target?: NodeId; timeoutMs: number }): Promise<NodeId> {
    if (this.role !== 'leader') throw new NotLeaderError(this.leaderId);
    if (this.transferring) throw new Error('a leadership transfer is already in progress');

    const target = options.target ?? this.mostCaughtUpPeer();
    if (!target) throw new NoQuorumError('no eligible transfer target');
    if (!this.peers.includes(target)) throw new Error(`unknown transfer target: ${target}`);

    this.transferring = true;
    this.logger.warn('starting leadership transfer', { target });
    try {
      const deadline = this.now() + options.timeoutMs;
      // Bring the target fully up to date before handing over, otherwise it
      // cannot win the election it is about to start.
      while ((this.matchIndex.get(target) ?? 0) < this.log.lastIndex) {
        if (this.now() > deadline) throw new TimeoutError(`target ${target} did not catch up in time`);
        this.replicatePeer(target);
        await sleep(5);
      }
      await this.transport.timeoutNow(target, { term: this.currentTerm, leaderId: this.nodeId });
      this.becomeFollower(this.currentTerm, null, 'leadership transferred away');
      return target;
    } catch (err) {
      this.transferring = false;
      this.logger.error('leadership transfer failed', { target, err });
      throw err;
    }
  }

  private mostCaughtUpPeer(): NodeId | null {
    let best: NodeId | null = null;
    let bestMatch = -1;
    for (const peer of this.peers) {
      if (!this.peerReachable(peer)) continue;
      const match = this.matchIndex.get(peer) ?? 0;
      if (match > bestMatch) {
        bestMatch = match;
        best = peer;
      }
    }
    return best;
  }

  /** Test/ops hook: campaign immediately, bypassing PreVote and the timer. */
  async forceElection(): Promise<void> {
    if (this.role === 'leader') {
      await this.transferLeadership({ timeoutMs: this.timing.electionTimeoutMaxMs });
      return;
    }
    await this.campaign({ skipPreVote: true });
  }

  /** Ops hook: relinquish leadership without choosing a successor. */
  becomeFollowerForOps(reason: string): void {
    this.becomeFollower(this.currentTerm, null, reason);
  }

  /** Drops local log/state so the node re-syncs from the leader's snapshot. */
  async resync(): Promise<void> {
    if (this.role === 'leader') throw new Error('cannot resync while leading');
    this.stateMachine.restore({ records: [], lastApplied: 0, tombstones: [] });
    this.log.resetToSnapshot(0, 0);
    this.commitIndex = 0;
    this.persistedIndex = 0;
    await this.storage.rewriteLog([]);
    await this.storage.saveSnapshot({ lastIncludedIndex: 0, lastIncludedTerm: 0, state: { records: [], lastApplied: 0, tombstones: [] }, createdAt: this.now() });
    this.refreshLogMetrics();
    this.logger.warn('local state cleared, awaiting resync from leader');
  }

  // =========================================================================
  // Introspection
  // =========================================================================

  status(): RaftStatus {
    const now = this.now();
    const peers: PeerStatus[] = this.peers.map((id) => {
      const last = this.lastContactAt.get(id);
      const match = this.matchIndex.get(id) ?? 0;
      return {
        id,
        nextIndex: this.nextIndex.get(id) ?? 0,
        matchIndex: match,
        lagEntries: this.role === 'leader' ? Math.max(0, this.log.lastIndex - match) : 0,
        lastContactMsAgo: last === undefined ? null : now - last,
        reachable: this.role === 'leader' ? this.peerReachable(id) : this.leaderId === id,
      };
    });
    const healthyMembers = 1 + peers.filter((p) => p.reachable).length;
    return {
      nodeId: this.nodeId,
      role: this.role,
      term: this.currentTerm,
      leaderId: this.leaderId,
      votedFor: this.votedFor,
      commitIndex: this.commitIndex,
      lastApplied: this.stateMachine.lastApplied,
      lastLogIndex: this.log.lastIndex,
      lastLogTerm: this.log.lastTerm,
      persistedIndex: this.persistedIndex,
      snapshotIndex: this.log.snapshotIndex,
      members: this.members,
      quorumSize: this.quorumSize,
      peers,
      healthyMembers,
      quorumAvailable: this.role === 'leader' ? healthyMembers >= this.quorumSize : this.leaderId !== null,
      leaderSince: this.leaderSince,
      lastLeaderContactMsAgo: this.lastLeaderContactAt === null ? null : now - this.lastLeaderContactAt,
      leaderChanges: this.leaderChanges,
      electionsStarted: this.electionsStarted,
      transferring: this.transferring,
    };
  }

  /** Full log dump, used by the consistency verifier in the chaos harness. */
  logDump(limit = 100): { snapshotIndex: number; entries: LogEntry[] } {
    const entries = this.log.all();
    return { snapshotIndex: this.log.snapshotIndex, entries: entries.slice(Math.max(0, entries.length - limit)) };
  }
}
