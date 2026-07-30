/** Wire and state types for the Raft implementation. */

export type NodeId = string;

export type RaftRole = 'follower' | 'candidate' | 'leader';

/** Commands are the state-machine alphabet replicated through the log. */
export type Command =
  /** Committed on every leader election so prior-term entries commit safely (§5.4.2). */
  | { op: 'noop' }
  | { op: 'set'; key: string; value: string }
  | { op: 'delete'; key: string };

export type LogEntry = {
  index: number;
  term: number;
  command: Command;
  /** Set by clients for at-most-once semantics across retries. */
  requestId?: string;
  /** Wall clock of the proposing leader; informational only, never used for ordering. */
  proposedAt?: number;
};

// --- RPC: RequestVote --------------------------------------------------------

export type RequestVoteRequest = {
  term: number;
  candidateId: NodeId;
  lastLogIndex: number;
  lastLogTerm: number;
  /**
   * PreVote round (Raft thesis §9.6). A pre-vote never mutates the voter's
   * persistent state, so a partitioned candidate cannot inflate cluster terms.
   */
  preVote: boolean;
  /** Set when the election was requested via leadership transfer (TimeoutNow). */
  leadershipTransfer?: boolean;
};

export type RequestVoteResponse = {
  term: number;
  voteGranted: boolean;
  voterId: NodeId;
  reason?: string;
};

// --- RPC: AppendEntries ------------------------------------------------------

export type AppendEntriesRequest = {
  term: number;
  leaderId: NodeId;
  prevLogIndex: number;
  prevLogTerm: number;
  entries: LogEntry[];
  leaderCommit: number;
};

export type AppendEntriesResponse = {
  term: number;
  success: boolean;
  followerId: NodeId;
  /** Last index the follower holds; lets the leader skip a linear back-off. */
  lastLogIndex: number;
  /** First index of the conflicting term, used for fast log back-tracking. */
  conflictIndex?: number;
  conflictTerm?: number;
  /** Follower has compacted past prevLogIndex and needs a snapshot. */
  needsSnapshot?: boolean;
};

// --- RPC: InstallSnapshot ----------------------------------------------------

export type InstallSnapshotRequest = {
  term: number;
  leaderId: NodeId;
  lastIncludedIndex: number;
  lastIncludedTerm: number;
  /** Whole-state snapshot; small enough for a config store to send in one shot. */
  data: unknown;
};

export type InstallSnapshotResponse = {
  term: number;
  success: boolean;
  followerId: NodeId;
};

// --- RPC: TimeoutNow (leadership transfer) -----------------------------------

export type TimeoutNowRequest = {
  term: number;
  leaderId: NodeId;
};

export type TimeoutNowResponse = {
  term: number;
  accepted: boolean;
  followerId: NodeId;
};

export type RpcName = 'requestVote' | 'appendEntries' | 'installSnapshot' | 'timeoutNow';

/** Transport contract; the HTTP transport and the in-memory test transport both implement it. */
export type RaftTransport = {
  requestVote(peer: NodeId, req: RequestVoteRequest): Promise<RequestVoteResponse>;
  appendEntries(peer: NodeId, req: AppendEntriesRequest): Promise<AppendEntriesResponse>;
  installSnapshot(peer: NodeId, req: InstallSnapshotRequest): Promise<InstallSnapshotResponse>;
  timeoutNow(peer: NodeId, req: TimeoutNowRequest): Promise<TimeoutNowResponse>;
};

/** Error surfaced to clients when a write reaches a node that is not the leader. */
export class NotLeaderError extends Error {
  readonly code = 'NOT_LEADER';
  readonly leaderId: NodeId | null;

  constructor(leaderId: NodeId | null) {
    super(leaderId ? `not leader, current leader is ${leaderId}` : 'not leader, no leader known');
    this.name = 'NotLeaderError';
    this.leaderId = leaderId;
  }
}

/** Raised when a proposal or read cannot reach a quorum. */
export class NoQuorumError extends Error {
  readonly code = 'NO_QUORUM';

  constructor(message = 'no quorum available') {
    super(message);
    this.name = 'NoQuorumError';
  }
}

/** Raised when leadership is lost before an accepted proposal commits. */
export class LeadershipLostError extends Error {
  readonly code = 'LEADERSHIP_LOST';

  constructor(message = 'leadership lost before the entry committed') {
    super(message);
    this.name = 'LeadershipLostError';
  }
}

export class TimeoutError extends Error {
  readonly code = 'TIMEOUT';

  constructor(message = 'operation timed out') {
    super(message);
    this.name = 'TimeoutError';
  }
}
