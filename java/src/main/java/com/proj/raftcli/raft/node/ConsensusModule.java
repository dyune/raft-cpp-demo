package com.proj.raftcli.raft.node;

import com.proj.raftcli.raft.entities.config.RunConfig;
import com.proj.raftcli.raft.log.LogEntry;
import com.proj.raftcli.raft.log.Mutation;
import com.proj.raftcli.raft.log.RaftLog;
import com.proj.raftcli.raft.rpc.Envelope;
import com.proj.raftcli.raft.rpc.RPC;
import com.proj.raftcli.raft.rpc.RpcDTO;
import com.proj.raftcli.raft.rpc.RpcDTO.AppendEntries;
import com.proj.raftcli.raft.rpc.RpcDTO.AppendEntriesResult;
import com.proj.raftcli.raft.rpc.RpcDTO.RequestVote;
import com.proj.raftcli.raft.rpc.RpcDTO.VoteResult;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.random.RandomGenerator;

import static com.proj.raftcli.raft.node.ClientResult.Status.COMMITTED;
import static com.proj.raftcli.raft.node.ClientResult.Status.NOT_LEADER;
import static com.proj.raftcli.raft.node.ClientResult.Status.TIMED_OUT;
import static com.proj.raftcli.raft.node.ClientResult.Status.UNAVAILABLE;

final class ConsensusModule {
    private static final int APPEND_BATCH_SIZE = 64;

    // Retained by the simulated node across crashes.
    static final class StoredState {
        final RaftLog log = new RaftLog();
        int term;
        Integer votedFor;
        int commitIndex;
    }

    private static final class Progress {
        int nextIndex;
        int matchIndex;

        Progress(int nextIndex) {
            this.nextIndex = nextIndex;
        }
    }

    private record PendingOperation(
            String readKey, long deadline, CompletableFuture<ClientResult> result
    ) {}

    private final int id;
    private final Set<Integer> peers;
    private final int majority;
    private final RunConfig config;
    private final RPC rpc;
    private final RandomGenerator random;
    private final StoredState state;
    private final Set<Integer> votes = new HashSet<>();
    private final Map<Integer, Progress> replication = new HashMap<>();
    private final Map<Integer, PendingOperation> pending = new HashMap<>();
    private final Map<String, String> values = new HashMap<>();

    private NodeRole role = NodeRole.FOLLOWER;
    private Integer leaderId;
    private int lastApplied;
    private long electionDeadline;
    private long heartbeatDeadline;

    ConsensusModule(
            int id, Set<Integer> peers, RunConfig config, RPC rpc,
            RandomGenerator random, StoredState state
    ) {
        this.id = id;
        this.peers = peers;
        this.majority = (peers.size() + 1) / 2 + 1;
        this.config = config;
        this.rpc = rpc;
        this.random = random;
        this.state = state;
        applyCommitted();
        resetElectionTimer();
    }

    void tick() {
        long now = nowMs();
        pending.values().removeIf(operation -> {
            if (now < operation.deadline()) {
                return false;
            }
            operation.result().complete(ClientResult.withStatus(TIMED_OUT));
            return true;
        });

        if (role == NodeRole.LEADER) {
            if (now >= heartbeatDeadline) {
                replicate();
            }
        } else if (now >= electionDeadline) {
            startElection();
        }
    }

    void receive(Envelope envelope) {
        int from = envelope.from();
        if (!peers.contains(from)) {
            return;
        }
        RpcDTO message = envelope.message();
        if (message.term() > state.term) {
            becomeFollower(message.term());
        }
        switch (message) {
            case RequestVote request -> rpc.send(from, vote(request));
            case VoteResult result -> recordVote(from, result);
            case AppendEntries request -> rpc.send(from, append(request));
            case AppendEntriesResult result -> recordAppend(from, result);
        }
    }

    void submit(Mutation mutation, String readKey, CompletableFuture<ClientResult> result) {
        if (role != NodeRole.LEADER) {
            result.complete(ClientResult.withStatus(NOT_LEADER));
            return;
        }
        state.log.append(new LogEntry(state.term, mutation));
        pending.put(state.log.lastIndex(), new PendingOperation(
                readKey, nowMs() + config.clientTimeoutMs(), result));
        advanceCommit();
    }

    NodeStatus status() {
        return new NodeStatus(id, true, role, state.term, leaderId,
                state.log.lastIndex(), state.commitIndex, lastApplied, values);
    }

    void stop() {
        failPending(UNAVAILABLE);
    }

    private void startElection() {
        role = NodeRole.CANDIDATE;
        leaderId = null;
        state.term++;
        state.votedFor = id;
        resetElectionTimer();
        votes.clear();
        votes.add(id);
        if (votes.size() >= majority) {
            becomeLeader();
            return;
        }
        var request = new RequestVote(state.term, id, state.log.lastIndex(), state.log.lastTerm());
        peers.forEach(peer -> rpc.send(peer, request));
    }

    private VoteResult vote(RequestVote request) {
        boolean canVote = state.votedFor == null || state.votedFor == request.candidateId();
        boolean upToDate = request.lastLogTerm() > state.log.lastTerm()
                || (request.lastLogTerm() == state.log.lastTerm()
                && request.lastLogIndex() >= state.log.lastIndex());
        boolean granted = request.term() == state.term && canVote && upToDate;
        if (granted) {
            state.votedFor = request.candidateId();
            resetElectionTimer();
        }
        return new VoteResult(state.term, granted);
    }

    private void recordVote(int from, VoteResult result) {
        if (role == NodeRole.CANDIDATE && result.term() == state.term && result.voteGranted()) {
            votes.add(from);
            if (votes.size() >= majority) {
                becomeLeader();
            }
        }
    }

    private void becomeFollower(int term) {
        if (term > state.term) {
            state.term = term;
            state.votedFor = null;
        }
        role = NodeRole.FOLLOWER;
        leaderId = null;
        votes.clear();
        replication.clear();
        failPending(UNAVAILABLE);
        resetElectionTimer();
    }

    private void becomeLeader() {
        role = NodeRole.LEADER;
        leaderId = id;
        int nextIndex = state.log.lastIndex() + 1;
        peers.forEach(peer -> replication.put(peer, new Progress(nextIndex)));
        state.log.append(new LogEntry(state.term, new Mutation.NoOp()));
        advanceCommit();
        replicate();
    }

    private void replicate() {
        heartbeatDeadline = nowMs() + config.heartbeatMs();
        replication.forEach((peer, progress) -> {
            int previousIndex = progress.nextIndex - 1;
            int end = Math.min(progress.nextIndex + APPEND_BATCH_SIZE, state.log.lastIndex() + 1);
            rpc.send(peer, new AppendEntries(state.term, id, previousIndex,
                    state.log.termAt(previousIndex), state.commitIndex,
                    state.log.spliceEntries(progress.nextIndex, end)));
        });
    }

    private AppendEntriesResult append(AppendEntries request) {
        int previousIndex = request.prevLogIdx();
        if (request.term() < state.term) {
            return rejectAppend(previousIndex, 0);
        }
        if (role != NodeRole.FOLLOWER) {
            becomeFollower(request.term());
        }
        leaderId = request.leaderId();
        resetElectionTimer();

        if (!state.log.hasMatchingPrevEntry(previousIndex, request.prevLogTerm())) {
            return rejectAppend(previousIndex, Math.min(previousIndex, state.log.lastIndex() + 1));
        }

        int conflict = state.log.firstConflictingOrEmptyEntry(request.entries(), previousIndex);
        if (conflict != -1) {
            if (conflict <= state.commitIndex) {
                return rejectAppend(previousIndex, 0);
            }
            state.log.truncateFrom(conflict);
            request.entries().subList(conflict - previousIndex - 1, request.entries().size())
                    .forEach(state.log::append);
        }

        int matchedIndex = previousIndex + request.entries().size();
        commitThrough(Math.min(request.leaderCommitIdx(), matchedIndex));
        return new AppendEntriesResult(state.term, true, previousIndex, matchedIndex, 0);
    }

    private AppendEntriesResult rejectAppend(int previousIndex, int nextIndexHint) {
        return new AppendEntriesResult(state.term, false, previousIndex, 0, nextIndexHint);
    }

    private void recordAppend(int from, AppendEntriesResult result) {
        if (role != NodeRole.LEADER || result.term() != state.term) {
            return;
        }

        Progress progress = replication.get(from);
        if (result.success()) {
            progress.matchIndex = Math.max(progress.matchIndex, result.matchIndex());
            progress.nextIndex = Math.max(progress.nextIndex, progress.matchIndex + 1);
            advanceCommit();
        } else if (result.prevLogIdx() == progress.nextIndex - 1
                && result.prevLogIdx() > progress.matchIndex) {
            // A delayed rejection cannot undo an acknowledged prefix.
            progress.nextIndex = Math.max(progress.matchIndex + 1, result.nextIndexHint());
        }
    }

    private void advanceCommit() {
        int index = state.log.lastIndex();
        if (majority > 1) {
            int[] matches = replication.values().stream()
                    .mapToInt(progress -> progress.matchIndex).sorted().toArray();
            // The leader counts as one copy. Pick the highest index held by enough followers.
            index = matches[matches.length - (majority - 1)];
        }
        if (index > state.commitIndex && state.log.termAt(index) == state.term) {
            commitThrough(index);
        }
    }

    private void commitThrough(int index) {
        if (index > state.commitIndex) {
            state.commitIndex = index;
            applyCommitted();
        }
    }

    private void applyCommitted() {
        while (lastApplied < state.commitIndex) {
            int index = lastApplied + 1;
            switch (state.log.entryAt(index).orElseThrow().mutation()) {
                case Mutation.Set set -> values.put(set.key(), set.value());
                case Mutation.Delete delete -> values.remove(delete.key());
                case Mutation.NoOp ignored -> { }
            }
            lastApplied = index;
            PendingOperation operation = pending.remove(index);
            if (operation != null) {
                completeApplied(operation);
            }
        }
    }

    private void completeApplied(PendingOperation operation) {
        if (nowMs() >= operation.deadline()) {
            operation.result().complete(ClientResult.withStatus(TIMED_OUT));
            return;
        }
        String value = operation.readKey() == null ? null : values.get(operation.readKey());
        operation.result().complete(new ClientResult(COMMITTED, Optional.ofNullable(value)));
    }

    private void failPending(ClientResult.Status status) {
        pending.values().forEach(operation ->
                operation.result().complete(ClientResult.withStatus(status)));
        pending.clear();
    }

    private void resetElectionTimer() {
        electionDeadline = nowMs() + random.nextLong(config.electionMinMs(), config.electionMaxMs());
    }

    private static long nowMs() {
        return System.nanoTime() / 1_000_000;
    }
}
