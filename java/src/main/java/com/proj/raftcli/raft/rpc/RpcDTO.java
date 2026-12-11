package com.proj.raftcli.raft.rpc;

import com.proj.raftcli.raft.log.LogEntry;

import java.util.List;

public sealed interface RpcDTO {
    int term();

    record AppendEntries(
            int term,
            int leaderId,
            int prevLogIdx,
            int prevLogTerm,
            int leaderCommitIdx,
            List<LogEntry> entries
    ) implements RpcDTO {
        public AppendEntries {
            entries = List.copyOf(entries);
        }
    }

    record AppendEntriesResult(
            int term,
            boolean success,
            int prevLogIdx,
            int matchIndex,
            int nextIndexHint
    ) implements RpcDTO {}

    record RequestVote(
            int term,
            int candidateId,
            int lastLogIndex,
            int lastLogTerm
    ) implements RpcDTO {}

    record VoteResult(
            int term,
            boolean voteGranted
    ) implements RpcDTO {}
}
