package com.proj.raftcli.raft.node;

import java.util.Map;

public record NodeStatus(
        int id,
        boolean running,
        NodeRole role,
        int term,
        Integer leaderId,
        int lastLogIndex,
        int commitIndex,
        int lastApplied,
        Map<String, String> appliedValues
) {
    public NodeStatus {
        appliedValues = Map.copyOf(appliedValues);
    }
}
