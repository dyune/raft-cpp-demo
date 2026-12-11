package com.proj.raftcli.raft.log;

import java.util.Objects;

public record LogEntry(
        int term,
        Mutation mutation
) {
    public LogEntry {
        if (term < 0) {
            throw new IllegalArgumentException("Log term cannot be negative");
        }
        Objects.requireNonNull(mutation, "mutation");
    }
}
