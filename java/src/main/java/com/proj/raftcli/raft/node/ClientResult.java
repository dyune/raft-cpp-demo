package com.proj.raftcli.raft.node;

import java.util.Optional;

public record ClientResult(Status status, Optional<String> value) {
    public enum Status {
        COMMITTED,
        NOT_LEADER,
        UNAVAILABLE,
        TIMED_OUT
    }

    static ClientResult withStatus(Status status) {
        return new ClientResult(status, Optional.empty());
    }
}
