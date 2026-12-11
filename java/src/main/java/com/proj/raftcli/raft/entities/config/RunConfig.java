package com.proj.raftcli.raft.entities.config;

public record RunConfig(
        long heartbeatMs,
        long electionMinMs,
        long electionMaxMs,
        long clientTimeoutMs
) {
    public RunConfig {
        if (heartbeatMs < 1 || electionMinMs <= heartbeatMs
                || electionMaxMs <= electionMinMs || electionMaxMs > 600_000) {
            throw new IllegalArgumentException(
                    "Require 0 < heartbeat-ms < election-min-ms < election-max-ms <= 600000");
        }
        if (clientTimeoutMs < 1 || clientTimeoutMs > 600_000) {
            throw new IllegalArgumentException("client-timeout-ms must be between 1 and 600000");
        }
    }
}

