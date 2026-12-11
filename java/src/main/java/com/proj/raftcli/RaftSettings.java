package com.proj.raftcli;

import com.proj.raftcli.raft.entities.config.RunConfig;
import com.proj.raftcli.raft.sim.SimulatedNetwork;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("raft")
public record RaftSettings(
        int nodes,
        long seed,
        long heartbeatMs,
        long electionMinMs,
        long electionMaxMs,
        long clientTimeoutMs,
        long latencyMs,
        long jitterMs,
        double lossPercent
) {
    RunConfig protocol() {
        return new RunConfig(heartbeatMs, electionMinMs, electionMaxMs, clientTimeoutMs);
    }

    SimulatedNetwork.Conditions network() {
        return new SimulatedNetwork.Conditions(latencyMs, jitterMs, lossPercent);
    }
}
