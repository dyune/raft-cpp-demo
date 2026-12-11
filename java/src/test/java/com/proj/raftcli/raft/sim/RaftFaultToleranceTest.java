package com.proj.raftcli.raft.sim;

import com.proj.raftcli.raft.entities.config.RunConfig;
import com.proj.raftcli.raft.node.ClientResult;
import com.proj.raftcli.raft.node.NodeRole;
import com.proj.raftcli.raft.node.NodeStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static com.proj.raftcli.raft.node.ClientResult.Status.COMMITTED;
import static com.proj.raftcli.raft.node.ClientResult.Status.NOT_LEADER;
import static com.proj.raftcli.raft.node.ClientResult.Status.TIMED_OUT;
import static com.proj.raftcli.raft.node.ClientResult.Status.UNAVAILABLE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

@Timeout(20)
class RaftFaultToleranceTest {
    private static final RunConfig TIMING = new RunConfig(25, 200, 400, 900);
    private static final SimulatedNetwork.Conditions RELIABLE = new SimulatedNetwork.Conditions(3, 2, 0);

    @Test
    void electsOneLeaderAndFollowersRejectClientWrites() throws Exception {
        try (var cluster = cluster(3)) {
            int leader = awaitLeader(cluster, 0);
            await(cluster, nodes -> nodes.stream().allMatch(node -> Integer.valueOf(leader).equals(node.leaderId())
                    && node.commitIndex() > 0));
            assertEquals(1, leaders(cluster.statuses()).size());

            int follower = otherNodes(cluster, leader).getFirst();
            assertEquals(NOT_LEADER, result(cluster.put(follower, "key", "rejected")).status());
            assertEquals(Optional.empty(), result(cluster.get(leader, "key")).value());
        }
    }

    @Test
    void replicatesOrderedPutsAndDeletesAndDistinguishesAnEmptyValue() throws Exception {
        try (var cluster = cluster(3)) {
            int leader = awaitLeader(cluster, 0);
            committed(cluster.put(leader, "stable", "one"));
            committed(cluster.put(leader, "stable", "two"));
            committed(cluster.put(leader, "empty", ""));
            committed(cluster.put(leader, "removed", "value"));
            committed(cluster.delete(leader, "removed"));

            assertEquals(Optional.of(""), committed(cluster.get(leader, "empty")).value());
            assertEquals(Optional.empty(), committed(cluster.get(leader, "removed")).value());
            awaitValues(cluster, Map.of("stable", "two", "empty", ""));
            List<NodeStatus> nodes = cluster.statuses();
            assertTrue(nodes.stream().allMatch(node -> node.lastApplied() == node.commitIndex()));
        }
    }

    @Test
    void restartedFollowerCatchesUpAcrossMultipleAppendBatches() throws Exception {
        try (var cluster = cluster(3)) {
            int leader = awaitLeader(cluster, 0);
            int follower = otherNodes(cluster, leader).getFirst();
            committed(cluster.put(leader, "counter", "initial"));
            awaitValues(cluster, Map.of("counter", "initial"));
            int lastIndex = cluster.status(follower).lastLogIndex();
            cluster.crash(follower);

            var writes = new ArrayList<CompletableFuture<ClientResult>>();
            for (int i = 0; i < 80; i++) {
                writes.add(cluster.put(leader, "counter", Integer.toString(i)));
            }
            for (var write : writes) {
                committed(write);
            }
            assertFalse(cluster.status(follower).running());
            assertEquals(lastIndex, cluster.status(follower).lastLogIndex());

            cluster.restart(follower);
            awaitValues(cluster, Map.of("counter", "79"));
            assertEquals(cluster.status(leader).commitIndex(), cluster.status(follower).lastApplied());
        }
    }

    @Test
    void leaderCrashTriggersFailoverWithoutLosingAcknowledgedWrites() throws Exception {
        try (var cluster = cluster(3)) {
            int oldLeader = awaitLeader(cluster, 0);
            committed(cluster.put(oldLeader, "before", "preserved"));
            int oldTerm = cluster.status(oldLeader).term();
            cluster.crash(oldLeader);

            int newLeader = awaitLeader(cluster, oldLeader);
            assertNotEquals(oldLeader, newLeader);
            assertTrue(cluster.status(newLeader).term() > oldTerm);
            assertEquals(Optional.of("preserved"), committed(cluster.get(newLeader, "before")).value());
            committed(cluster.put(newLeader, "after", "available"));

            cluster.restart(oldLeader);
            awaitValues(cluster, Map.of("before", "preserved", "after", "available"));
        }
    }

    @Test
    void restartReplaysCommittedStateWithoutApplyingAnUncommittedSuffix() throws Exception {
        try (var cluster = cluster(3)) {
            int leader = awaitLeader(cluster, 0);
            committed(cluster.put(leader, "committed", "yes"));
            awaitValues(cluster, Map.of("committed", "yes"));
            cluster.network().partition(Set.of(leader));
            var pending = cluster.put(leader, "pending", "no");
            await(cluster, nodes -> nodes.stream().anyMatch(node -> node.id() == leader
                    && node.lastLogIndex() > node.commitIndex()));
            int term = cluster.status(leader).term();

            cluster.crash(leader);
            for (int follower : otherNodes(cluster, leader)) {
                cluster.crash(follower);
            }
            assertEquals(UNAVAILABLE, result(pending).status());

            cluster.network().heal();
            cluster.restart(leader);
            NodeStatus recovered = cluster.status(leader);
            assertTrue(recovered.term() >= term);
            assertEquals(Map.of("committed", "yes"), recovered.appliedValues());
            assertTrue(recovered.lastLogIndex() > recovered.commitIndex());
            assertEquals(recovered.commitIndex(), recovered.lastApplied());

            for (int follower : otherNodes(cluster, leader)) {
                cluster.restart(follower);
            }
            int newLeader = awaitLeader(cluster, 0);
            assertEquals(Optional.of("yes"), committed(cluster.get(newLeader, "committed")).value());
        }
    }

    @Test
    void partitionHealingReplacesTheIsolatedLeadersDivergentSuffix() throws Exception {
        try (var cluster = cluster(3)) {
            int oldLeader = awaitLeader(cluster, 0);
            committed(cluster.put(oldLeader, "shared", "before"));
            awaitValues(cluster, Map.of("shared", "before"));

            cluster.network().partition(Set.of(oldLeader));
            var conflicting = cluster.put(oldLeader, "shared", "minority");
            var orphan = cluster.put(oldLeader, "orphan", "minority");
            int newLeader = awaitLeader(cluster, oldLeader);
            committed(cluster.put(newLeader, "shared", "majority"));
            assertEquals(TIMED_OUT, result(conflicting).status());
            assertEquals(TIMED_OUT, result(orphan).status());
            assertEquals(Map.of("shared", "before"), cluster.status(oldLeader).appliedValues());

            cluster.network().heal();
            awaitValues(cluster, Map.of("shared", "majority"));
            assertEquals(newLeader, cluster.status(oldLeader).leaderId());
            assertEquals(List.of(newLeader), leaders(cluster.statuses()));
        }
    }

    @Test
    void aLeaderWithoutQuorumCannotAcknowledgeWritesOrReads() throws Exception {
        try (var cluster = cluster(3)) {
            int leader = awaitLeader(cluster, 0);
            committed(cluster.put(leader, "key", "before"));
            for (int follower : otherNodes(cluster, leader)) {
                cluster.crash(follower);
            }
            NodeStatus isolated = cluster.status(leader);
            var write = cluster.put(leader, "key", "uncommitted");
            var read = cluster.get(leader, "key");

            assertEquals(TIMED_OUT, result(write).status());
            assertEquals(TIMED_OUT, result(read).status());
            NodeStatus after = cluster.status(leader);
            assertEquals(isolated.commitIndex(), after.commitIndex());
            assertEquals(Map.of("key", "before"), after.appliedValues());
            assertTrue(after.lastLogIndex() > after.commitIndex());
        }
    }

    @Test
    void twoOfFourNodesCannotElectALeaderOrCommitAWrite() throws Exception {
        try (var cluster = cluster(4)) {
            int leader = awaitLeader(cluster, 0);
            committed(cluster.put(leader, "key", "before"));
            int term = cluster.status(leader).term();
            Set<Integer> side = Set.of(leader, otherNodes(cluster, leader).getFirst());
            cluster.network().partition(side);

            var write = cluster.put(leader, "key", "half");
            await(cluster, nodes -> nodes.stream().anyMatch(node -> !side.contains(node.id()) && node.term() > term));
            assertEquals(TIMED_OUT, result(write).status());
            assertEquals(List.of(leader), leaders(cluster.statuses()));
            assertEquals(Map.of("key", "before"), cluster.status(leader).appliedValues());

            cluster.network().heal();
            // A timed-out write may commit after healing. A later write establishes the final value.
            await(cluster, nodes -> leaders(nodes).size() == 1
                    && nodes.stream().allMatch(node -> node.term() > term && node.leaderId() != null));
            int newLeader = awaitLeader(cluster, 0);
            committed(cluster.put(newLeader, "key", "healed"));
            awaitValues(cluster, Map.of("key", "healed"));
        }
    }

    @Test
    void electsAndReplicatesUnderTwentyFivePercentPacketLossAndLatency() throws Exception {
        var timing = new RunConfig(30, 380, 760, 2500);
        var impaired = new SimulatedNetwork.Conditions(10, 12, 25);
        try (var cluster = new RaftCluster(5, timing, impaired, 42)) {
            int leader = awaitLeader(cluster, 0);
            for (int i = 0; i < 12; i++) {
                committed(cluster.put(leader, "lossy", Integer.toString(i)));
            }
            assertEquals(Optional.of("11"), committed(cluster.get(leader, "lossy")).value());
            awaitValues(cluster, Map.of("lossy", "11"));
            assertEquals(25, cluster.network().conditions().lossPercent());
            assertTrue(cluster.network().stats().lost() > 0);
            assertTrue(cluster.network().stats().delivered() > 0);
        }
    }

    private static RaftCluster cluster(int size) {
        return new RaftCluster(size, TIMING, RELIABLE, 42);
    }

    private static ClientResult result(CompletableFuture<ClientResult> future) throws Exception {
        return future.get(5, TimeUnit.SECONDS);
    }

    private static ClientResult committed(CompletableFuture<ClientResult> future) throws Exception {
        ClientResult result = result(future);
        assertEquals(COMMITTED, result.status());
        return result;
    }

    private static List<Integer> leaders(List<NodeStatus> nodes) {
        return nodes.stream().filter(node -> node.running() && node.role() == NodeRole.LEADER)
                .map(NodeStatus::id).toList();
    }

    private static int awaitLeader(RaftCluster cluster, int excluded) throws InterruptedException {
        var nodes = await(cluster, statuses -> leaders(statuses).stream().anyMatch(id -> id != excluded));
        return leaders(nodes).stream().filter(id -> id != excluded).findFirst().orElseThrow();
    }

    private static List<Integer> otherNodes(RaftCluster cluster, int nodeId) {
        return cluster.statuses().stream().map(NodeStatus::id).filter(id -> id != nodeId).toList();
    }

    private static void awaitValues(RaftCluster cluster, Map<String, String> values) throws InterruptedException {
        await(cluster, nodes -> nodes.stream()
                .allMatch(node -> node.running() && node.appliedValues().equals(values)));
    }

    private static List<NodeStatus> await(RaftCluster cluster, Predicate<List<NodeStatus>> condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        List<NodeStatus> statuses;
        do {
            statuses = cluster.statuses();
            if (condition.test(statuses)) {
                return statuses;
            }
            Thread.sleep(10);
        } while (System.nanoTime() < deadline);
        return fail("Timed out waiting for cluster condition. Last state: " + statuses);
    }
}
