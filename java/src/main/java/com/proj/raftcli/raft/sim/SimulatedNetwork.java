package com.proj.raftcli.raft.sim;

import com.proj.raftcli.raft.rpc.Envelope;
import com.proj.raftcli.raft.rpc.RpcDTO;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** Both requests and responses pass through this asynchronous transport. */
public final class SimulatedNetwork implements AutoCloseable {
    public record Conditions(long latencyMs, long jitterMs, double lossPercent) {
        public Conditions {
            if (latencyMs < 0 || jitterMs < 0 || latencyMs > 60_000
                    || jitterMs > 60_000 - latencyMs) {
                throw new IllegalArgumentException("Latency plus jitter must be between 0 and 60000 ms");
            }
            if (!Double.isFinite(lossPercent) || lossPercent < 0 || lossPercent > 100) {
                throw new IllegalArgumentException("Packet loss must be between 0 and 100 percent");
            }
        }
    }

    public record Stats(long delivered, long lost, long blocked) {}

    private record Endpoint(Consumer<Envelope> receive) {}

    private record Link(int first, int second) {
        static Link between(int a, int b) {
            return new Link(Math.min(a, b), Math.max(a, b));
        }
    }

    private final Set<Integer> members;
    private final SplittableRandom random;
    private final ScheduledExecutorService scheduler;
    private final Map<Integer, Endpoint> endpoints = new HashMap<>();
    private final Map<Link, Long> lastCut = new HashMap<>();
    private Conditions conditions;
    private Set<Integer> partition = Set.of();
    private long partitionVersion;
    private long delivered;
    private long lost;
    private long blocked;

    SimulatedNetwork(Set<Integer> members, Conditions conditions, long seed) {
        this.members = Set.copyOf(members);
        this.conditions = conditions;
        random = new SplittableRandom(seed);
        scheduler = new ScheduledThreadPoolExecutor(2,
                Thread.ofPlatform().daemon().name("raft-network-", 1).factory());
    }

    public synchronized void connect(int id, Consumer<Envelope> receive) {
        checkMember(id);
        endpoints.put(id, new Endpoint(receive));
    }

    public synchronized void disconnect(int id) {
        endpoints.remove(id);
    }

    public synchronized void send(int from, int to, RpcDTO message) {
        Endpoint source = endpoints.get(from);
        Endpoint target = endpoints.get(to);
        if (source == null || target == null || isPartitioned(from, to) || scheduler.isShutdown()) {
            blocked++;
            return;
        }
        if (random.nextDouble(100) < conditions.lossPercent()) {
            lost++;
            return;
        }
        long delay = conditions.latencyMs() + random.nextLong(conditions.jitterMs() + 1);
        long sentVersion = partitionVersion;
        scheduler.schedule(() -> deliver(from, to, source, target, sentVersion, message),
                delay, TimeUnit.MILLISECONDS);
    }

    private synchronized void deliver(
            int from, int to, Endpoint source, Endpoint target, long sentVersion, RpcDTO message
    ) {
        if (endpoints.get(from) != source || endpoints.get(to) != target
                || lastCut.getOrDefault(Link.between(from, to), 0L) > sentVersion) {
            blocked++;
            return;
        }
        target.receive().accept(new Envelope(from, message));
        delivered++;
    }

    public synchronized void partition(Set<Integer> side) {
        Set<Integer> newPartition = Set.copyOf(side);
        newPartition.forEach(this::checkMember);
        if (newPartition.isEmpty() || newPartition.size() == members.size()) {
            throw new IllegalArgumentException("Partition must leave at least one node on each side");
        }
        partitionVersion++;
        for (int member : members) {
            if (!newPartition.contains(member)) {
                for (int other : newPartition) {
                    lastCut.put(Link.between(member, other), partitionVersion);
                }
            }
        }
        partition = newPartition;
    }

    public synchronized void heal() {
        partition = Set.of();
    }

    private boolean isPartitioned(int from, int to) {
        return partition.contains(from) != partition.contains(to);
    }

    public synchronized Set<Integer> partitionSide() {
        return partition;
    }

    public synchronized Conditions conditions() {
        return conditions;
    }

    public synchronized void configure(Conditions conditions) {
        this.conditions = conditions;
    }

    public synchronized Stats stats() {
        return new Stats(delivered, lost, blocked);
    }

    private void checkMember(int id) {
        if (!members.contains(id)) {
            throw new IllegalArgumentException("Unknown node " + id);
        }
    }

    @Override
    public synchronized void close() {
        endpoints.clear();
        scheduler.shutdownNow();
    }
}
