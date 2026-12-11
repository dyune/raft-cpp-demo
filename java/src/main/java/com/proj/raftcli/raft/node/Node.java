package com.proj.raftcli.raft.node;

import com.proj.raftcli.raft.entities.config.RunConfig;
import com.proj.raftcli.raft.log.Mutation;
import com.proj.raftcli.raft.sim.SimulatedNetwork;

import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.random.RandomGenerator;

public final class Node implements AutoCloseable {
    private final int id;
    private final RunConfig config;
    private final SimulatedNetwork network;
    private final Set<Integer> peers;
    private final RandomGenerator random;
    private final ScheduledThreadPoolExecutor loop;
    private final ConsensusModule.StoredState stored = new ConsensusModule.StoredState();

    // Created anew at each restart so queued messages on old node are ignored.
    private ConsensusModule consensus;

    public Node(int id, RunConfig config, SimulatedNetwork network, Set<Integer> members, RandomGenerator random) {
        this.id = id;
        this.config = config;
        this.network = network;
        this.random = random;
        Set<Integer> otherMembers = new HashSet<>(members);
        otherMembers.remove(id);
        this.peers = Set.copyOf(otherMembers);
        loop = new ScheduledThreadPoolExecutor(1,
                Thread.ofPlatform().daemon().name("raft-node-" + id).factory());
        long tickMs = Math.min(10, config.heartbeatMs());
        loop.scheduleWithFixedDelay(this::tick, tickMs, tickMs, TimeUnit.MILLISECONDS);
    }

    public void start() {
        onLoop(() -> {
            if (consensus == null) {
                var instance = new ConsensusModule(id, peers, config,
                        (to, message) -> network.send(id, to, message), random, stored);
                consensus = instance;
                network.connect(id, envelope -> loop.execute(() -> {
                    if (consensus == instance) {
                        instance.receive(envelope);
                    }
                }));
            }
            return null;
        });
    }

    private void tick() {
        if (consensus != null) {
            consensus.tick();
        }
    }

    public void crash() {
        onLoop(() -> {
            if (consensus != null) {
                network.disconnect(id);
                consensus.stop();
                consensus = null;
            }
            return null;
        });
    }

    public NodeStatus status() {
        return onLoop(() -> {
            if (consensus != null) {
                return consensus.status();
            }
            return new NodeStatus(id, false, NodeRole.FOLLOWER, stored.term, null,
                    stored.log.lastIndex(), stored.commitIndex, 0, Map.of());
        });
    }

    public CompletableFuture<ClientResult> write(Mutation mutation) {
        return submit(Objects.requireNonNull(mutation, "mutation"), null);
    }

    public CompletableFuture<ClientResult> read(String key) {
        Mutation.validateKey(key);
        return submit(new Mutation.NoOp(), key);
    }

    private CompletableFuture<ClientResult> submit(Mutation mutation, String readKey) {
        var result = new CompletableFuture<ClientResult>();
        loop.execute(() -> {
            if (consensus == null) {
                result.complete(ClientResult.withStatus(ClientResult.Status.UNAVAILABLE));
            } else {
                consensus.submit(mutation, readKey, result);
            }
        });
        // Run caller continuations off the event loop so they can safely call back into the node.
        return result.thenApplyAsync(Function.identity());
    }

    private <T> T onLoop(Callable<T> action) {
        try {
            return loop.submit(action).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for node " + id, e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException failure) {
                throw failure;
            }
            throw new IllegalStateException("Node " + id + " failed", e.getCause());
        }
    }

    @Override
    public void close() {
        if (!loop.isShutdown()) {
            try {
                crash();
            } finally {
                loop.shutdown();
            }
        }
    }
}
