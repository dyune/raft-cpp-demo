package com.proj.raftcli.raft.sim;

import com.proj.raftcli.raft.entities.config.RunConfig;
import com.proj.raftcli.raft.log.Mutation;
import com.proj.raftcli.raft.node.ClientResult;
import com.proj.raftcli.raft.node.Node;
import com.proj.raftcli.raft.node.NodeRole;
import com.proj.raftcli.raft.node.NodeStatus;

import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;

public final class RaftCluster implements AutoCloseable {
    private final Map<Integer, Node> nodes = new LinkedHashMap<>();
    private final SimulatedNetwork network;

    public RaftCluster(int size, RunConfig config, SimulatedNetwork.Conditions conditions, long seed) {
        if (size < 1) {
            throw new IllegalArgumentException("Cluster must have at least one node");
        }
        var random = new SplittableRandom(seed);
        Set<Integer> members = Set.copyOf(IntStream.rangeClosed(1, size).boxed().toList());
        network = new SimulatedNetwork(members, conditions, random.nextLong());
        for (int id = 1; id <= size; id++) {
            nodes.put(id, new Node(id, config, network, members, random.split()));
        }
        nodes.values().forEach(Node::start);
    }

    public List<NodeStatus> statuses() {
        return nodes.values().stream().map(Node::status).toList();
    }

    public NodeStatus status(int id) {
        return node(id).status();
    }

    public OptionalInt leader() {
        return statuses().stream()
                .filter(node -> node.running() && node.role() == NodeRole.LEADER)
                .max(Comparator.comparingInt(NodeStatus::term))
                .map(node -> OptionalInt.of(node.id()))
                .orElseGet(OptionalInt::empty);
    }

    public CompletableFuture<ClientResult> put(int id, String key, String value) {
        return node(id).write(new Mutation.Set(key, value));
    }

    public CompletableFuture<ClientResult> delete(int id, String key) {
        return node(id).write(new Mutation.Delete(key));
    }

    public CompletableFuture<ClientResult> get(int id, String key) {
        return node(id).read(key);
    }

    public void crash(int id) {
        node(id).crash();
    }

    public void restart(int id) {
        node(id).start();
    }

    public SimulatedNetwork network() {
        return network;
    }

    private Node node(int id) {
        Node node = nodes.get(id);
        if (node == null) {
            throw new IllegalArgumentException("Unknown node " + id);
        }
        return node;
    }

    @Override
    public void close() {
        nodes.values().forEach(Node::close);
        network.close();
    }
}
