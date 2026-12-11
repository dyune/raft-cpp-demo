package com.proj.raftcli.cli;

import com.proj.raftcli.raft.node.ClientResult;
import com.proj.raftcli.raft.node.NodeStatus;
import com.proj.raftcli.raft.sim.RaftCluster;
import com.proj.raftcli.raft.sim.SimulatedNetwork.Conditions;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintStream;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Locale;
import java.util.OptionalInt;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.IntFunction;
import java.util.stream.Collectors;

public final class RaftShell {
    private static final String HELP = """
            put KEY [VALUE]         Store a value, including spaces or an empty value
            get KEY                 Read after quorum confirmation
            delete KEY              Delete a key
            status                  Show node and network status
            inspect NODE            Show a node's locally applied values
            crash NODE|leader       Crash a node
            restart NODE            Restart a node
            partition NODE[,NODE]   Separate the listed nodes from the rest
            heal                    Reconnect all links
            latency MS [JITTER_MS]  Set delay plus optional random extra delay
            loss PERCENT            Set packet loss from 0 to 100
            help                    Show commands
            quit                    Exit the simulator""";

    private final RaftCluster cluster;
    private final long timeoutMs;

    public RaftShell(RaftCluster cluster, long timeoutMs) {
        this.cluster = cluster;
        this.timeoutMs = timeoutMs;
    }

    public void run(BufferedReader input, PrintStream out, boolean interactive)
            throws IOException, InterruptedException {
        if (interactive) {
            out.println("Raft simulator. Type help for commands.");
        }
        while (true) {
            if (interactive) {
                out.print("raft> ");
                out.flush();
            }
            String line = input.readLine();
            if (line == null) {
                return;
            }
            if (line.isBlank()) {
                continue;
            }
            String[] words = line.strip().split("\\s+");
            try {
                if (!execute(line, words, out)) {
                    return;
                }
            } catch (IllegalArgumentException e) {
                out.println("ERROR " + e.getMessage());
            }
        }
    }

    private boolean execute(String line, String[] words, PrintStream out) throws InterruptedException {
        switch (words[0].toLowerCase(Locale.ROOT)) {
            case "put" -> {
                String[] put = line.stripLeading().split("\\s+", 3);
                if (words.length < 2) {
                    throw new IllegalArgumentException("Usage: put KEY [VALUE]");
                }
                String value = put.length == 3 ? put[2] : "";
                operate(id -> cluster.put(id, put[1], value), false, out);
            }
            case "get" -> {
                requireArgs(words, 2, "get KEY");
                operate(id -> cluster.get(id, words[1]), true, out);
            }
            case "delete" -> {
                requireArgs(words, 2, "delete KEY");
                operate(id -> cluster.delete(id, words[1]), false, out);
            }
            case "status" -> {
                requireArgs(words, 1, "status");
                printStatus(out);
            }
            case "inspect" -> {
                requireArgs(words, 2, "inspect NODE");
                NodeStatus node = cluster.status(Integer.parseInt(words[1]));
                out.println(node.running() ? new TreeMap<>(node.appliedValues()) : "DOWN");
            }
            case "crash" -> {
                requireArgs(words, 2, "crash NODE|leader");
                if (words[1].equalsIgnoreCase("leader")) {
                    OptionalInt leader = awaitLeader(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs));
                    if (leader.isEmpty()) {
                        out.println("NO LEADER");
                        break;
                    }
                    cluster.crash(leader.getAsInt());
                } else {
                    cluster.crash(Integer.parseInt(words[1]));
                }
                out.println("OK");
            }
            case "restart" -> {
                requireArgs(words, 2, "restart NODE");
                cluster.restart(Integer.parseInt(words[1]));
                out.println("OK");
            }
            case "partition" -> {
                requireArgs(words, 2, "partition NODE[,NODE]");
                cluster.network().partition(Arrays.stream(words[1].split(",", -1))
                        .map(Integer::parseInt).collect(Collectors.toSet()));
                out.println("OK");
            }
            case "heal" -> {
                requireArgs(words, 1, "heal");
                cluster.network().heal();
                out.println("OK");
            }
            case "latency" -> {
                if (words.length < 2 || words.length > 3) {
                    throw new IllegalArgumentException("Usage: latency MS [JITTER_MS]");
                }
                long delay = Long.parseLong(words[1]);
                long jitter = words.length == 3 ? Long.parseLong(words[2]) : 0;
                cluster.network().configure(new Conditions(delay, jitter, cluster.network().conditions().lossPercent()));
                out.println("OK");
            }
            case "loss" -> {
                requireArgs(words, 2, "loss PERCENT");
                Conditions network = cluster.network().conditions();
                cluster.network().configure(new Conditions(network.latencyMs(), network.jitterMs(),
                        Double.parseDouble(words[1])));
                out.println("OK");
            }
            case "help" -> {
                requireArgs(words, 1, "help");
                out.println(HELP);
            }
            case "quit", "exit" -> {
                requireArgs(words, 1, "quit");
                return false;
            }
            default -> out.println("ERROR Unknown command. Type help for commands.");
        }
        return true;
    }

    private void operate(IntFunction<CompletableFuture<ClientResult>> operation, boolean read, PrintStream out)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        do {
            OptionalInt leader = awaitLeader(deadline);
            if (leader.isEmpty()) {
                break;
            }
            try {
                ClientResult result = operation.apply(leader.getAsInt()).get(timeoutMs + 250, TimeUnit.MILLISECONDS);
                switch (result.status()) {
                    case COMMITTED -> out.println(read
                            ? result.value().map(value -> "VALUE " + value).orElse("MISSING")
                            : "COMMITTED");
                    case NOT_LEADER -> {
                        Thread.sleep(10);
                        continue;
                    }
                    case TIMED_OUT -> out.println("TIMED OUT (outcome unknown)");
                    case UNAVAILABLE -> out.println("UNAVAILABLE (outcome unknown)");
                }
            } catch (TimeoutException e) {
                out.println("TIMED OUT (outcome unknown)");
            } catch (ExecutionException e) {
                throw new IllegalStateException("Client request failed", e.getCause());
            }
            return;
        } while (System.nanoTime() < deadline);
        out.println("NO LEADER");
    }

    private OptionalInt awaitLeader(long deadline) throws InterruptedException {
        do {
            OptionalInt leader = cluster.leader();
            if (leader.isPresent()) {
                return leader;
            }
            Thread.sleep(10);
        } while (System.nanoTime() < deadline);
        return OptionalInt.empty();
    }

    private void printStatus(PrintStream out) {
        for (NodeStatus node : cluster.statuses()) {
            out.printf("node=%d role=%s term=%d leader=%s log=%d commit=%d applied=%d%n",
                    node.id(), node.running() ? node.role() : "DOWN", node.term(), node.leaderId(),
                    node.lastLogIndex(), node.commitIndex(), node.lastApplied());
        }
        var conditions = cluster.network().conditions();
        var stats = cluster.network().stats();
        var side = cluster.network().partitionSide().stream().sorted(Comparator.naturalOrder()).toList();
        out.printf(Locale.ROOT,
                "latency=%dms jitter=%dms loss=%s%% partition=%s delivered=%d lost=%d blocked=%d%n",
                conditions.latencyMs(), conditions.jitterMs(), conditions.lossPercent(), side,
                stats.delivered(), stats.lost(), stats.blocked());
    }

    private static void requireArgs(String[] words, int count, String usage) {
        if (words.length != count) {
            throw new IllegalArgumentException("Usage: " + usage);
        }
    }
}
