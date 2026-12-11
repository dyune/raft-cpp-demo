package com.proj.raftcli.raft.rpc;

@FunctionalInterface
public interface RPC {
    void send(int to, RpcDTO message);
}
