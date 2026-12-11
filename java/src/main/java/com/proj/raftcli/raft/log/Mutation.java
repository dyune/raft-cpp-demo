package com.proj.raftcli.raft.log;

import java.util.Objects;

public sealed interface Mutation {
    record Set(String key, String value) implements Mutation {
        public Set {
            validateKey(key);
            Objects.requireNonNull(value, "value");
        }
    }

    record Delete(String key) implements Mutation {
        public Delete {
            validateKey(key);
        }
    }

    record NoOp() implements Mutation {}

    static void validateKey(String key) {
        if (Objects.requireNonNull(key, "key").isBlank()) {
            throw new IllegalArgumentException("Key must contain a non-whitespace character");
        }
    }
}
