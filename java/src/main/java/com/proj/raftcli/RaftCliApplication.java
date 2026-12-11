package com.proj.raftcli;

import com.proj.raftcli.cli.RaftShell;
import com.proj.raftcli.raft.sim.RaftCluster;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

@SpringBootApplication
@EnableConfigurationProperties(RaftSettings.class)
public class RaftCliApplication {

    public static void main(String[] args) throws IOException, InterruptedException {
        try (var context = SpringApplication.run(RaftCliApplication.class, args)) {
            var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            context.getBean(RaftShell.class).run(input, System.out, System.console() != null);
        }
    }

    @Bean
    RaftCluster raftCluster(RaftSettings settings) {
        return new RaftCluster(settings.nodes(), settings.protocol(), settings.network(), settings.seed());
    }

    @Bean
    RaftShell raftShell(RaftCluster cluster, RaftSettings settings) {
        return new RaftShell(cluster, settings.clientTimeoutMs());
    }
}
