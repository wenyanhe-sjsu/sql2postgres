package com.example.sql2postgres;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class Sql2PostgresSinkConnector extends SinkConnector {
    private Map<String, String> configProps;

    @Override
    public String version() {
        return "1.0.0";
    }

    @Override
    public void start(Map<String, String> props) {
        this.configProps = props;
    }

    @Override
    public Class<? extends Task> taskClass() {
        return Sql2PostgresSinkTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        List<Map<String, String>> configs = new ArrayList<>();
        for (int i = 0; i < maxTasks; i++) {
            configs.add(new HashMap<>(configProps));
        }
        return configs;
    }

    @Override
    public void stop() {
        // Cleanup if needed
    }

    @Override
    public ConfigDef config() {
        return new ConfigDef()
            .define("postgres.jdbc.urls", ConfigDef.Type.LIST, ConfigDef.Importance.HIGH, "List of Postgres JDBC URLs (primary + fallbacks)")
            .define("postgres.username", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Postgres username")
            .define("postgres.password", ConfigDef.Type.PASSWORD, ConfigDef.Importance.HIGH, "Postgres password")
            .define("retry.max.attempts", ConfigDef.Type.INT, 5, ConfigDef.Importance.MEDIUM, "Max retry attempts before failover")
            .define("retry.backoff.ms", ConfigDef.Type.LONG, 1000L, ConfigDef.Importance.MEDIUM, "Initial backoff in ms");
    }
}