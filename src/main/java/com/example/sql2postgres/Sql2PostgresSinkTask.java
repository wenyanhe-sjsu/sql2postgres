package com.example.sql2postgres;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Collection;
import java.util.List;
import java.util.Map;

public class Sql2PostgresSinkTask extends SinkTask {
    private static final Logger log = LoggerFactory.getLogger(Sql2PostgresSinkTask.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    private HikariDataSource dataSource;
    private List<String> jdbcUrls;
    private String username;
    private String password;
    private int maxRetries;
    private long backoffMs;
    private int currentUrlIndex = 0;

    @Override
    public String version() {
        return "1.0.0";
    }

    @Override
    public void start(Map<String, String> props) {
        jdbcUrls = (List<String>) props.get("postgres.jdbc.urls");
        username = props.get("postgres.username");
        password = props.get("postgres.password");
        maxRetries = Integer.parseInt(props.getOrDefault("retry.max.attempts", "5"));
        backoffMs = Long.parseLong(props.getOrDefault("retry.backoff.ms", "1000"));

        if (jdbcUrls == null || jdbcUrls.isEmpty()) {
            throw new ConnectException("postgres.jdbc.urls must be provided");
        }

        setupDataSource();
    }

    private void setupDataSource() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrls.get(currentUrlIndex));
        config.setUsername(username);
        config.setPassword(password);
        config.setMaximumPoolSize(10);
        dataSource = new HikariDataSource(config);
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        for (SinkRecord record : records) {
            processRecord(record);
        }
    }

    private void processRecord(SinkRecord record) {
        try {
            JsonNode payload = objectMapper.readTree((String) record.value());
            String table = payload.get("table").asText();
            String op = payload.get("op").asText();
            JsonNode after = payload.get("after");
            JsonNode before = payload.get("before");
            JsonNode key = payload.get("key");

            String sql = generateSql(table, op, after, before, key);
            executeWithRetry(sql, after, before, key);
        } catch (Exception e) {
            log.error("Failed to process record: {}", record, e);
            throw new ConnectException("Record processing failed", e);
        }
    }

    private String generateSql(String table, String op, JsonNode after, JsonNode before, JsonNode key) {
        // Simple upsert for inserts/updates; delete for deletes
        if ("d".equals(op)) {
            return "DELETE FROM " + table + " WHERE " + buildWhereClause(key);
        } else {
            return "INSERT INTO " + table + " (" + buildColumns(after) + ") VALUES (" + buildPlaceholders(after) + ") ON CONFLICT (" + buildKeyColumns(key) + ") DO UPDATE SET " + buildUpdateClause(after);
        }
    }

    private String buildColumns(JsonNode node) {
        return String.join(", ", node.fieldNames());
    }

    private String buildPlaceholders(JsonNode node) {
        return String.join(", ", "?".repeat(node.size()).split(""));
    }

    private String buildWhereClause(JsonNode key) {
        StringBuilder sb = new StringBuilder();
        key.fields().forEachRemaining(entry -> sb.append(entry.getKey()).append(" = ? AND "));
        return sb.substring(0, sb.length() - 5); // Remove last " AND "
    }

    private String buildKeyColumns(JsonNode key) {
        return String.join(", ", key.fieldNames());
    }

    private String buildUpdateClause(JsonNode after) {
        StringBuilder sb = new StringBuilder();
        after.fields().forEachRemaining(entry -> sb.append(entry.getKey()).append(" = EXCLUDED.").append(entry.getKey()).append(", "));
        return sb.substring(0, sb.length() - 2); // Remove last ", "
    }

    private void executeWithRetry(String sql, JsonNode after, JsonNode before, JsonNode key) {
        int attempts = 0;
        long delay = backoffMs;
        while (attempts < maxRetries) {
            try (Connection conn = dataSource.getConnection();
                 PreparedStatement stmt = conn.prepareStatement(sql)) {
                bindParameters(stmt, after, before, key);
                stmt.executeUpdate();
                return;
            } catch (SQLException e) {
                log.warn("Attempt {} failed: {}", attempts + 1, e.getMessage());
                attempts++;
                if (attempts >= maxRetries) {
                    failover();
                    attempts = 0; // Reset for new host
                } else {
                    try {
                        Thread.sleep(delay);
                        delay *= 2; // Exponential backoff
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        }
        throw new ConnectException("All retries and failovers exhausted");
    }

    private void bindParameters(PreparedStatement stmt, JsonNode after, JsonNode before, JsonNode key) throws SQLException {
        int index = 1;
        JsonNode data = (after != null) ? after : before;
        for (String field : data.fieldNames()) {
            stmt.setObject(index++, data.get(field).asText()); // Simple string binding; adjust for types
        }
    }

    private void failover() {
        dataSource.close();
        currentUrlIndex = (currentUrlIndex + 1) % jdbcUrls.size();
        setupDataSource();
        log.info("Failed over to JDBC URL: {}", jdbcUrls.get(currentUrlIndex));
    }

    @Override
    public void flush(Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        // No-op for this prototype
    }

    @Override
    public void stop() {
        if (dataSource != null) {
            dataSource.close();
        }
    }
}