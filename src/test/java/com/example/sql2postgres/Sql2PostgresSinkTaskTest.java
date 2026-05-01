package com.example.sql2postgres;

import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class Sql2PostgresSinkTaskTest {

    @Test
    public void testPut() {
        Sql2PostgresSinkTask task = new Sql2PostgresSinkTask();
        Map<String, String> props = new HashMap<>();
        props.put("postgres.jdbc.urls", "jdbc:postgresql://localhost:5432/test");
        props.put("postgres.username", "user");
        props.put("postgres.password", "pass");

        task.start(props);

        SinkRecord record = new SinkRecord("topic", 0, null, null, null, "{\"table\":\"test_table\",\"op\":\"c\",\"after\":{\"id\":1,\"name\":\"test\"}}", 0);
        task.put(Collections.singletonList(record));

        task.stop();
    }
}