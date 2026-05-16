/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.carvetrace.sdk.adapter.EventSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import javax.sql.DataSource;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class JdbcEventSourceTest {

    private DataSource dataSource;

    @BeforeEach
    void setUp() throws SQLException {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:test_" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        ds.setPassword("");
        this.dataSource = ds;
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE payments (id BIGINT PRIMARY KEY, amount INT, created_at TIMESTAMP)");
            s.execute("INSERT INTO payments VALUES (1, 100, TIMESTAMP '2026-05-14 10:00:00')");
            s.execute("INSERT INTO payments VALUES (2, 200, TIMESTAMP '2026-05-14 10:05:00')");
            s.execute("INSERT INTO payments VALUES (3, 300, TIMESTAMP '2026-05-14 10:10:00')");
        }
    }

    @Test
    void source_id_format() {
        JdbcEventSource src = new JdbcEventSource(dataSource, "payments", "id", "created_at");
        assertEquals("jdbc:payments", src.sourceId());
        assertTrue(src.supportsBatch());
        assertFalse(src.supportsLive());
    }

    @Test
    void batch_iterates_all_rows() {
        JdbcEventSource src = new JdbcEventSource(dataSource, "payments", "id", "created_at");
        List<EventSource.RawRecord> collected = new ArrayList<>();
        Iterator<EventSource.RawRecord> it = src.iterator();
        while (it.hasNext()) collected.add(it.next());
        assertEquals(3, collected.size());
        assertEquals("1", collected.get(0).sourceOffset());
        assertEquals("3", collected.get(2).sourceOffset());
        assertEquals("payments", collected.get(0).eventType());
    }

    @Test
    void payload_contains_column_values() {
        JdbcEventSource src = new JdbcEventSource(dataSource, "payments", "id", "created_at");
        EventSource.RawRecord first = src.iterator().next();
        String payload = new String(first.payload());
        assertTrue(payload.contains("ID=1"));
        assertTrue(payload.contains("AMOUNT=100"));
    }

    @Test
    void live_mode_throws() {
        JdbcEventSource src = new JdbcEventSource(dataSource, "payments", "id", "created_at");
        assertThrows(UnsupportedOperationException.class, () -> src.poll(Duration.ofMillis(1)));
    }
}
