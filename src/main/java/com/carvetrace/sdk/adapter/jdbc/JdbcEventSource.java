/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.jdbc;

import com.carvetrace.sdk.adapter.EventSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import javax.sql.DataSource;

/**
 * JDBC {@link EventSource} adapter — batch-mode enumeration of rows from a configured table.
 * Each row becomes one {@link RawRecord} with payload = the row serialised as
 * tab-separated key=value pairs ; eventType = the table name ; sourceOffset = primary key value ;
 * timestamp = the {@code timestampColumn} value.
 *
 * <p>REPACKAGING.FULL Step 10. Apache 2.0. PostgreSQL/MySQL/Oracle compatible (any JDBC driver
 * with cursor-style ResultSet support).
 */
public final class JdbcEventSource implements EventSource {

    private final DataSource dataSource;
    private final String tableName;
    private final String primaryKeyColumn;
    private final String timestampColumn;
    private final String sourceId;

    public JdbcEventSource(DataSource dataSource, String tableName,
                           String primaryKeyColumn, String timestampColumn) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.tableName = Objects.requireNonNull(tableName, "tableName");
        this.primaryKeyColumn = Objects.requireNonNull(primaryKeyColumn, "primaryKeyColumn");
        this.timestampColumn = Objects.requireNonNull(timestampColumn, "timestampColumn");
        this.sourceId = "jdbc:" + tableName;
    }

    @Override public String sourceId() { return sourceId; }
    @Override public boolean supportsLive() { return false; }
    @Override public boolean supportsBatch() { return true; }

    @Override
    public Iterator<RawRecord> poll(Duration timeout) {
        throw new UnsupportedOperationException("JdbcEventSource is batch-only; CDC variant is a follow-up");
    }

    @Override
    public Iterator<RawRecord> iterator() {
        try {
            Connection conn = dataSource.getConnection();
            String sql = "SELECT * FROM " + tableName + " ORDER BY " + primaryKeyColumn + " ASC";
            PreparedStatement stmt = conn.prepareStatement(sql);
            ResultSet rs = stmt.executeQuery();
            return new RsIterator(conn, stmt, rs, tableName, primaryKeyColumn, timestampColumn);
        } catch (SQLException e) {
            throw new RuntimeException("JDBC source iteration failed", e);
        }
    }

    @Override
    public void close() { /* per-iteration ResultSet manages its own connection */ }

    private static final class RsIterator implements Iterator<RawRecord> {
        private final Connection conn;
        private final PreparedStatement stmt;
        private final ResultSet rs;
        private final String tableName;
        private final String primaryKeyColumn;
        private final String timestampColumn;
        private boolean closed;
        private boolean nextLoaded;
        private boolean hasNext;

        RsIterator(Connection c, PreparedStatement s, ResultSet r,
                   String tn, String pk, String ts) {
            this.conn = c;
            this.stmt = s;
            this.rs = r;
            this.tableName = tn;
            this.primaryKeyColumn = pk;
            this.timestampColumn = ts;
        }

        @Override
        public boolean hasNext() {
            if (closed) return false;
            if (!nextLoaded) {
                try {
                    hasNext = rs.next();
                    if (!hasNext) closeQuietly();
                } catch (SQLException e) {
                    closeQuietly();
                    throw new RuntimeException("hasNext failed", e);
                }
                nextLoaded = true;
            }
            return hasNext;
        }

        @Override
        public RawRecord next() {
            if (!hasNext()) throw new java.util.NoSuchElementException();
            try {
                ResultSetMetaData md = rs.getMetaData();
                StringBuilder payload = new StringBuilder();
                for (int i = 1; i <= md.getColumnCount(); i++) {
                    if (i > 1) payload.append('\t');
                    payload.append(md.getColumnName(i)).append('=').append(rs.getString(i));
                }
                String pk = rs.getString(primaryKeyColumn);
                long ts = rs.getTimestamp(timestampColumn) != null
                        ? rs.getTimestamp(timestampColumn).getTime()
                        : System.currentTimeMillis();
                nextLoaded = false;
                return new RawRecord(payload.toString().getBytes(StandardCharsets.UTF_8),
                        pk, tableName, ts);
            } catch (SQLException e) {
                closeQuietly();
                throw new RuntimeException("row read failed", e);
            }
        }

        private void closeQuietly() {
            if (closed) return;
            closed = true;
            try { rs.close(); } catch (SQLException ignored) {}
            try { stmt.close(); } catch (SQLException ignored) {}
            try { conn.close(); } catch (SQLException ignored) {}
        }
    }
}
