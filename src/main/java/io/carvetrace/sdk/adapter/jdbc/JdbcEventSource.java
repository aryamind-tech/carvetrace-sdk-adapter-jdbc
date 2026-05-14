/*
 * Copyright (c) 2026 Aryamind SARL
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.carvetrace.sdk.adapter.jdbc;

import io.carvetrace.sdk.adapter.EventSource;
import java.time.Duration;
import java.util.Iterator;
import java.util.Objects;
import javax.sql.DataSource;

/**
 * JDBC {@link EventSource} adapter — reads rows from a configured table as raw events. SCAFFOLD
 * ONLY: REPACKAGING.FULL Step 10 estimated 18-25h of work; this stub provides the package + API
 * shape so dependent modules can compile and reference the type. Full implementation deferred per
 * shipped report.
 *
 * <p>Production implementation will support:
 *
 * <ul>
 *   <li>Batch mode: {@code SELECT ... ORDER BY id} enumeration with paging.
 *   <li>Live mode (CDC variant): logical replication slots (PostgreSQL), Oracle GoldenGate, or
 *       polling-with-watermark for MySQL / generic JDBC.
 *   <li>Per-row payload mapping configured via YAML (per Decision 2 default).
 * </ul>
 *
 * @since 0.2.0 (REPACKAGING.FULL step 10 — scaffolded)
 */
public final class JdbcEventSource implements EventSource {

    private final DataSource dataSource;
    private final String tableName;
    private final String sourceId;

    public JdbcEventSource(DataSource dataSource, String tableName) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.tableName = Objects.requireNonNull(tableName, "tableName");
        this.sourceId = "jdbc:" + tableName;
    }

    @Override
    public String sourceId() {
        return sourceId;
    }

    @Override
    public boolean supportsLive() {
        return false;
    }

    @Override
    public boolean supportsBatch() {
        return true;
    }

    @Override
    public Iterator<RawRecord> poll(Duration timeout) {
        throw new UnsupportedOperationException("JdbcEventSource live mode not yet implemented");
    }

    @Override
    public Iterator<RawRecord> iterator() {
        throw new UnsupportedOperationException(
                "JdbcEventSource batch mode SCAFFOLD ONLY — implement per Step 10");
    }

    @Override
    public void close() {
        // no-op for SCAFFOLD
    }
}
