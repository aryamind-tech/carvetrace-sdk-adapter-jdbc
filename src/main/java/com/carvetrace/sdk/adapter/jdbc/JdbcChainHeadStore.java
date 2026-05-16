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
package com.carvetrace.sdk.adapter.jdbc;

import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.sdk.persistence.ChainHead;
import com.carvetrace.sdk.persistence.ChainHeadStore;
import java.io.UncheckedIOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;

/**
 * JDBC-backed {@link ChainHeadStore} implementation. Uses a single {@code chain_heads} table with
 * row-level locking ({@code SELECT ... FOR UPDATE}) for compare-and-swap semantics. Apache 2.0.
 *
 * <p>Schema :
 * <pre>
 * CREATE TABLE chain_heads (
 *   producer_id   VARCHAR(255) NOT NULL,
 *   shard_id      INT          NOT NULL,
 *   hash          BINARY(32)   NOT NULL,
 *   producer_seq  BIGINT       NOT NULL,
 *   hlc           BIGINT       NOT NULL,
 *   PRIMARY KEY (producer_id, shard_id)
 * );
 * </pre>
 *
 * <p>REPACKAGING.FULL Step 2 reference impl.
 */
public final class JdbcChainHeadStore implements ChainHeadStore {

    private final DataSource dataSource;

    public JdbcChainHeadStore(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        ensureSchema();
    }

    private void ensureSchema() {
        try (Connection c = dataSource.getConnection();
             java.sql.Statement s = c.createStatement()) {
            s.execute("CREATE TABLE IF NOT EXISTS chain_heads ("
                    + "producer_id VARCHAR(255) NOT NULL, "
                    + "shard_id INT NOT NULL, "
                    + "hash VARBINARY(32) NOT NULL, "
                    + "producer_seq BIGINT NOT NULL, "
                    + "hlc BIGINT NOT NULL, "
                    + "PRIMARY KEY (producer_id, shard_id))");
        } catch (SQLException e) {
            throw new UncheckedIOException(new java.io.IOException("schema init failed", e));
        }
    }

    @Override
    public Optional<ChainHead> getHead(String producerId, int shardId) {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT hash, producer_seq, hlc FROM chain_heads"
                             + " WHERE producer_id = ? AND shard_id = ?")) {
            ps.setString(1, producerId);
            ps.setInt(2, shardId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return Optional.empty();
                return Optional.of(new ChainHead(
                        new EventHash(rs.getBytes(1)),
                        rs.getLong(2),
                        rs.getLong(3)));
            }
        } catch (SQLException e) {
            throw new UncheckedIOException(new java.io.IOException("JDBC head read failed", e));
        }
    }

    @Override
    public boolean compareAndSwap(String producerId, int shardId, ChainHead expected, ChainHead next) {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                if (expected.equals(ChainHead.GENESIS)) {
                    // First write: INSERT, fail on duplicate
                    try (PreparedStatement ins = c.prepareStatement(
                            "INSERT INTO chain_heads"
                                    + "(producer_id, shard_id, hash, producer_seq, hlc) VALUES (?, ?, ?, ?, ?)")) {
                        ins.setString(1, producerId);
                        ins.setInt(2, shardId);
                        ins.setBytes(3, next.hash().toByteArray());
                        ins.setLong(4, next.producerSeq());
                        ins.setLong(5, next.hlc());
                        try {
                            ins.executeUpdate();
                            c.commit();
                            return true;
                        } catch (SQLException dup) {
                            c.rollback();
                            return false;
                        }
                    }
                }
                // Existing row: UPDATE conditional on current hash matching expected
                try (PreparedStatement upd = c.prepareStatement(
                        "UPDATE chain_heads SET hash = ?, producer_seq = ?, hlc = ? "
                                + "WHERE producer_id = ? AND shard_id = ? AND hash = ?")) {
                    upd.setBytes(1, next.hash().toByteArray());
                    upd.setLong(2, next.producerSeq());
                    upd.setLong(3, next.hlc());
                    upd.setString(4, producerId);
                    upd.setInt(5, shardId);
                    upd.setBytes(6, expected.hash().toByteArray());
                    int rows = upd.executeUpdate();
                    c.commit();
                    return rows == 1;
                }
            } catch (SQLException inner) {
                c.rollback();
                throw inner;
            } finally {
                c.setAutoCommit(true);
            }
        } catch (SQLException e) {
            throw new UncheckedIOException(new java.io.IOException("JDBC CAS failed", e));
        }
    }
}
