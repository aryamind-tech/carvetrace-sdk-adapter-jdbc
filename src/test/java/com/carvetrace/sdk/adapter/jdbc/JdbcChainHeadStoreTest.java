/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.sdk.persistence.ChainHead;
import java.util.Optional;
import javax.sql.DataSource;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class JdbcChainHeadStoreTest {

    private DataSource ds;

    @BeforeEach
    void newH2() {
        JdbcDataSource d = new JdbcDataSource();
        d.setURL("jdbc:h2:mem:heads_" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
        this.ds = d;
    }

    @Test
    void initial_state_empty() {
        JdbcChainHeadStore s = new JdbcChainHeadStore(ds);
        assertEquals(Optional.empty(), s.getHead("p", 0));
    }

    @Test
    void first_cas_from_genesis() {
        JdbcChainHeadStore s = new JdbcChainHeadStore(ds);
        byte[] h = new byte[32]; h[0] = 1;
        ChainHead next = new ChainHead(new EventHash(h), 0, 42L);
        assertTrue(s.compareAndSwap("p", 0, ChainHead.GENESIS, next));
        assertEquals(Optional.of(next), s.getHead("p", 0));
    }

    @Test
    void duplicate_first_cas_fails() {
        JdbcChainHeadStore s = new JdbcChainHeadStore(ds);
        byte[] h = new byte[32]; h[0] = 1;
        ChainHead a = new ChainHead(new EventHash(h), 0, 42L);
        ChainHead b = new ChainHead(new EventHash(h), 0, 43L);
        assertTrue(s.compareAndSwap("p", 0, ChainHead.GENESIS, a));
        assertFalse(s.compareAndSwap("p", 0, ChainHead.GENESIS, b));
        assertEquals(Optional.of(a), s.getHead("p", 0));
    }

    @Test
    void chain_extension() {
        JdbcChainHeadStore s = new JdbcChainHeadStore(ds);
        byte[] h1 = new byte[32]; h1[0] = 1;
        byte[] h2 = new byte[32]; h2[0] = 2;
        ChainHead a = new ChainHead(new EventHash(h1), 0, 100L);
        ChainHead b = new ChainHead(new EventHash(h2), 1, 200L);
        assertTrue(s.compareAndSwap("p", 0, ChainHead.GENESIS, a));
        assertTrue(s.compareAndSwap("p", 0, a, b));
        assertEquals(Optional.of(b), s.getHead("p", 0));
    }

    @Test
    void stale_cas_fails() {
        JdbcChainHeadStore s = new JdbcChainHeadStore(ds);
        byte[] h1 = new byte[32]; h1[0] = 1;
        byte[] h2 = new byte[32]; h2[0] = 2;
        byte[] h3 = new byte[32]; h3[0] = 3;
        ChainHead a = new ChainHead(new EventHash(h1), 0, 1L);
        ChainHead b = new ChainHead(new EventHash(h2), 1, 2L);
        ChainHead c = new ChainHead(new EventHash(h3), 1, 3L);
        s.compareAndSwap("p", 0, ChainHead.GENESIS, a);
        s.compareAndSwap("p", 0, a, b);
        // Stale CAS using a (which is now superseded)
        assertFalse(s.compareAndSwap("p", 0, a, c));
        assertEquals(Optional.of(b), s.getHead("p", 0));
    }
}
