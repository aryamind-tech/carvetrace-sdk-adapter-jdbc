/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.sdk.persistence.ChainHead;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

class JdbcChainHeadStoreConcurrencyTest {

    @Test
    void only_one_thread_succeeds_on_concurrent_genesis_cas() throws InterruptedException {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:concurrency_" + System.nanoTime() + ";DB_CLOSE_DELAY=-1;LOCK_TIMEOUT=10000");
        JdbcChainHeadStore store = new JdbcChainHeadStore(ds);

        int threads = 16;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger successes = new AtomicInteger();
        for (int i = 0; i < threads; i++) {
            final int seq = i;
            new Thread(() -> {
                try {
                    start.await();
                    byte[] h = new byte[32];
                    h[0] = (byte) seq;
                    ChainHead candidate = new ChainHead(new EventHash(h), 0, 100L + seq);
                    if (store.compareAndSwap("p", 0, ChainHead.GENESIS, candidate)) {
                        successes.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            }).start();
        }
        start.countDown();
        done.await();
        // INSERT-on-duplicate-key in H2 either throws or returns 0 from executeUpdate;
        // the impl swallows the unique-constraint exception with rollback so exactly 1 wins.
        assertEquals(1, successes.get(), "exactly one thread wins the JDBC INSERT race");
    }
}
