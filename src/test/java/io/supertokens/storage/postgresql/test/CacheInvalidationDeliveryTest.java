/*
 *    Copyright (c) 2026, VRAI Labs and/or its affiliates. All rights reserved.
 *
 *    This software is licensed under the Apache License, Version 2.0 (the
 *    "License") as published by the Apache Software Foundation.
 *
 *    You may not use this file except in compliance with the License. You may
 *    obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 *    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 *    License for the specific language governing permissions and limitations
 *    under the License.
 */

package io.supertokens.storage.postgresql.test;

import io.supertokens.ProcessState;
import io.supertokens.pluginInterface.cacheInvalidation.CacheInvalidationListener;
import io.supertokens.pluginInterface.cacheInvalidation.CacheInvalidationSubscription;
import io.supertokens.pluginInterface.exceptions.StorageTransactionLogicException;
import io.supertokens.storage.postgresql.Start;
import io.supertokens.storageLayer.StorageLayer;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestRule;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

/**
 * A cache invalidation message belongs to the transaction that publishes it: a subscriber gets it once that
 * transaction has committed, not before, and never if it rolls back. A message that arrived earlier would make
 * another core instance reload settings the writer has not finished writing.
 */
public class CacheInvalidationDeliveryTest {

    // The core's own subscription gets these messages too. It ignores them: it only reads messages of the version
    // it writes itself, which is not 0.
    private static final String PAYLOAD_PREFIX = "0|CacheInvalidationDeliveryTest|";

    // long enough for a message that was sent too early to show up: delivery over a local connection takes
    // milliseconds
    private static final long NOTHING_ARRIVES_WAIT_MS = 1500;
    private static final long ARRIVES_WAIT_MS = 15_000;

    @Rule
    public TestRule watchman = Utils.getOnFailure();

    @AfterClass
    public static void afterTesting() {
        Utils.afterTesting();
    }

    @Before
    public void beforeEach() {
        Utils.reset();
    }

    private static final class RecordingListener implements CacheInvalidationListener {
        final BlockingQueue<String> messages = new LinkedBlockingQueue<>();
        final CountDownLatch connected = new CountDownLatch(1);

        @Override
        public void onMessage(String payload) {
            if (payload.startsWith(PAYLOAD_PREFIX)) {
                messages.add(payload);
            }
        }

        @Override
        public void onConnected() {
            connected.countDown();
        }
    }

    @Test
    public void aMessageArrivesOnlyAfterItsTransactionCommits() throws Exception {
        String[] args = {"../"};
        TestingProcessManager.TestingProcess process = TestingProcessManager.start(args);
        assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STARTED));
        Start storage = (Start) StorageLayer.getBaseStorage(process.getProcess());

        RecordingListener listener = new RecordingListener();
        try (CacheInvalidationSubscription ignored = storage.subscribeToCacheInvalidations(listener)) {
            assertTrue(listener.connected.await(ARRIVES_WAIT_MS, TimeUnit.MILLISECONDS));

            String payload = PAYLOAD_PREFIX + "commit";
            storage.startTransaction(con -> {
                storage.publishCacheInvalidation_Transaction(con, payload);
                try {
                    assertNull("the message arrived before its transaction committed",
                            listener.messages.poll(NOTHING_ARRIVES_WAIT_MS, TimeUnit.MILLISECONDS));
                } catch (InterruptedException e) {
                    throw new StorageTransactionLogicException(e);
                }
                storage.commitTransaction(con);
                return null;
            });

            assertEquals(payload, listener.messages.poll(ARRIVES_WAIT_MS, TimeUnit.MILLISECONDS));
            assertNull("the message arrived more than once",
                    listener.messages.poll(NOTHING_ARRIVES_WAIT_MS, TimeUnit.MILLISECONDS));
        }

        process.kill();
        assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
    }

    @Test
    public void aMessageOfARolledBackTransactionNeverArrives() throws Exception {
        String[] args = {"../"};
        TestingProcessManager.TestingProcess process = TestingProcessManager.start(args);
        assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STARTED));
        Start storage = (Start) StorageLayer.getBaseStorage(process.getProcess());

        RecordingListener listener = new RecordingListener();
        try (CacheInvalidationSubscription ignored = storage.subscribeToCacheInvalidations(listener)) {
            assertTrue(listener.connected.await(ARRIVES_WAIT_MS, TimeUnit.MILLISECONDS));

            Exception rollback = new Exception("roll back");
            try {
                storage.startTransaction(con -> {
                    storage.publishCacheInvalidation_Transaction(con, PAYLOAD_PREFIX + "rolled back");
                    throw new StorageTransactionLogicException(rollback);
                });
                fail("the transaction should have failed");
            } catch (StorageTransactionLogicException e) {
                assertSame(rollback, e.actualException);
            }

            // PostgreSQL delivers messages in commit order: had the rolled back one been sent, it would be here
            // before this one
            String marker = PAYLOAD_PREFIX + "committed afterwards";
            storage.startTransaction(con -> {
                storage.publishCacheInvalidation_Transaction(con, marker);
                storage.commitTransaction(con);
                return null;
            });

            assertEquals(marker, listener.messages.poll(ARRIVES_WAIT_MS, TimeUnit.MILLISECONDS));
            assertNull(listener.messages.poll(NOTHING_ARRIVES_WAIT_MS, TimeUnit.MILLISECONDS));
        }

        process.kill();
        assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
    }
}
