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
import io.supertokens.pluginInterface.multitenancy.AppIdentifier;
import io.supertokens.pluginInterface.multitenancy.TenantIdentifier;
import io.supertokens.pluginInterface.opentelemetry.DbSpan;
import io.supertokens.pluginInterface.opentelemetry.OtelProvider;
import io.supertokens.storage.postgresql.QueryExecutorTemplate;
import io.supertokens.storage.postgresql.Start;
import io.supertokens.storageLayer.StorageLayer;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestRule;

import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.Assert.*;

/**
 * Live PostgreSQL integration test verifying that queries, transactions, ApplicationName, and prepared
 * statements emit structured OpenTelemetry spans and metrics through {@link OtelProvider}.
 */
public class OtelDbLiveTest {

    @Rule
    public TestRule watchman = Utils.getOnFailure();

    @Rule
    public TestRule retryFlaky = Utils.retryFlakyTest();

    @AfterClass
    public static void afterTesting() {
        Utils.afterTesting();
    }

    @Before
    public void beforeEach() {
        Utils.reset();
    }

    @Test
    public void testLiveQueriesAndTransactionsEmitOtelSpansAndMetrics() throws Exception {
        String[] args = {"../"};
        Utils.setValueInConfig("postgresql_connection_pool_size", "1");

        TestingProcessManager.TestingProcess process = TestingProcessManager.start(args);
        assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STARTED));
        try {
            Start start = (Start) StorageLayer.getBaseStorage(process.getProcess());
            RecordingOtelProvider recorder = new RecordingOtelProvider();
            start.setOtelProvider(recorder);

            // Verify ApplicationName is set on live pool connections and transactions emit spans + metrics
            String appName = start.startTransaction(con -> {
                Connection sqlCon = (Connection) con.getConnection();
                try {
                    String name = QueryExecutorTemplate.execute(sqlCon,
                            "SELECT application_name FROM pg_stat_activity WHERE pid = pg_backend_pid()",
                            null, rs -> rs.next() ? rs.getString(1) : null);
                    start.commitTransaction(con);
                    return name;
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            assertEquals("supertokens-core", appName);

            AppIdentifier appId = new AppIdentifier(null, null);
            start.findExistingUserIds(appId, List.of("u-otel-1", "u-otel-2"));

            RecordedSpan querySpan = recorder.spans.stream()
                    .filter(s -> !s.isTransaction && "app_id_to_user_id".equals(s.collectionName))
                    .findFirst()
                    .orElse(null);
            assertNotNull("Expected a DB query span for app_id_to_user_id, saw: " + recorder.spans, querySpan);
            assertEquals("postgresql", querySpan.dbSystem);
            assertEquals("SELECT", querySpan.operationName);
            assertEquals("SELECT app_id_to_user_id", querySpan.spanName);
            assertEquals("GeneralQueries.findUserIdsThatExist", querySpan.querySummary);
            assertTrue("Expected clean pg-<db>.<schema>-<8hex> poolName, got: " + querySpan.poolName,
                    querySpan.poolName.matches("^pg-[^.]+\\.public-[0-9a-f]{8}$"));

            RecordedOpMetric opMetric = recorder.opMetrics.stream()
                    .filter(m -> "app_id_to_user_id".equals(m.collectionName))
                    .findFirst()
                    .orElse(null);
            assertNotNull("Expected a DB operation duration metric", opMetric);
            assertEquals("GeneralQueries.findUserIdsThatExist", opMetric.querySummary);
            assertNull(opMetric.errorSqlState);
            assertTrue(opMetric.durationSeconds >= 0.0);

            RecordedSpan txSpan = recorder.spans.stream()
                    .filter(s -> s.isTransaction)
                    .findFirst()
                    .orElse(null);
            assertNotNull("Expected a transaction span", txSpan);
            assertEquals("TRANSACTION", txSpan.operationName);

            RecordedTxMetric txMetric = recorder.txMetrics.stream()
                    .filter(m -> "READ_COMMITTED".equals(m.isolationLevel))
                    .findFirst()
                    .orElse(null);
            assertNotNull("Expected a transaction metric", txMetric);
            assertEquals("committed", txMetric.outcome);
            assertEquals(1, txMetric.attempts);
            assertTrue(txMetric.durationSeconds >= 0.0);
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    private record RecordedSpan(String spanName, String dbSystem, String dbNamespace, String operationName,
                                String collectionName, String querySummary, String poolName, boolean isTransaction) {
    }

    private record RecordedOpMetric(String operationName, String collectionName, String querySummary,
                                    String errorSqlState, double durationSeconds) {
    }

    private record RecordedTxMetric(String isolationLevel, String outcome, int attempts, double durationSeconds) {
    }

    private static final class RecordingOtelProvider implements OtelProvider {
        final List<RecordedSpan> spans = new CopyOnWriteArrayList<>();
        final List<RecordedOpMetric> opMetrics = new CopyOnWriteArrayList<>();
        final List<RecordedTxMetric> txMetrics = new CopyOnWriteArrayList<>();

        @Override
        public void createLogEvent(TenantIdentifier tenantIdentifier, String logMessage, String logLevel) {
        }

        @Override
        public void createLogEvent(TenantIdentifier tenantIdentifier, String logMessage, String logLevel,
                                   Map<String, String> additionalAttributes) {
        }

        @Override
        public DbSpan startDbSpan(String spanName, String dbSystem, String dbNamespace, String operationName,
                                  String collectionName, String querySummary, String poolName, boolean isTransaction) {
            spans.add(new RecordedSpan(spanName, dbSystem, dbNamespace, operationName, collectionName, querySummary,
                    poolName, isTransaction));
            return DbSpan.NOOP;
        }

        @Override
        public void recordDbOperationDuration(String dbSystem, String dbNamespace, String operationName,
                                              String collectionName, String querySummary, String poolName,
                                              String errorSqlState, double durationSeconds) {
            opMetrics.add(new RecordedOpMetric(operationName, collectionName, querySummary, errorSqlState,
                    durationSeconds));
        }

        @Override
        public void recordDbTransaction(String dbSystem, String poolName, String isolationLevel, String outcome,
                                        int attempts, double durationSeconds) {
            txMetrics.add(new RecordedTxMetric(isolationLevel, outcome, attempts, durationSeconds));
        }
    }
}
