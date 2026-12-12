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

package io.supertokens.storage.postgresql;

import com.zaxxer.hikari.metrics.IMetricsTracker;
import com.zaxxer.hikari.metrics.PoolStats;
import io.supertokens.pluginInterface.opentelemetry.ConnectionPoolMetricsRecorder;
import io.supertokens.pluginInterface.opentelemetry.ConnectionPoolMetricsSupplier;
import io.supertokens.pluginInterface.opentelemetry.DbSpan;
import io.supertokens.pluginInterface.opentelemetry.OtelProvider;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Pure unit tests for the OpenTelemetry DB instrumentation: SQL metadata resolution, the span + duration
 * emission of the {@link QueryExecutorTemplate} Connection-level overloads (read from
 * {@link DbTelemetryContext} off the thread), the executeBatch trailing-flush fix, the HikariCP
 * metrics-tracker bridge, and the ThreadLocal context scoping. No database or running core is involved —
 * the JDBC objects and the {@link OtelProvider} are Mockito mocks.
 *
 * <p>Every SQL string below carries a unique marker comment: {@link QueryMetadata}'s static cache is
 * process-wide and its cold path captures the caller method at first resolution, so distinct SQL per check
 * keeps each assertion deterministic regardless of test execution order.
 */
public class OtelDbInstrumentationUnitTest {

    private static final String DB_SYSTEM = "postgresql";
    private static final String DB_NAMESPACE = "supertokens.public";
    private static final String POOL_NAME = "pg-supertokens.public-abc12345";

    private static List<PreparedStatementValueSetter> nSetters(int n) {
        List<PreparedStatementValueSetter> setters = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            setters.add(pst -> {
            });
        }
        return setters;
    }

    /** A small fake telemetry provider whose startDbSpan hands back the given (mock) span. */
    private static OtelProvider mockOtel(DbSpan span) {
        OtelProvider otel = mock(OtelProvider.class);
        when(otel.startDbSpan(anyString(), anyString(), anyString(), anyString(), any(), anyString(), anyString(),
                anyBoolean())).thenReturn(span);
        return otel;
    }

    private static DbTelemetryContext ctxWith(OtelProvider otel) {
        return new DbTelemetryContext(otel, DB_NAMESPACE, POOL_NAME);
    }

    private static Connection connectionReturning(PreparedStatement pst) throws SQLException {
        Connection con = mock(Connection.class);
        when(con.prepareStatement(anyString())).thenReturn(pst);
        return con;
    }

    private static PreparedStatement preparedQueryReturning(ResultSet result) throws SQLException {
        PreparedStatement pst = mock(PreparedStatement.class);
        when(pst.executeQuery()).thenReturn(result);
        return pst;
    }

    private static PreparedStatement preparedUpdateReturning(int rows) throws SQLException {
        PreparedStatement pst = mock(PreparedStatement.class);
        when(pst.executeUpdate()).thenReturn(rows);
        return pst;
    }

    // ------------------------------------------------------------------
    // QueryMetadata.resolve
    // ------------------------------------------------------------------

    @Test
    public void testQueryMetadataParsing() {
        String caller = "OtelDbInstrumentationUnitTest.testQueryMetadataParsing";

        QueryMetadata select = QueryMetadata.resolve("SELECT * FROM session_info /*testQueryMetadataParsing.select*/",
                false);
        assertEquals("SELECT", select.operationName());
        assertEquals("session_info", select.collectionName());
        assertEquals("SELECT session_info", select.spanName());
        assertEquals(caller, select.querySummary());
        // the static cache must serve the identical instance for a repeated lookup
        assertSame(select, QueryMetadata.resolve("SELECT * FROM session_info /*testQueryMetadataParsing.select*/",
                false));

        QueryMetadata insert = QueryMetadata.resolve(
                "INSERT INTO emailpassword_users (user_id, email) VALUES (?, ?) /*testQueryMetadataParsing.insert*/",
                false);
        assertEquals("INSERT", insert.operationName());
        assertEquals("emailpassword_users", insert.collectionName());
        assertEquals("INSERT emailpassword_users", insert.spanName());

        QueryMetadata update = QueryMetadata.resolve(
                "UPDATE session_info SET expires = ? WHERE session_id = ? /*testQueryMetadataParsing.update*/", false);
        assertEquals("UPDATE", update.operationName());
        assertEquals("session_info", update.collectionName());
        assertEquals("UPDATE session_info", update.spanName());

        QueryMetadata delete = QueryMetadata.resolve(
                "DELETE FROM session_info WHERE session_id = ? /*testQueryMetadataParsing.delete*/", false);
        assertEquals("DELETE", delete.operationName());
        assertEquals("session_info", delete.collectionName());
        assertEquals("DELETE session_info", delete.spanName());

        // WITH: the operation is the first top-level DML keyword, not the keyword inside the CTE body
        QueryMetadata cte = QueryMetadata.resolve(
                "WITH expired AS (SELECT session_id FROM session_info WHERE expires < ?) "
                        + "DELETE FROM session_info USING expired WHERE session_info.session_id = expired.session_id "
                        + "/*testQueryMetadataParsing.cte*/",
                false);
        assertEquals("DELETE", cte.operationName());
        assertEquals("session_info", cte.collectionName());
        assertEquals("DELETE session_info", cte.spanName());
    }

    @Test
    public void testQueryMetadataStripsSchemaAndQuotes() {
        QueryMetadata schemaQualified = QueryMetadata.resolve(
                "SELECT * FROM myschema.session_info /*testQueryMetadataStripsSchemaAndQuotes.schema*/", false);
        assertEquals("SELECT", schemaQualified.operationName());
        assertEquals("session_info", schemaQualified.collectionName());

        QueryMetadata quoted = QueryMetadata.resolve(
                "SELECT * FROM \"MySchema\".\"Session_Info\" /*testQueryMetadataStripsSchemaAndQuotes.quoted*/",
                false);
        assertEquals("session_info", quoted.collectionName());
        assertEquals("SELECT session_info", quoted.spanName());
    }

    @Test
    public void testQueryMetadataFindsInnerTableOfSubquery() {
        // FROM ( does not match the identifier pattern, so the regex falls through to the real inner table
        QueryMetadata subquery = QueryMetadata.resolve(
                "SELECT COUNT(*) FROM (SELECT user_id FROM app_id_to_user_id WHERE primary_user_id = ?) t "
                        + "/*testQueryMetadataFindsInnerTableOfSubquery*/",
                false);
        assertEquals("SELECT", subquery.operationName());
        assertEquals("app_id_to_user_id", subquery.collectionName());
        assertEquals("SELECT app_id_to_user_id", subquery.spanName());
    }

    @Test
    public void testQueryMetadataBatchPrefix() {
        String sql = "INSERT INTO users (id, email) VALUES (?, ?) /*testQueryMetadataBatchPrefix*/";

        QueryMetadata plain = QueryMetadata.resolve(sql, false);
        assertEquals("INSERT", plain.operationName());

        QueryMetadata batch = QueryMetadata.resolve(sql, true);
        assertEquals("BATCH INSERT", batch.operationName());
        assertEquals("users", batch.collectionName());
        assertEquals("BATCH INSERT users", batch.spanName());
        // batch executions cache under a distinct key, so both stay independently cached
        assertSame(batch, QueryMetadata.resolve(sql, true));
        assertSame(plain, QueryMetadata.resolve(sql, false));
    }

    @Test
    public void testQueryMetadataCapturesNonLambdaCaller() {
        // resolved directly from this test method: the walker must skip the template/metadata frames and
        // land on this method
        QueryMetadata meta = QueryMetadata.resolve(
                "SELECT 1 FROM session_info /*testQueryMetadataCapturesNonLambdaCaller*/", false);
        assertEquals("OtelDbInstrumentationUnitTest.testQueryMetadataCapturesNonLambdaCaller", meta.querySummary());

        // resolved from inside a lambda of this method: javac's synthetic lambda$<method>$0 frame must be
        // folded back to the enclosing method name
        java.util.function.Supplier<QueryMetadata> resolver = () -> QueryMetadata.resolve(
                "SELECT 1 FROM session_info /*testQueryMetadataCapturesNonLambdaCaller.lambda*/", false);
        QueryMetadata fromLambda = resolver.get();
        assertEquals("OtelDbInstrumentationUnitTest.testQueryMetadataCapturesNonLambdaCaller",
                fromLambda.querySummary());
    }

    // ------------------------------------------------------------------
    // QueryExecutorTemplate telemetry
    // ------------------------------------------------------------------

    @Test
    public void testExecuteEmitsSpanAndDuration() throws Exception {
        DbSpan span = mock(DbSpan.class);
        OtelProvider otel = mockOtel(span);
        ResultSet result = mock(ResultSet.class);
        PreparedStatement pst = preparedQueryReturning(result);
        Connection con = connectionReturning(pst);
        String QUERY = "SELECT refresh_token FROM session_info WHERE session_id = ? "
                + "/*testExecuteEmitsSpanAndDuration*/";
        String caller = "OtelDbInstrumentationUnitTest.testExecuteEmitsSpanAndDuration";

        try (DbTelemetryContext.Scope ignored = DbTelemetryContext.bind(ctxWith(otel))) {
            QueryExecutorTemplate.execute(con, QUERY, pst1 -> {
            }, res -> null);
        }

        verify(otel).startDbSpan(eq("SELECT session_info"), eq(DB_SYSTEM), eq(DB_NAMESPACE), eq("SELECT"),
                eq("session_info"), eq(caller), eq(POOL_NAME), eq(false));
        verify(otel).recordDbOperationDuration(eq(DB_SYSTEM), eq(DB_NAMESPACE), eq("SELECT"), eq("session_info"),
                eq(caller), eq(POOL_NAME), isNull(), anyDouble());
    }

    @Test
    public void testExecuteWithoutBoundContextSkipsTelemetry() throws Exception {
        PreparedStatement pst = preparedQueryReturning(mock(ResultSet.class));
        Connection con = connectionReturning(pst);

        // no context bound on this thread: the plain JDBC path must run, and nothing can be verified
        // against a provider (none exists) - the value of this check is that the fast path is exercised
        QueryExecutorTemplate.execute(con,
                "SELECT 1 FROM session_info /*testExecuteWithoutBoundContextSkipsTelemetry*/",
                pst1 -> {
                }, res -> null);
        verify(pst).executeQuery();
        assertNull(DbTelemetryContext.current());
    }

    @Test
    public void testUpdateEmitsSpanAndDuration() throws Exception {
        DbSpan span = mock(DbSpan.class);
        OtelProvider otel = mockOtel(span);
        PreparedStatement pst = preparedUpdateReturning(5);
        Connection con = connectionReturning(pst);
        String QUERY = "UPDATE session_info SET expires = ? WHERE session_id = ? /*testUpdateEmitsSpanAndDuration*/";
        String caller = "OtelDbInstrumentationUnitTest.testUpdateEmitsSpanAndDuration";

        try (DbTelemetryContext.Scope ignored = DbTelemetryContext.bind(ctxWith(otel))) {
            int rows = QueryExecutorTemplate.update(con, QUERY, pst1 -> {
            });
            assertEquals(5, rows);
        }

        verify(otel).startDbSpan(eq("UPDATE session_info"), eq(DB_SYSTEM), eq(DB_NAMESPACE), eq("UPDATE"),
                eq("session_info"), eq(caller), eq(POOL_NAME), eq(false));
        verify(otel).recordDbOperationDuration(eq(DB_SYSTEM), eq(DB_NAMESPACE), eq("UPDATE"), eq("session_info"),
                eq(caller), eq(POOL_NAME), isNull(), anyDouble());
    }

    @Test
    public void testExecuteBatchEmitsSpanWithBatchSize() throws Exception {
        DbSpan span = mock(DbSpan.class);
        OtelProvider otel = mockOtel(span);
        PreparedStatement pst = mock(PreparedStatement.class);
        Connection con = connectionReturning(pst);
        String QUERY = "INSERT INTO users (id, email) VALUES (?, ?) /*testExecuteBatchEmitsSpanWithBatchSize*/";
        String caller = "OtelDbInstrumentationUnitTest.testExecuteBatchEmitsSpanWithBatchSize";
        List<PreparedStatementValueSetter> setters = nSetters(3);

        try (DbTelemetryContext.Scope ignored = DbTelemetryContext.bind(ctxWith(otel))) {
            QueryExecutorTemplate.executeBatch(con, QUERY, setters);
        }

        verify(pst, times(3)).addBatch();
        verify(span).setAttribute("db.operation.batch.size", 3L);
        verify(otel).startDbSpan(eq("BATCH INSERT users"), eq(DB_SYSTEM), eq(DB_NAMESPACE), eq("BATCH INSERT"),
                eq("users"), eq(caller), eq(POOL_NAME), eq(false));
        verify(otel).recordDbOperationDuration(eq(DB_SYSTEM), eq(DB_NAMESPACE), eq("BATCH INSERT"), eq("users"),
                eq(caller), eq(POOL_NAME), isNull(), anyDouble());
    }

    @Test
    public void testExecuteErrorRecordsSqlStateAndDuration() throws Exception {
        DbSpan span = mock(DbSpan.class);
        OtelProvider otel = mockOtel(span);
        SQLException failure = new SQLException("duplicate key value", "23505", 0);
        PreparedStatement pst = mock(PreparedStatement.class);
        when(pst.executeQuery()).thenThrow(failure);
        Connection con = connectionReturning(pst);
        String QUERY = "SELECT 1 FROM session_info /*testExecuteErrorRecordsSqlStateAndDuration*/";

        try (DbTelemetryContext.Scope ignored = DbTelemetryContext.bind(ctxWith(otel))) {
            QueryExecutorTemplate.execute(con, QUERY, pst1 -> {
            }, res -> null);
            fail("expected the SQLException to propagate");
        } catch (SQLException thrown) {
            assertSame("the driver failure must reach the caller unchanged", failure, thrown);
        }

        verify(span).recordError("23505", failure);
        verify(otel).recordDbOperationDuration(eq(DB_SYSTEM), eq(DB_NAMESPACE), eq("SELECT"), eq("session_info"),
                anyString(), eq(POOL_NAME), eq("23505"), anyDouble());
    }

    @Test
    public void testSchemaMismatchErrorKeepsSqlStateOnMetric() throws Exception {
        DbSpan span = mock(DbSpan.class);
        OtelProvider otel = mockOtel(span);
        SQLException failure = new SQLException("column sess.x does not exist", "42703", 0);
        PreparedStatement pst = mock(PreparedStatement.class);
        when(pst.executeQuery()).thenThrow(failure);
        Connection con = connectionReturning(pst);
        String QUERY = "SELECT sess.x FROM session_info sess /*testSchemaMismatchErrorKeepsSqlStateOnMetric*/";

        try (DbTelemetryContext.Scope ignored = DbTelemetryContext.bind(ctxWith(otel))) {
            QueryExecutorTemplate.execute(con, QUERY, pst1 -> {
            }, res -> null);
            fail("expected the SQLException to propagate");
        } catch (SQLException thrown) {
            assertTrue("schema-mismatch failures must carry the operator-facing hint",
                    thrown.getMessage().contains("Schema mismatch"));
            assertEquals("42703", thrown.getSQLState());
        }

        verify(span).recordError("42703", failure);
        verify(otel).recordDbOperationDuration(eq(DB_SYSTEM), eq(DB_NAMESPACE), eq("SELECT"), eq("session_info"),
                anyString(), eq(POOL_NAME), eq("42703"), anyDouble());
    }

    @Test
    public void testExecuteBatchErrorRecordsSqlStateAndDuration() throws Exception {
        DbSpan span = mock(DbSpan.class);
        OtelProvider otel = mockOtel(span);
        SQLException failure = new SQLException("duplicate key value", "23505", 0);
        PreparedStatement pst = mock(PreparedStatement.class);
        when(pst.executeBatch()).thenThrow(failure);
        Connection con = connectionReturning(pst);
        String QUERY = "INSERT INTO users (id) VALUES (?) /*testExecuteBatchErrorRecordsSqlStateAndDuration*/";
        List<PreparedStatementValueSetter> setters = nSetters(2);

        try (DbTelemetryContext.Scope ignored = DbTelemetryContext.bind(ctxWith(otel))) {
            QueryExecutorTemplate.executeBatch(con, QUERY, setters);
            fail("expected the SQLException to propagate");
        } catch (SQLException thrown) {
            assertSame(failure, thrown);
        }

        verify(span).recordError("23505", failure);
        verify(span).setAttribute("db.operation.batch.size", 2L);
        verify(otel).recordDbOperationDuration(eq(DB_SYSTEM), eq(DB_NAMESPACE), eq("BATCH INSERT"), eq("users"),
                anyString(), eq(POOL_NAME), eq("23505"), anyDouble());
    }

    // ------------------------------------------------------------------
    // executeBatch trailing flush
    // ------------------------------------------------------------------

    @Test
    public void testExecuteBatchFlushesExactlyOnceForHundredRows() throws Exception {
        PreparedStatement pst = mock(PreparedStatement.class);
        Connection con = connectionReturning(pst);
        String QUERY = "INSERT INTO users (id) VALUES (?) /*testExecuteBatchFlushesExactlyOnceForHundredRows*/";

        QueryExecutorTemplate.executeBatch(con, QUERY, nSetters(100));

        // the in-loop flush at row 100 must be the ONLY executeBatch: an unconditional trailing flush used
        // to send a second, empty batch to the server after every exact multiple of the chunk size
        verify(pst, times(1)).executeBatch();
        verify(pst, times(100)).addBatch();
    }

    @Test
    public void testExecuteBatchFlushesTwiceForHundredFiveRows() throws Exception {
        PreparedStatement pst = mock(PreparedStatement.class);
        Connection con = connectionReturning(pst);
        String QUERY = "INSERT INTO users (id) VALUES (?) /*testExecuteBatchFlushesTwiceForHundredFiveRows*/";

        QueryExecutorTemplate.executeBatch(con, QUERY, nSetters(105));

        // one in-loop flush at row 100 plus the trailing flush for the remaining 5 rows
        verify(pst, times(2)).executeBatch();
        verify(pst, times(105)).addBatch();
    }

    // ------------------------------------------------------------------
    // HikariOtelMetricsTrackerFactory
    // ------------------------------------------------------------------

    @Test
    public void testMetricsTrackerFactoryForwardsPoolStatsAndLifecycle() {
        OtelProvider otel = mock(OtelProvider.class);
        ConnectionPoolMetricsRecorder recorder = mock(ConnectionPoolMetricsRecorder.class);
        when(otel.registerConnectionPoolMetrics(anyString(), any(ConnectionPoolMetricsSupplier.class)))
                .thenReturn(recorder);

        // a real PoolStats subclass whose getters are overridden, so the factory's supplier must be polled
        // through the very same object the pool would hand over
        PoolStats poolStats = new PoolStats(60_000) {
            @Override
            protected void update() {
            }

            @Override
            public int getActiveConnections() {
                return 3;
            }

            @Override
            public int getIdleConnections() {
                return 4;
            }

            @Override
            public int getTotalConnections() {
                return 7;
            }

            @Override
            public int getPendingThreads() {
                return 1;
            }

            @Override
            public int getMaxConnections() {
                return 10;
            }

            @Override
            public int getMinConnections() {
                return 2;
            }
        };

        IMetricsTracker tracker = new HikariOtelMetricsTrackerFactory(otel).create("pg-mydb.public-deadbeef",
                poolStats);

        ArgumentCaptor<ConnectionPoolMetricsSupplier> supplierCaptor =
                ArgumentCaptor.forClass(ConnectionPoolMetricsSupplier.class);
        verify(otel).registerConnectionPoolMetrics(eq("pg-mydb.public-deadbeef"), supplierCaptor.capture());
        ConnectionPoolMetricsSupplier supplier = supplierCaptor.getValue();
        assertEquals(3, supplier.getActiveConnections());
        assertEquals(4, supplier.getIdleConnections());
        assertEquals(7, supplier.getTotalConnections());
        assertEquals(1, supplier.getPendingThreads());
        assertEquals(10, supplier.getMaxConnections());
        assertEquals(2, supplier.getMinConnections());

        tracker.recordConnectionCreatedMillis(11);
        verify(recorder).recordConnectionCreatedMillis(11);
        tracker.recordConnectionAcquiredNanos(12);
        verify(recorder).recordConnectionAcquiredNanos(12);
        tracker.recordConnectionUsageMillis(13);
        verify(recorder).recordConnectionUsageMillis(13);
        tracker.recordConnectionTimeout();
        verify(recorder).recordConnectionTimeout();

        // pool shutdown must unregister the gauges: the tracker forwards every close call (recorders
        // guarantee their own idempotency)
        tracker.close();
        verify(recorder, times(1)).close();
        tracker.close();
        verify(recorder, times(2)).close();
        verify(otel, never()).startDbSpan(anyString(), anyString(), anyString(), anyString(), any(), anyString(),
                anyString(), anyBoolean());
    }

    // ------------------------------------------------------------------
    // DbTelemetryContext scoping
    // ------------------------------------------------------------------

    @Test
    public void testBindNestedScopesRestoreAndRemoveThreadLocal() throws Exception {
        OtelProvider otel = mock(OtelProvider.class);
        DbTelemetryContext ctx1 = ctxWith(otel);
        DbTelemetryContext ctx2 = new DbTelemetryContext(otel, "other.namespace", "pg-other-feedface");

        assertNull(DbTelemetryContext.current());
        try (DbTelemetryContext.Scope outer = DbTelemetryContext.bind(ctx1)) {
            assertSame(ctx1, DbTelemetryContext.current());
            try (DbTelemetryContext.Scope inner = DbTelemetryContext.bind(ctx2)) {
                assertSame(ctx2, DbTelemetryContext.current());
            }
            // closing the inner scope restores the outer context, not null
            assertSame(ctx1, DbTelemetryContext.current());
        }
        // closing the outermost scope must remove the ThreadLocal entry entirely
        assertNull(DbTelemetryContext.current());

        // the same holds on a worker thread: what a thread binds and closes stays on that thread
        AtomicReference<DbTelemetryContext> seenOnOtherThread = new AtomicReference<>();
        Thread worker = new Thread(() -> {
            try (DbTelemetryContext.Scope scope = DbTelemetryContext.bind(ctx1)) {
                seenOnOtherThread.set(DbTelemetryContext.current());
            }
        });
        worker.start();
        worker.join();
        assertSame(ctx1, seenOnOtherThread.get());
        assertNull("another thread's scope must never leak into this one", DbTelemetryContext.current());
    }

    @Test
    public void testBindNullSharesNoopScopeAndLeavesCurrentUntouched() {
        assertNull(DbTelemetryContext.current());

        // bind(null) on a clean thread must be the shared zero-allocation scope, twice
        DbTelemetryContext.Scope noop1 = DbTelemetryContext.bind(null);
        DbTelemetryContext.Scope noop2 = DbTelemetryContext.bind(null);
        assertSame(noop1, noop2);
        assertNull(DbTelemetryContext.current());
        noop1.close();
        assertNull(DbTelemetryContext.current());

        // bind(null) inside an outer scope must not disturb it
        OtelProvider otel = mock(OtelProvider.class);
        DbTelemetryContext ctx = ctxWith(otel);
        try (DbTelemetryContext.Scope outer = DbTelemetryContext.bind(ctx)) {
            DbTelemetryContext.Scope noopInside = DbTelemetryContext.bind(null);
            noopInside.close();
            assertSame("closing a null-bind scope must leave the outer context bound", ctx,
                    DbTelemetryContext.current());
        }
        assertNull(DbTelemetryContext.current());
    }

    @Test
    public void testWithPoolNameKeepsProviderAndNamespace() {
        OtelProvider otel = mock(OtelProvider.class);
        DbTelemetryContext ctx = ctxWith(otel);
        DbTelemetryContext bulkImport = ctx.withPoolName(POOL_NAME + "-bulk-import");

        assertSame(otel, bulkImport.otelProvider());
        assertEquals(DB_NAMESPACE, bulkImport.dbNamespace());
        assertEquals(POOL_NAME + "-bulk-import", bulkImport.poolName());
        // the original context is untouched (immutable holder)
        assertEquals(POOL_NAME, ctx.poolName());
    }
}
