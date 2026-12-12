/*
 *    Copyright (c) 2022, VRAI Labs and/or its affiliates. All rights reserved.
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

import io.supertokens.pluginInterface.exceptions.StorageQueryException;
import io.supertokens.pluginInterface.opentelemetry.DbSpan;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;

public interface QueryExecutorTemplate {

    static <T> T execute(Start start, String QUERY, PreparedStatementValueSetter setter,
                         ResultSetValueExtractor<T> mapper) throws SQLException, StorageQueryException {
        try (Connection con = ConnectionPool.getConnection(start)) {
            // bind this storage's telemetry context so the Connection-level overload below emits its span
            // and duration sample tagged with this storage's namespace and pool; a no-op when telemetry is
            // unavailable
            try (DbTelemetryContext.Scope ignored = DbTelemetryContext.bind(start.getDbTelemetryContext())) {
                return execute(con, QUERY, setter, mapper);
            }
        }
    }

    static <T> T execute(Connection con, String QUERY, PreparedStatementValueSetter setter,
                         ResultSetValueExtractor<T> mapper) throws SQLException, StorageQueryException {
        if (setter == null)
            setter = PreparedStatementValueSetter.NO_OP_SETTER;
        DbTelemetryContext ctx = DbTelemetryContext.current();
        if (ctx == null || ctx.otelProvider() == null) {
            // un-instrumented fast path: one ThreadLocal read, zero telemetry overhead
            return runExecuteQuery(con, QUERY, setter, mapper, null);
        }
        QueryMetadata meta = QueryMetadata.resolve(QUERY, false);
        long startNanos = System.nanoTime();
        String errorSqlState = null;
        try (DbSpan span = ctx.otelProvider().startDbSpan(meta.spanName(), "postgresql", ctx.dbNamespace(),
                meta.operationName(), meta.collectionName(), meta.querySummary(), ctx.poolName(), false)) {
            try {
                return runExecuteQuery(con, QUERY, setter, mapper, span);
            } catch (StorageQueryException | RuntimeException | Error e) {
                span.recordError(null, e);
                errorSqlState = e.getClass().getSimpleName();
                throw e;
            }
        } catch (SQLException e) {
            // the span was already marked as failed by runExecuteQuery; here we only remember the state
            // for the duration histogram's error label
            errorSqlState = e.getSQLState() != null ? e.getSQLState() : e.getClass().getSimpleName();
            throw e;
        } finally {
            ctx.otelProvider().recordDbOperationDuration("postgresql", ctx.dbNamespace(), meta.operationName(),
                    meta.collectionName(), meta.querySummary(), ctx.poolName(), errorSqlState,
                    (System.nanoTime() - startNanos) / 1_000_000_000.0);
        }
    }

    static void executeBatch(Connection connection, String QUERY, List<PreparedStatementValueSetter> setters)
            throws SQLException, StorageQueryException {
        if(setters == null || setters.isEmpty()) {
            return;
        }
        DbTelemetryContext ctx = DbTelemetryContext.current();
        if (ctx == null || ctx.otelProvider() == null) {
            // un-instrumented fast path: one ThreadLocal read, zero telemetry overhead
            runExecuteBatch(connection, QUERY, setters, null);
            return;
        }
        QueryMetadata meta = QueryMetadata.resolve(QUERY, true);
        long startNanos = System.nanoTime();
        String errorSqlState = null;
        try (DbSpan span = ctx.otelProvider().startDbSpan(meta.spanName(), "postgresql", ctx.dbNamespace(),
                meta.operationName(), meta.collectionName(), meta.querySummary(), ctx.poolName(), false)) {
            span.setAttribute("db.operation.batch.size", setters.size());
            try {
                runExecuteBatch(connection, QUERY, setters, span);
            } catch (RuntimeException | Error e) {
                span.recordError(null, e);
                errorSqlState = e.getClass().getSimpleName();
                throw e;
            }
        } catch (SQLException e) {
            // the span was already marked as failed by runExecuteBatch; here we only remember the state
            // for the duration histogram's error label
            errorSqlState = e.getSQLState() != null ? e.getSQLState() : e.getClass().getSimpleName();
            throw e;
        } finally {
            ctx.otelProvider().recordDbOperationDuration("postgresql", ctx.dbNamespace(), meta.operationName(),
                    meta.collectionName(), meta.querySummary(), ctx.poolName(), errorSqlState,
                    (System.nanoTime() - startNanos) / 1_000_000_000.0);
        }
    }

    static int update(Start start, String QUERY, PreparedStatementValueSetter setter)
            throws SQLException, StorageQueryException {
        try (Connection con = ConnectionPool.getConnection(start)) {
            // bind this storage's telemetry context so the Connection-level overload below emits its span
            // and duration sample tagged with this storage's namespace and pool; a no-op when telemetry is
            // unavailable
            try (DbTelemetryContext.Scope ignored = DbTelemetryContext.bind(start.getDbTelemetryContext())) {
                return update(con, QUERY, setter);
            }
        }
    }

    static int update(Connection con, String QUERY, PreparedStatementValueSetter setter) throws SQLException {
        DbTelemetryContext ctx = DbTelemetryContext.current();
        if (ctx == null || ctx.otelProvider() == null) {
            // un-instrumented fast path: one ThreadLocal read, zero telemetry overhead
            return runExecuteUpdate(con, QUERY, setter, null);
        }
        QueryMetadata meta = QueryMetadata.resolve(QUERY, false);
        long startNanos = System.nanoTime();
        String errorSqlState = null;
        try (DbSpan span = ctx.otelProvider().startDbSpan(meta.spanName(), "postgresql", ctx.dbNamespace(),
                meta.operationName(), meta.collectionName(), meta.querySummary(), ctx.poolName(), false)) {
            try {
                return runExecuteUpdate(con, QUERY, setter, span);
            } catch (RuntimeException | Error e) {
                span.recordError(null, e);
                errorSqlState = e.getClass().getSimpleName();
                throw e;
            }
        } catch (SQLException e) {
            // the span was already marked as failed by runExecuteUpdate; here we only remember the state
            // for the duration histogram's error label
            errorSqlState = e.getSQLState() != null ? e.getSQLState() : e.getClass().getSimpleName();
            throw e;
        } finally {
            ctx.otelProvider().recordDbOperationDuration("postgresql", ctx.dbNamespace(), meta.operationName(),
                    meta.collectionName(), meta.querySummary(), ctx.poolName(), errorSqlState,
                    (System.nanoTime() - startNanos) / 1_000_000_000.0);
        }
    }

    static <T> T update(Start start, String QUERY, PreparedStatementValueSetter setter, ResultSetValueExtractor<T> mapper)
            throws SQLException, StorageQueryException {
        try (Connection con = ConnectionPool.getConnection(start)) {
            // bind this storage's telemetry context, then reuse the instrumented query path: the
            // executeQuery/mapper.extract sequence below is identical to this method's old body
            try (DbTelemetryContext.Scope ignored = DbTelemetryContext.bind(start.getDbTelemetryContext())) {
                return execute(con, QUERY, setter, mapper);
            }
        }
    }

    /**
     * The raw JDBC body of one query: prepare, set values, execute, extract. When {@code span} is
     * non-null a driver failure is also recorded against it before the schema-mismatch hint is applied.
     */
    private static <T> T runExecuteQuery(Connection con, String QUERY, PreparedStatementValueSetter setter,
                                         ResultSetValueExtractor<T> mapper, DbSpan span)
            throws SQLException, StorageQueryException {
        try (PreparedStatement pst = con.prepareStatement(QUERY)) {
            setter.setValues(pst);
            try (ResultSet result = pst.executeQuery()) {
                return mapper.extract(result);
            }
        } catch (SQLException e) {
            if (span != null) {
                span.recordError(e.getSQLState(), e);
            }
            throw withSchemaMismatchHint(e);
        }
    }

    /**
     * The raw JDBC body of one update: prepare, set values, executeUpdate. When {@code span} is non-null a
     * driver failure is also recorded against it before the schema-mismatch hint is applied.
     */
    private static int runExecuteUpdate(Connection con, String QUERY, PreparedStatementValueSetter setter, DbSpan span)
            throws SQLException {
        try (PreparedStatement pst = con.prepareStatement(QUERY)) {
            setter.setValues(pst);
            return pst.executeUpdate();
        } catch (SQLException e) {
            if (span != null) {
                span.recordError(e.getSQLState(), e);
            }
            throw withSchemaMismatchHint(e);
        }
    }

    /**
     * The raw JDBC body of one batch: prepare, add every setter as a batch row, flushing to the server
     * every 100 rows and flushing the trailing remainder at the end. When {@code span} is non-null a
     * driver failure is also recorded against it before the schema-mismatch hint is applied.
     */
    private static void runExecuteBatch(Connection connection, String QUERY, List<PreparedStatementValueSetter> setters,
                                        DbSpan span) throws SQLException {
        try (PreparedStatement pst = connection.prepareStatement(QUERY)) {
            int counter = 0;
            for(PreparedStatementValueSetter setter: setters) {
                setter.setValues(pst);
                pst.addBatch();
                counter++;

                if(counter % 100 == 0) {
                    pst.executeBatch();
                }
            }
            // the loop above already flushed on a full multiple of 100 rows, so the trailing flush must
            // only run when rows are left over — calling it unconditionally sent the server an empty batch
            // after every exactly-multiple-of-100 import chunk
            if (counter % 100 != 0) {
                pst.executeBatch(); // flush any remaining rows
            }
        } catch (SQLException e) {
            if (span != null) {
                span.recordError(e.getSQLState(), e);
            }
            throw withSchemaMismatchHint(e);
        }
    }

    /**
     * PostgreSQL SQLSTATEs for "column does not exist" / "relation does not exist". When one of these comes out
     * of a query, the schema is missing something this plugin version expects - i.e. a release's manual
     * "### Migration" step was not applied (see {@link SchemaVerifier}). The raw driver message ("column
     * sess.prev_refresh_token_hash_2 does not exist") ends up in API responses where it is cryptic, so it is
     * wrapped with a hint pointing the operator at the core logs, which carry the full startup report.
     */
    static SQLException withSchemaMismatchHint(SQLException e) {
        String state = e.getSQLState();
        if ("42703".equals(state) || "42P01".equals(state)) {
            return new SQLException("Schema mismatch: the database is missing a table or column required by "
                    + "this version of SuperTokens. Check the core error logs and the \"### Migration\" "
                    + "sections of the CHANGELOG for the SQL to run. (" + e.getMessage() + ")", state, e);
        }
        return e;
    }

}
