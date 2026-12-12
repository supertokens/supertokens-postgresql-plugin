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

import io.supertokens.pluginInterface.opentelemetry.OtelProvider;

/**
 * The immutable telemetry parameters a single database query runs with: the {@link OtelProvider} to emit
 * spans and metrics through, the database namespace ({@code <database>.<schema>}) and the low-cardinality
 * pool name everything is tagged with.
 *
 * <p>The {@code Connection}-level {@link QueryExecutorTemplate} overloads read the current thread's context
 * (see {@link #current()}) so that instrumentation reaches them without changing any of their signatures:
 * the {@code Start}-level overloads and {@code startTransactionHelper} bind the storage's context around the
 * work (see {@link #bind(DbTelemetryContext)}), and when a storage has no {@code OtelProvider} the bind is a
 * no-op that costs one null check, so the un-instrumented path stays exactly that.
 *
 * <p>Scoping is a plain {@link ThreadLocal}, which is why every {@link Scope} must be closed: the core runs
 * queries on pooled worker threads (e.g. Tomcat's), and a context left bound after a request would leak this
 * storage's telemetry tags into whatever that thread runs next. {@link Scope#close()} therefore removes the
 * ThreadLocal entry entirely when the outermost scope pops, instead of merely overwriting it.
 */
final class DbTelemetryContext {

    private static final ThreadLocal<DbTelemetryContext> CURRENT = new ThreadLocal<>();

    /**
     * Shared scope handed out by {@link #bind(DbTelemetryContext)} when there is nothing to bind and nothing
     * to restore: telemetry is unavailable on this storage and the thread carried no outer context, so
     * binding costs zero allocation on the hot path.
     */
    private static final Scope NOOP_SCOPE = new Scope(null);

    private final OtelProvider otelProvider;
    private final String dbNamespace;
    private final String poolName;

    DbTelemetryContext(OtelProvider otelProvider, String dbNamespace, String poolName) {
        this.otelProvider = otelProvider;
        this.dbNamespace = dbNamespace;
        this.poolName = poolName;
    }

    OtelProvider otelProvider() {
        return otelProvider;
    }

    String dbNamespace() {
        return dbNamespace;
    }

    String poolName() {
        return poolName;
    }

    /**
     * A copy of this context tagged with a different pool name. Used by {@link BulkImportProxyStorage} to
     * suffix its pool name with {@code "-bulk-import"} so import queries are distinguishable from API
     * queries in every span and metric, without a second config lookup.
     */
    DbTelemetryContext withPoolName(String poolName) {
        return new DbTelemetryContext(this.otelProvider, this.dbNamespace, poolName);
    }

    /**
     * @return the context bound on the current thread, or null when none is bound (the un-instrumented fast
     * path for the {@code Connection}-level query overloads).
     */
    static DbTelemetryContext current() {
        return CURRENT.get();
    }

    /**
     * Binds {@code ctx} as this thread's current context until the returned {@link Scope} is closed,
     * restoring whatever context (possibly none) was bound before. A null {@code ctx} binds nothing: when
     * the thread also carried no outer context the shared {@link #NOOP_SCOPE} is returned without touching
     * the ThreadLocal at all.
     */
    static Scope bind(DbTelemetryContext ctx) {
        DbTelemetryContext prev = CURRENT.get();
        if (ctx == null) {
            if (prev == null) {
                return NOOP_SCOPE;
            }
            // an outer scope's context is already current: leave it untouched and let closing this scope
            // restore it (a no-op restore)
            return new Scope(prev);
        }
        CURRENT.set(ctx);
        return new Scope(prev);
    }

    /**
     * Restores the context saved at bind time on {@link #close()}; closing the outermost scope removes the
     * ThreadLocal entry entirely so nothing leaks into the next request the worker thread runs.
     */
    static final class Scope implements AutoCloseable {

        private final DbTelemetryContext prev;

        Scope(DbTelemetryContext prev) {
            this.prev = prev;
        }

        @Override
        public void close() {
            if (prev != null) {
                CURRENT.set(prev);
            } else {
                // restore the thread to its pristine state rather than leaving a stale entry behind
                CURRENT.remove();
            }
        }
    }
}
