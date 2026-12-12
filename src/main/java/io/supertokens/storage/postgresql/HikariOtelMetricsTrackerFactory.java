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
import com.zaxxer.hikari.metrics.MetricsTrackerFactory;
import com.zaxxer.hikari.metrics.PoolStats;
import io.supertokens.pluginInterface.opentelemetry.ConnectionPoolMetricsRecorder;
import io.supertokens.pluginInterface.opentelemetry.ConnectionPoolMetricsSupplier;
import io.supertokens.pluginInterface.opentelemetry.OtelProvider;

/**
 * Bridges HikariCP's own metrics hooks onto the core's {@link OtelProvider}: on pool start it registers the
 * pool's {@code db.client.connection.*} gauges (polled from Hikari's {@link PoolStats} snapshot), and the
 * returned tracker forwards Hikari's timing/timeout events (connection created / acquired / used / timed
 * out) to the per-pool recorder. The recorder's {@link ConnectionPoolMetricsRecorder#close()} — which
 * Hikari calls on pool shutdown — unregisters the gauges again.
 *
 * <p>One instance is set per pool via {@code HikariConfig.setMetricsTrackerFactory}; this must NOT be done
 * when an external agent ({@code OtelProvider.isExternalAgentActive()}) already instruments the pool, which
 * is why the wiring lives in the pool-initialisation code and not here.
 */
class HikariOtelMetricsTrackerFactory implements MetricsTrackerFactory {

    private final OtelProvider otelProvider;

    HikariOtelMetricsTrackerFactory(OtelProvider otelProvider) {
        this.otelProvider = otelProvider;
    }

    @Override
    public IMetricsTracker create(String poolName, PoolStats poolStats) {
        ConnectionPoolMetricsRecorder recorder = otelProvider.registerConnectionPoolMetrics(poolName,
                new ConnectionPoolMetricsSupplier() {
                    @Override
                    public int getActiveConnections() {
                        return poolStats.getActiveConnections();
                    }

                    @Override
                    public int getIdleConnections() {
                        return poolStats.getIdleConnections();
                    }

                    @Override
                    public int getTotalConnections() {
                        return poolStats.getTotalConnections();
                    }

                    @Override
                    public int getPendingThreads() {
                        return poolStats.getPendingThreads();
                    }

                    @Override
                    public int getMaxConnections() {
                        return poolStats.getMaxConnections();
                    }

                    @Override
                    public int getMinConnections() {
                        return poolStats.getMinConnections();
                    }
                });
        return new IMetricsTracker() {
            @Override
            public void recordConnectionCreatedMillis(long connectionCreatedMillis) {
                recorder.recordConnectionCreatedMillis(connectionCreatedMillis);
            }

            @Override
            public void recordConnectionAcquiredNanos(long elapsedAcquiredNanos) {
                recorder.recordConnectionAcquiredNanos(elapsedAcquiredNanos);
            }

            @Override
            public void recordConnectionUsageMillis(long elapsedBorrowedMillis) {
                recorder.recordConnectionUsageMillis(elapsedBorrowedMillis);
            }

            @Override
            public void recordConnectionTimeout() {
                recorder.recordConnectionTimeout();
            }

            @Override
            public void close() {
                recorder.close();
            }
        };
    }
}
