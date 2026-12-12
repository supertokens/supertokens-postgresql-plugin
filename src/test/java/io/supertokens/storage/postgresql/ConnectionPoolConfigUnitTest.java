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

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.zaxxer.hikari.HikariConfig;
import io.supertokens.pluginInterface.exceptions.InvalidConfigException;
import io.supertokens.storage.postgresql.config.PostgreSQLConfig;
import io.supertokens.storage.postgresql.utils.ConfigMapper;
import org.junit.Test;

import java.util.Map;
import java.util.Properties;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Inspects the {@link HikariConfig} that the package-private {@link ConnectionPool#newHikariConfig} builds:
 * the MySQL leftovers must be gone, the pgjdbc driver properties must be present with the config defaults,
 * and the pool must declare READ COMMITTED to Hikari instead of a session-level SET init SQL.
 *
 * <p>Pure unit test: no running core or database is needed, the config is built and validated directly.
 */
public class ConnectionPoolConfigUnitTest {

    private static PostgreSQLConfig validatedConfig(JsonObject overrides) throws InvalidConfigException {
        JsonObject json = new JsonObject();
        json.addProperty("postgresql_user", "root");
        if (overrides != null) {
            for (Map.Entry<String, JsonElement> e : overrides.entrySet()) {
                json.add(e.getKey(), e.getValue());
            }
        }
        PostgreSQLConfig config = ConfigMapper.mapConfig(json, PostgreSQLConfig.class);
        config.validateAndNormalise();
        return config;
    }

    private static HikariConfig build(PostgreSQLConfig userConfig) {
        return ConnectionPool.newHikariConfig(userConfig, userConfig.getMetricPoolName());
    }

    private static Properties props(HikariConfig config) {
        return config.getDataSourceProperties();
    }

    @Test
    public void testIgnoredMySqlPropertiesAreRemoved() throws Exception {
        HikariConfig config = build(validatedConfig(null));

        Properties props = props(config);
        assertFalse("cachePrepStmts is a MySQL/ConnectorJ property and must not be set",
                props.containsKey("cachePrepStmts"));
        assertFalse("prepStmtCacheSize is a MySQL/ConnectorJ property and must not be set",
                props.containsKey("prepStmtCacheSize"));
        assertFalse("prepStmtCacheSqlLimit is a MySQL/ConnectorJ property and must not be set",
                props.containsKey("prepStmtCacheSqlLimit"));

        // the old connection-init SQL mutated session state on every new connection (unsafe behind
        // PgBouncer transaction pooling); the pool default is declared via setTransactionIsolation instead
        assertNull("connectionInitSql must not be set (was a session-level SET)",
                config.getConnectionInitSql());
        assertEquals("TRANSACTION_READ_COMMITTED", config.getTransactionIsolation());
    }

    @Test
    public void testDefaultPgJdbcPropertiesAndNoPublicKeyRetrieval() throws Exception {
        PostgreSQLConfig userConfig = validatedConfig(null);
        HikariConfig config = build(userConfig);

        assertFalse("jdbcUrl must not contain the MySQL-only allowPublicKeyRetrieval flag",
                config.getJdbcUrl().contains("allowPublicKeyRetrieval"));

        Properties props = props(config);
        assertEquals("true", props.getProperty("tcpKeepAlive"));
        assertEquals("10", props.getProperty("connectTimeout"));
        assertEquals("60", props.getProperty("socketTimeout"));
        assertEquals("1", props.getProperty("prepareThreshold"));
        assertEquals("512", props.getProperty("preparedStatementCacheQueries"));
        assertEquals("10", props.getProperty("preparedStatementCacheSizeMiB"));
        assertEquals("true", props.getProperty("reWriteBatchedInserts"));
        assertEquals("supertokens-core", props.getProperty("ApplicationName"));

        // statement_timeout defaults to 0 (server default), so no options property
        assertFalse(props.containsKey("options"));
    }

    @Test
    public void testHikariLifecycleDefaults() throws Exception {
        HikariConfig config = build(validatedConfig(null));

        assertEquals(5000, config.getConnectionTimeout());
        assertEquals(1800000, config.getMaxLifetime());
        assertEquals(120000, config.getKeepaliveTime());
        assertEquals(0, config.getLeakDetectionThreshold());
        assertFalse(config.isRegisterMbeans());
    }

    @Test
    public void testStatementTimeoutAppliedViaOptionsWhenPositive() throws Exception {
        JsonObject overrides = new JsonObject();
        overrides.addProperty("postgresql_statement_timeout_ms", 5000);
        HikariConfig config = build(validatedConfig(overrides));

        assertEquals("-c statement_timeout=5000", props(config).getProperty("options"));
    }

    @Test
    public void testStatementTimeoutSkippedWhenUriAttributesAlreadyDefineOptions() throws Exception {
        JsonObject overrides = new JsonObject();
        overrides.addProperty("postgresql_statement_timeout_ms", 5000);
        overrides.addProperty("postgresql_connection_attributes",
                "options=-c statement_timeout=9999&application_name=other");
        HikariConfig config = build(validatedConfig(overrides));

        // the URI attributes override dataSourceProperties in pgjdbc, so Hikari must not add a
        // conflicting "options" property
        assertFalse(props(config).containsKey("options"));
    }

    @Test
    public void testOverridesFromConfigReachTheDriver() throws Exception {
        JsonObject overrides = new JsonObject();
        overrides.addProperty("postgresql_prepare_threshold", 0);
        overrides.addProperty("postgresql_prepared_statement_cache_queries", 64);
        overrides.addProperty("postgresql_prepared_statement_cache_size_mib", 5);
        overrides.addProperty("postgresql_rewrite_batched_inserts", false);
        overrides.addProperty("postgresql_application_name", "supertokens-staging");
        overrides.addProperty("postgresql_register_jmx_mbeans", true);
        HikariConfig config = build(validatedConfig(overrides));

        Properties props = props(config);
        assertEquals("0", props.getProperty("prepareThreshold"));
        assertEquals("64", props.getProperty("preparedStatementCacheQueries"));
        assertEquals("5", props.getProperty("preparedStatementCacheSizeMiB"));
        assertEquals("false", props.getProperty("reWriteBatchedInserts"));
        assertEquals("supertokens-staging", props.getProperty("ApplicationName"));
        assertTrue(config.isRegisterMbeans());
    }

    @Test
    public void testPoolNameIsPassedThrough() throws Exception {
        PostgreSQLConfig userConfig = validatedConfig(null);
        HikariConfig config = ConnectionPool.newHikariConfig(userConfig, "pg:supertokens.public:abc12345");
        assertEquals("pg:supertokens.public:abc12345", config.getPoolName());
    }
}
