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

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import io.supertokens.pluginInterface.exceptions.InvalidConfigException;
import io.supertokens.storage.postgresql.Start;
import io.supertokens.storage.postgresql.config.PostgreSQLConfig;
import io.supertokens.storage.postgresql.utils.ConfigMapper;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestRule;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Pure unit tests (no running core or database) for:
 * <ul>
 *   <li>the defaults of the 13 new HikariCP / pgjdbc config fields,</li>
 *   <li>their validation bounds in {@code validateAndNormalise()},</li>
 *   <li>{@code Start.PROTECTED_DB_CONFIG} covering them all (SaaS tenants must not override
 *       operator-managed pool/driver limits),</li>
 *   <li>the short, deterministic, secret-free {@code getMetricPoolName()} used as the Hikari
 *       pool name.</li>
 * </ul>
 */
public class PoolConfigAndTxOptimizationTest {

    @Rule
    public TestRule watchman = Utils.getOnFailure();

    private static final List<String> NEW_PROTECTED_CONFIG_KEYS = Arrays.asList(
            "postgresql_connection_timeout_ms",
            "postgresql_max_lifetime_ms",
            "postgresql_keepalive_time_ms",
            "postgresql_leak_detection_threshold_ms",
            "postgresql_connect_timeout_sec",
            "postgresql_socket_timeout_sec",
            "postgresql_statement_timeout_ms",
            "postgresql_prepare_threshold",
            "postgresql_prepared_statement_cache_queries",
            "postgresql_prepared_statement_cache_size_mib",
            "postgresql_rewrite_batched_inserts",
            "postgresql_application_name",
            "postgresql_register_jmx_mbeans");

    private static PostgreSQLConfig buildConfig(JsonObject overrides) throws InvalidConfigException {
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

    private static void assertInvalid(JsonObject overrides, String expectedMessage) throws Exception {
        try {
            buildConfig(overrides);
            fail("Expected InvalidConfigException with message: " + expectedMessage);
        } catch (InvalidConfigException e) {
            assertEquals(expectedMessage, e.getMessage());
        }
    }

    @Test
    public void testDefaultValuesOfNewPoolConfigFields() {
        PostgreSQLConfig config = new PostgreSQLConfig();

        assertEquals(5000L, config.getConnectionTimeoutMs());
        assertEquals(1800000L, config.getMaxLifetimeMs());
        assertEquals(120000L, config.getKeepaliveTimeMs());
        assertEquals(0L, config.getLeakDetectionThresholdMs());
        assertEquals(10, config.getConnectTimeoutSec());
        assertEquals(60, config.getSocketTimeoutSec());
        assertEquals(0, config.getStatementTimeoutMs());
        assertEquals(1, config.getPrepareThreshold());
        assertEquals(512, config.getPreparedStatementCacheQueries());
        assertEquals(10, config.getPreparedStatementCacheSizeMiB());
        assertTrue(config.isRewriteBatchedInserts());
        assertEquals("supertokens-core", config.getApplicationName());
        assertFalse(config.isRegisterJmxMbeans());
    }

    @Test
    public void testApplicationNameNormalization() throws Exception {
        assertEquals("supertokens-core", buildConfig(null).getApplicationName());

        JsonObject blank = new JsonObject();
        blank.addProperty("postgresql_application_name", "   ");
        assertEquals("supertokens-core", buildConfig(blank).getApplicationName());

        JsonObject trims = new JsonObject();
        trims.addProperty("postgresql_application_name", "  my-pool  ");
        assertEquals("my-pool", buildConfig(trims).getApplicationName());
    }

    @Test
    public void testValidationRejectsInvalidBounds() throws Exception {
        assertInvalid(prop("postgresql_connection_timeout_ms", 100),
                "'postgresql_connection_timeout_ms' must be >= 250");

        assertInvalid(prop("postgresql_max_lifetime_ms", 1000),
                "'postgresql_max_lifetime_ms' must be 0 or >= 30000");

        assertInvalid(prop("postgresql_max_lifetime_ms", -5),
                "'postgresql_max_lifetime_ms' must be 0 or >= 30000");

        // default max_lifetime is 1800000, so a keepalive >= max_lifetime must fail
        assertInvalid(prop("postgresql_keepalive_time_ms", 1800000),
                "'postgresql_keepalive_time_ms' must be less than 'postgresql_max_lifetime_ms'");

        assertInvalid(prop("postgresql_keepalive_time_ms", 1000),
                "'postgresql_keepalive_time_ms' must be 0 or >= 30000");

        assertInvalid(prop("postgresql_leak_detection_threshold_ms", 500),
                "'postgresql_leak_detection_threshold_ms' must be 0 or >= 2000");

        assertInvalid(prop("postgresql_prepare_threshold", -1),
                "'postgresql_prepare_threshold' must be >= 0");

        assertInvalid(prop("postgresql_connect_timeout_sec", -1),
                "'postgresql_connect_timeout_sec' must be >= 0");

        assertInvalid(prop("postgresql_socket_timeout_sec", -1),
                "'postgresql_socket_timeout_sec' must be >= 0");

        assertInvalid(prop("postgresql_statement_timeout_ms", -1),
                "'postgresql_statement_timeout_ms' must be >= 0");

        assertInvalid(prop("postgresql_prepared_statement_cache_queries", -1),
                "'postgresql_prepared_statement_cache_queries' must be >= 0");

        assertInvalid(prop("postgresql_prepared_statement_cache_size_mib", -1),
                "'postgresql_prepared_statement_cache_size_mib' must be >= 0");
    }

    @Test
    public void testValidationAcceptsValidBoundaries() throws Exception {
        JsonObject minima = new JsonObject();
        minima.addProperty("postgresql_connection_timeout_ms", 250);
        minima.addProperty("postgresql_max_lifetime_ms", 30000);
        minima.addProperty("postgresql_keepalive_time_ms", 0); // 0 disables keepalive
        minima.addProperty("postgresql_leak_detection_threshold_ms", 2000);
        minima.addProperty("postgresql_statement_timeout_ms", 0);
        minima.addProperty("postgresql_prepared_statement_cache_queries", 0);
        minima.addProperty("postgresql_prepared_statement_cache_size_mib", 0);
        buildConfig(minima);

        // 0 disables max lifetime, so keepalive just needs to be > 0
        JsonObject zeroMaxLifetime = new JsonObject();
        zeroMaxLifetime.addProperty("postgresql_max_lifetime_ms", 0);
        zeroMaxLifetime.addProperty("postgresql_keepalive_time_ms", 30000);
        buildConfig(zeroMaxLifetime);
    }

    @Test
    public void testProtectedDbConfigContainsAllNewPoolConfigKeys() throws Exception {
        Field field = Start.class.getDeclaredField("PROTECTED_DB_CONFIG");
        field.setAccessible(true);
        String[] protectedConfigs = (String[]) field.get(null);

        for (String key : NEW_PROTECTED_CONFIG_KEYS) {
            assertTrue("PROTECTED_DB_CONFIG must contain '" + key + "'",
                    Arrays.asList(protectedConfigs).contains(key));
        }

        // the pre-existing keys must remain protected as well
        for (String key : Arrays.asList("postgresql_connection_pool_size", "postgresql_connection_uri",
                "postgresql_host", "postgresql_port", "postgresql_user", "postgresql_password",
                "postgresql_database_name", "postgresql_table_schema", "postgresql_idle_connection_timeout",
                "postgresql_minimum_idle_connections", "postgresql_connection_attributes",
                "postgresql_connection_scheme", "postgresql_table_names_prefix")) {
            assertTrue("PROTECTED_DB_CONFIG must contain '" + key + "'",
                    Arrays.asList(protectedConfigs).contains(key));
        }
    }

    @Test
    public void testMetricPoolNameIsShortDeterministicAndSecretFree() throws Exception {
        JsonObject withPassword = new JsonObject();
        withPassword.addProperty("postgresql_user", "root");
        withPassword.addProperty("postgresql_password", "s3cr3t-Db-Passw0rd!");
        withPassword.addProperty("postgresql_connection_attributes", "sslmode=require&connect_timeout=3");
        PostgreSQLConfig config = ConfigMapper.mapConfig(withPassword, PostgreSQLConfig.class);
        config.validateAndNormalise();

        String poolName = config.getMetricPoolName();

        assertTrue("metric pool name must be short (got " + poolName.length() + " chars): " + poolName,
                poolName.length() <= 64);
        assertTrue("metric pool name must start with the pg- prefix: " + poolName, poolName.startsWith("pg-"));
        assertFalse("metric pool name must not contain ':' (disallowed by Hikari JMX): " + poolName,
                poolName.contains(":"));
        assertEquals("metric pool name must be deterministic", poolName, config.getMetricPoolName());
        assertFalse("metric pool name must never contain the password",
                poolName.contains("s3cr3t-Db-Passw0rd!"));
        assertFalse("metric pool name must never leak URI attributes", poolName.contains("sslmode"));
        assertFalse("metric pool name must never leak the username", poolName.contains("root"));
    }

    @Test
    public void testMetricPoolNameDistinctAcrossDistinctPools() throws Exception {
        JsonObject base = new JsonObject();
        base.addProperty("postgresql_user", "root");
        base.addProperty("postgresql_database_name", "supertokens");

        JsonObject otherDb = new JsonObject();
        otherDb.addProperty("postgresql_user", "root");
        otherDb.addProperty("postgresql_database_name", "supertokens_tenant");

        JsonObject otherPassword = new JsonObject();
        otherPassword.addProperty("postgresql_user", "root");
        otherPassword.addProperty("postgresql_password", "different-password");

        String baseName = buildConfig(base).getMetricPoolName();
        String otherDbName = buildConfig(otherDb).getMetricPoolName();
        String otherPasswordName = buildConfig(otherPassword).getMetricPoolName();

        assertNotEquals(baseName, otherDbName);
        assertNotEquals(baseName, otherPasswordName);
        assertEquals(baseName, buildConfig(base).getMetricPoolName()); // identical configs stay equal
    }

    private static JsonObject prop(String key, Number value) {
        JsonObject json = new JsonObject();
        json.addProperty(key, value);
        return json;
    }
}
