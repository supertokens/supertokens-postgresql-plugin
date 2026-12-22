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

import ch.qos.logback.classic.Logger;
import com.google.gson.JsonObject;
import io.supertokens.ProcessState;
import io.supertokens.featureflag.EE_FEATURES;
import io.supertokens.featureflag.FeatureFlagTestContent;
import io.supertokens.multitenancy.Multitenancy;
import io.supertokens.pluginInterface.LOG_LEVEL;
import io.supertokens.pluginInterface.multitenancy.EmailPasswordConfig;
import io.supertokens.pluginInterface.multitenancy.PasswordlessConfig;
import io.supertokens.pluginInterface.multitenancy.TenantConfig;
import io.supertokens.pluginInterface.multitenancy.TenantIdentifier;
import io.supertokens.pluginInterface.multitenancy.ThirdPartyConfig;
import io.supertokens.pluginInterface.opentelemetry.OtelProvider;
import io.supertokens.storage.postgresql.HikariLoggingAppender;
import io.supertokens.storage.postgresql.Start;
import io.supertokens.storage.postgresql.config.Config;
import io.supertokens.storageLayer.StorageLayer;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestRule;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.Assert.*;

/**
 * At DEBUG, Hikari writes three pool stats lines per connection pool every 30 seconds, which with many tenants is most
 * of what a core logs. Its level is postgresql_hikari_log_level (INFO by default), apart from the core's log_level.
 */
public class HikariLogLevelTest {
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

    @Test
    public void hikariLogsAtInfoByDefaultWhenTheCoreLogsAtDebug() throws Exception {
        Utils.setValueInConfig("log_level", "DEBUG");
        TestingProcessManager.TestingProcess process = TestingProcessManager.start(new String[]{"../"});
        try {
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STARTED));

            // the core and the plugin still log at DEBUG
            assertTrue(((Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME)).isDebugEnabled());
            Start start = (Start) StorageLayer.getStorage(process.getProcess());
            assertTrue(Config.getLogLevels(start).contains(LOG_LEVEL.DEBUG));

            assertEquals(List.of("INFO info"), whatHikariSendsToOtel());
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    @Test
    public void hikariLogsAtDebugWhenConfiguredTo() throws Exception {
        Utils.setValueInConfig("log_level", "DEBUG");
        Utils.setValueInConfig("postgresql_hikari_log_level", "\"debug\"");
        TestingProcessManager.TestingProcess process = TestingProcessManager.start(new String[]{"../"});
        try {
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STARTED));
            assertEquals(List.of("DEBUG debug", "INFO info"), whatHikariSendsToOtel());
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    @Test
    public void hikariNeverLogsMoreThanTheCore() throws Exception {
        Utils.setValueInConfig("log_level", "WARN");
        Utils.setValueInConfig("postgresql_hikari_log_level", "DEBUG");
        TestingProcessManager.TestingProcess process = TestingProcessManager.start(new String[]{"../"});
        try {
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STARTED));
            assertEquals(List.of(), whatHikariSendsToOtel());
            assertTrue(hikariLogger().isWarnEnabled());
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    // To check a tenant config, the core builds a storage that it then throws away, with an empty set of log levels.
    // That storage must not change Hikari's logger, which belongs to the whole process: updating a tenant without
    // changing its core config reloads no storage, so nothing would set the level back.
    @Test
    public void checkingATenantConfigDoesNotChangeHikarisLevel() throws Exception {
        Utils.setValueInConfig("log_level", "DEBUG");
        TestingProcessManager.TestingProcess process = TestingProcessManager.start(new String[]{"../"}, false);
        FeatureFlagTestContent.getInstance(process.getProcess())
                .setKeyValue(FeatureFlagTestContent.ENABLED_FEATURES, new EE_FEATURES[]{EE_FEATURES.MULTI_TENANCY});
        process.startProcess();
        try {
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STARTED));

            JsonObject coreConfig = new JsonObject();
            StorageLayer.getBaseStorage(process.getProcess()).modifyConfigToAddANewUserPoolForTesting(coreConfig, 1);
            TenantConfig tenant = new TenantConfig(new TenantIdentifier(null, null, "t1"),
                    new EmailPasswordConfig(true), new ThirdPartyConfig(true, null), new PasswordlessConfig(true),
                    null, null, coreConfig);
            Multitenancy.addNewOrUpdateAppOrTenant(process.getProcess(), tenant, false);
            assertEquals(List.of("INFO info"), whatHikariSendsToOtel());

            // the same config again: it is checked, but no storage is reloaded
            Multitenancy.addNewOrUpdateAppOrTenant(process.getProcess(), tenant, false);
            assertEquals(ch.qos.logback.classic.Level.INFO, hikariLogger().getLevel());
            assertEquals(List.of("INFO info"), whatHikariSendsToOtel());
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    @Test
    public void anInvalidHikariLogLevelIsRefused() throws Exception {
        Utils.setValueInConfig("postgresql_hikari_log_level", "verbose");
        TestingProcessManager.TestingProcess process = TestingProcessManager.start(new String[]{"../"});
        try {
            ProcessState.EventAndException e = process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.INIT_FAILURE);
            assertNotNull(e);
            assertEquals("Invalid postgresql_hikari_log_level value: 'verbose'. Must be one of: DEBUG, INFO, WARN, "
                    + "ERROR, NONE", e.exception.getCause().getMessage());
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    // Logs a DEBUG and an INFO line through Hikari's logger and returns what reached OTel, as "LEVEL message".
    private static List<String> whatHikariSendsToOtel() {
        List<String> sent = recordOtelLogEvents();
        String marker = UUID.randomUUID().toString();
        hikariLogger().debug("debug " + marker);
        hikariLogger().info("info " + marker);
        return sent.stream().filter(line -> line.contains(marker)).map(line -> line.replace(" " + marker, ""))
                .toList();
    }

    private static Logger hikariLogger() {
        return (Logger) LoggerFactory.getLogger("com.zaxxer.hikari");
    }

    private static HikariLoggingAppender hikariAppender() {
        HikariLoggingAppender appender = (HikariLoggingAppender) hikariLogger().getAppender(
                "io.supertokens.storage.postgresql.HikariLoggingAppender");
        assertNotNull(appender);
        return appender;
    }

    // Replaces the appender's OTel provider with one that records "LEVEL message" for each log event it gets.
    private static List<String> recordOtelLogEvents() {
        List<String> sent = new CopyOnWriteArrayList<>();
        hikariAppender().setOtelProvider(new OtelProvider() {
            @Override
            public void createLogEvent(TenantIdentifier tenantIdentifier, String logMessage, String logLevel) {
                sent.add(logLevel + " " + logMessage);
            }

            @Override
            public void createLogEvent(TenantIdentifier tenantIdentifier, String logMessage, String logLevel,
                                       Map<String, String> additionalAttributes) {
                sent.add(logLevel + " " + logMessage);
            }
        });
        return sent;
    }
}
