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
 *
 */

package io.supertokens.storage.postgresql.test;

import io.supertokens.ProcessState;
import io.supertokens.pluginInterface.STORAGE_TYPE;
import io.supertokens.pluginInterface.exceptions.StorageQueryException;
import io.supertokens.pluginInterface.multitenancy.TenantIdentifier;
import io.supertokens.pluginInterface.saml.SAMLRelayStateInfo;
import io.supertokens.storage.postgresql.ConnectionPool;
import io.supertokens.storage.postgresql.Start;
import io.supertokens.storage.postgresql.config.Config;
import io.supertokens.storage.postgresql.queries.GeneralQueries;
import io.supertokens.storageLayer.StorageLayer;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestRule;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * saml_relay_state.state is nullable: a SAML login started without a state stores NULL there.
 * migration-scripts/v9.3.0.sql created the column as NOT NULL, so on a database set up with that
 * script such a login failed to store its relay state. Startup must drop that constraint.
 */
public class SAMLRelayStateNullableStateTest {

    private static final long RELAY_STATE_VALIDITY = 60_000;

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
    public void startupMakesStateNullableOnADatabaseSetUpWithTheMigrationScript() throws Exception {
        String[] args = {"../"};

        TestingProcessManager.TestingProcess process = TestingProcessManager.start(args);
        assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STARTED));

        if (StorageLayer.getStorage(process.getProcess()).getType() != STORAGE_TYPE.SQL) {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
            return;
        }

        Start storage = (Start) StorageLayer.getStorage(process.getProcess());
        String table = Config.getConfig(storage).getSAMLRelayStateTable();
        TenantIdentifier tenant = new TenantIdentifier(null, null, null);

        // A fresh install creates the column as nullable.
        assertFalse(isStateNotNull(storage, table));

        try {
            // The column as migration-scripts/v9.3.0.sql created it.
            executeUpdate(storage, "ALTER TABLE " + table + " ALTER COLUMN state SET NOT NULL");
            assertTrue(isStateNotNull(storage, table));

            try {
                storage.saveRelayStateInfo(tenant, relayStateWithoutState("relay-state-before"),
                        RELAY_STATE_VALIDITY);
                fail("a NOT NULL state column should reject a relay state without a state");
            } catch (StorageQueryException expected) {
            }

            Connection con = ConnectionPool.getConnection(storage);
            try {
                GeneralQueries.createTablesIfNotExists(storage, con);
            } finally {
                con.close();
            }

            assertFalse(isStateNotNull(storage, table));

            storage.saveRelayStateInfo(tenant, relayStateWithoutState("relay-state-after"), RELAY_STATE_VALIDITY);
            SAMLRelayStateInfo stored = storage.getRelayStateInfoAndRemove(tenant, "relay-state-after");
            assertNotNull(stored);
            assertNull(stored.state);
            assertEquals("client-id", stored.clientId);
            assertEquals("http://localhost:3000/auth/callback", stored.redirectURI);
        } finally {
            // Leave the shared test database as a fresh install has it, even if an assertion failed.
            executeUpdate(storage, "ALTER TABLE " + table + " ALTER COLUMN state DROP NOT NULL");
        }

        process.kill();
        assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
    }

    private static SAMLRelayStateInfo relayStateWithoutState(String relayState) {
        return new SAMLRelayStateInfo(relayState, "client-id", null, "http://localhost:3000/auth/callback",
                "request-id", "http://localhost:3567/acs");
    }

    private static boolean isStateNotNull(Start storage, String table) throws Exception {
        Connection con = ConnectionPool.getConnection(storage);
        try (PreparedStatement pst = con.prepareStatement("SELECT a.attnotnull FROM pg_attribute a"
                + " WHERE a.attrelid = ?::regclass AND a.attname = 'state' AND NOT a.attisdropped")) {
            pst.setString(1, table);
            try (ResultSet rs = pst.executeQuery()) {
                assertTrue(rs.next());
                return rs.getBoolean("attnotnull");
            }
        } finally {
            con.close();
        }
    }

    private static void executeUpdate(Start storage, String sql) throws Exception {
        Connection con = ConnectionPool.getConnection(storage);
        try (Statement stmt = con.createStatement()) {
            con.setAutoCommit(true);
            stmt.executeUpdate(sql);
        } finally {
            con.close();
        }
    }
}
