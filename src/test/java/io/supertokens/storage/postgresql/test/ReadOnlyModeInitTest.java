/*
 *    Copyright (c) 2026, VRAI Labs and/or its affiliates. All rights reserved.
 *
 *    This software is licensed under the Apache License, Version 2.0 (the
 *    "License") as published by the Apache Software Foundation.
 *
 *    You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 *    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 *    License for the specific language governing permissions and limitations
 *    under the License.
 *
 */

package io.supertokens.storage.postgresql.test;

import io.supertokens.Main;
import io.supertokens.cliOptions.CLIOptions;
import io.supertokens.config.Config;
import io.supertokens.pluginInterface.KeyValueInfo;
import io.supertokens.pluginInterface.StorageInitMode;
import io.supertokens.pluginInterface.exceptions.DbInitException;
import io.supertokens.pluginInterface.exceptions.StorageQueryException;
import io.supertokens.pluginInterface.multitenancy.TenantIdentifier;
import io.supertokens.storage.postgresql.Start;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestRule;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * {@code initStorage} with {@link StorageInitMode#READ_ONLY} on the PostgreSQL storage: it creates the connection
 * pool and nothing else, so a core can start on a database that refuses every write (a read-only replica, or a
 * database with {@code default_transaction_read_only}), and the connections it opens refuse writes themselves.
 */
public class ReadOnlyModeInitTest {

    private static final String ADMIN_DATABASE = "postgres";
    private static final String ENTRY = "read-only-init-test";

    @Rule
    public TestRule watchman = Utils.getOnFailure();

    @Rule
    public TestRule retryFlaky = Utils.retryFlakyTest();

    @Before
    public void beforeEach() throws Exception {
        Utils.reset();
    }

    @AfterClass
    public static void afterTesting() throws Exception {
        Utils.afterTesting();
    }

    @Test
    public void readOnlyInitCreatesThePoolAndNothingElseOnADatabaseThatRefusesWrites() throws Exception {
        // The schema has to exist before a read-only initialisation, so the first one on this database is a
        // read-write one.
        Start readWrite = newConfiguredStorage();
        readWrite.initStorage(false, new ArrayList<>(), StorageInitMode.READ_WRITE);
        readWrite.verifySchema(true);
        readWrite.close();

        setDefaultTransactionReadOnly(true);
        try {
            Start readOnly = newConfiguredStorage();
            readOnly.initStorage(false, new ArrayList<>(), StorageInitMode.READ_ONLY);
            readOnly.verifySchema(true);
            assertNull(readOnly.getKeyValue(TenantIdentifier.BASE_TENANT, ENTRY));
            readOnly.close();

            // The core closes the base storage and initialises it a second time with all its tenants. That second
            // initialisation runs the tenant registration in read-write mode, so it has to stay read-only too.
            readOnly.initStorage(false, new ArrayList<>(List.of(TenantIdentifier.BASE_TENANT)),
                    StorageInitMode.READ_ONLY);
            assertNull(readOnly.getKeyValue(TenantIdentifier.BASE_TENANT, ENTRY));
            readOnly.close();
        } finally {
            setDefaultTransactionReadOnly(false);
        }
    }

    @Test
    public void connectionsOpenedInReadOnlyModeRefuseWritesOnADatabaseThatAcceptsThem() throws Exception {
        // As when a core in read-only mode is pointed at a primary by mistake: nothing at the database stops a
        // write then, so the storage has to.
        Start storage = newConfiguredStorage();
        storage.initStorage(false, new ArrayList<>(), StorageInitMode.READ_ONLY);
        assertNull(storage.getKeyValue(TenantIdentifier.BASE_TENANT, ENTRY));
        assertWriteIsRefused(storage);
        // A statement of a core in read-only mode does not wait a minute for a database that hangs: the core
        // answers the request with a retry, and the thread and the connection are free for the next one.
        assertEquals(10_000, networkTimeoutMillisOf(storage));

        // A pool that is opened after the core closed the storage (it does that with the base storage, to
        // initialise it once more with all its tenants) is read-only as well.
        storage.close();
        storage.initStorage(false, new ArrayList<>(List.of(TenantIdentifier.BASE_TENANT)),
                StorageInitMode.READ_ONLY);
        assertWriteIsRefused(storage);
        assertEquals(10_000, networkTimeoutMillisOf(storage));
        storage.close();

        // A storage is as read-only as its latest initialisation asked: initialised as read-write, it writes, and
        // waits as long as before. The base tenant comes with the initialisation, as when the core loads its
        // storage layer.
        storage.initStorage(false, new ArrayList<>(List.of(TenantIdentifier.BASE_TENANT)),
                StorageInitMode.READ_WRITE);
        KeyValueInfo value = new KeyValueInfo("value", 1L);
        storage.setKeyValue(TenantIdentifier.BASE_TENANT, ENTRY, value);
        assertEquals("value", storage.getKeyValue(TenantIdentifier.BASE_TENANT, ENTRY).value);
        assertEquals(60_000, networkTimeoutMillisOf(storage));
        storage.close();
    }

    @Test
    public void readWriteInitIsUnchangedAndFailsOnADatabaseThatRefusesWrites() throws Exception {
        setDefaultTransactionReadOnly(true);
        try {
            // Control for the first test: the read-write initialisation does run its schema statements, and on this
            // database they fail. The second call covers the two-argument method, which asks for READ_WRITE.
            Start withMode = newConfiguredStorage();
            assertThrows(DbInitException.class,
                    () -> withMode.initStorage(false, new ArrayList<>(), StorageInitMode.READ_WRITE));
            Start twoArguments = newConfiguredStorage();
            assertThrows(DbInitException.class, () -> twoArguments.initStorage(false, new ArrayList<>()));
        } finally {
            setDefaultTransactionReadOnly(false);
        }
    }

    // How long a connection of the storage's pool waits for an answer from the database, in milliseconds. It is a
    // setting of the driver (socketTimeout), which applies it as the network timeout of the connection.
    private static int networkTimeoutMillisOf(Start storage) throws Exception {
        return storage.startTransaction(con -> ((Connection) con.getConnection()).getNetworkTimeout());
    }

    private static void assertWriteIsRefused(Start storage) throws Exception {
        KeyValueInfo value = new KeyValueInfo("value", 1L);
        StorageQueryException e = assertThrows(StorageQueryException.class,
                () -> storage.setKeyValue(TenantIdentifier.BASE_TENANT, ENTRY, value));
        assertTrue(messagesOf(e), messagesOf(e).contains("read-only transaction"));
        assertNull(storage.getKeyValue(TenantIdentifier.BASE_TENANT, ENTRY));
    }

    // What the exception says, and what every exception it wraps says.
    private static String messagesOf(Throwable t) {
        StringBuilder messages = new StringBuilder();
        for (; t != null; t = t.getCause()) {
            messages.append(t.getMessage()).append(' ');
        }
        return messages.toString();
    }

    private static Start newConfiguredStorage() throws Exception {
        Main main = new Main();
        CLIOptions.load(main, new String[]{"../"});
        Config.loadBaseConfig(main);
        Start storage = new Start();
        storage.constructor("read-only-init-" + System.nanoTime(), true, true);
        storage.loadConfig(Config.getBaseConfigAsJsonObject(main),
                Config.getBaseConfig(main).getLogLevels(main), TenantIdentifier.BASE_TENANT);
        return storage;
    }

    // Applies to sessions that connect from now on, so pools created after this call are affected and the ones
    // that are already open are not.
    private static void setDefaultTransactionReadOnly(boolean readOnly) throws Exception {
        String url = String.format("jdbc:postgresql://%s:%s/%s", DatabaseTestHelper.getHost(),
                DatabaseTestHelper.getPort(), ADMIN_DATABASE);
        try (Connection con = DriverManager.getConnection(url, DatabaseTestHelper.getUser(),
                DatabaseTestHelper.getPassword()); Statement stmt = con.createStatement()) {
            stmt.execute("ALTER DATABASE " + DatabaseTestHelper.getCurrentTestDatabase()
                    + " SET default_transaction_read_only = " + (readOnly ? "on" : "off"));
        }
    }
}
