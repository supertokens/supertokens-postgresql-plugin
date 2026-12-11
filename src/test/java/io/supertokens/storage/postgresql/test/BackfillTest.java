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

import io.supertokens.Main;
import io.supertokens.ProcessState;
import io.supertokens.authRecipe.AuthRecipe;
import io.supertokens.emailpassword.EmailPassword;
import io.supertokens.featureflag.EE_FEATURES;
import io.supertokens.featureflag.FeatureFlagTestContent;
import io.supertokens.migration.MigrationModeTransition;
import io.supertokens.passwordless.Passwordless;
import io.supertokens.pluginInterface.MigrationMode;
import io.supertokens.pluginInterface.exceptions.InvalidConfigException;
import io.supertokens.pluginInterface.STORAGE_TYPE;
import io.supertokens.pluginInterface.Storage;
import io.supertokens.pluginInterface.authRecipe.AuthRecipeUserInfo;
import io.supertokens.pluginInterface.migration.MigrationBackfillStorage;
import io.supertokens.pluginInterface.multitenancy.AppIdentifier;
import io.supertokens.pluginInterface.multitenancy.TenantIdentifier;
import io.supertokens.storage.postgresql.Start;
import io.supertokens.storage.postgresql.config.Config;
import io.supertokens.storageLayer.StorageLayer;
import io.supertokens.thirdparty.ThirdParty;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestRule;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

import static org.junit.Assert.*;

public class BackfillTest {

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

    private TestingProcessManager.TestingProcess startProcess() throws Exception {
        String[] args = {"../"};
        TestingProcessManager.TestingProcess process = TestingProcessManager.start(args, false);
        FeatureFlagTestContent.getInstance(process.getProcess())
                .setKeyValue(FeatureFlagTestContent.ENABLED_FEATURES,
                        new EE_FEATURES[]{EE_FEATURES.ACCOUNT_LINKING, EE_FEATURES.MULTI_TENANCY});
        process.startProcess();
        assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STARTED));

        // Backfill sources from the legacy all_auth_recipe_users table. Switch to
        // DUAL_WRITE_READ_OLD so new signups populate both the legacy table (for
        // backfill to read) and the reservation tables (for simulateLegacyState
        // to clear).
        Storage storage = StorageLayer.getStorage(process.getProcess());
        if (storage.getType() == STORAGE_TYPE.SQL) {
            Config.getConfig((Start) storage).setMigrationModeForTesting(MigrationMode.DUAL_WRITE_READ_OLD);
        }
        return process;
    }

    /**
     * Simulates legacy state for a user by clearing their reservation table data
     * and resetting time_joined to 0 on app_id_to_user_id.
     */
    private void simulateLegacyState(Start storage, String userId) throws Exception {
        String appIdToUserIdTable = Config.getConfig(storage).getAppIdToUserIdTable();
        String accountInfosTable = Config.getConfig(storage).getRecipeUserAccountInfosTable();
        String recipeUserTenantsTable = Config.getConfig(storage).getRecipeUserTenantsTable();
        String primaryUserTenantsTable = Config.getConfig(storage).getPrimaryUserTenantsTable();

        storage.startTransaction(con -> {
            Connection sqlCon = (Connection) con.getConnection();
            try (Statement stmt = sqlCon.createStatement()) {
                // Clear reservation tables for this user
                stmt.executeUpdate("DELETE FROM " + recipeUserTenantsTable
                        + " WHERE recipe_user_id = '" + userId + "'");
                stmt.executeUpdate("DELETE FROM " + primaryUserTenantsTable
                        + " WHERE primary_user_id = '" + userId + "'");
                stmt.executeUpdate("DELETE FROM " + accountInfosTable
                        + " WHERE recipe_user_id = '" + userId + "'");

                // Reset time_joined to simulate pre-migration state
                stmt.executeUpdate("UPDATE " + appIdToUserIdTable
                        + " SET time_joined = 0, primary_or_recipe_user_time_joined = 0"
                        + " WHERE user_id = '" + userId + "'");
            }
            return null;
        });
    }

    private int countRows(Start storage, String table, String whereClause) throws Exception {
        return storage.startTransaction(con -> {
            Connection sqlCon = (Connection) con.getConnection();
            try (Statement stmt = sqlCon.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + table
                         + " WHERE " + whereClause)) {
                rs.next();
                return rs.getInt(1);
            }
        });
    }

    @Test
    public void backfillPopulatesTimeJoined() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            // Create a user
            AuthRecipeUserInfo user = EmailPassword.signUp(main, "test@example.com", "password123");

            // Simulate legacy state
            simulateLegacyState(storage, user.getSupertokensUserId());

            // Verify time_joined is 0
            assertEquals(1, backfillStorage.getBackfillPendingUsersCount(appIdentifier));

            // Run backfill
            int processed = backfillStorage.backfillUsersBatch(appIdentifier, 100);
            assertEquals(1, processed);

            // Verify time_joined is no longer 0
            assertEquals(0, backfillStorage.getBackfillPendingUsersCount(appIdentifier));
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    /**
     * A user removed from every tenant has no rows left in all_auth_recipe_users — only in the
     * per-app recipe table. The backfill used to COALESCE their time_joined back to 0, keeping
     * them in the pending set forever and wedging the backfill cron in an endless batch loop.
     * It must fall back to the recipe table's time_joined and complete.
     */
    @Test
    public void backfillCompletesForUsersRemovedFromAllTenants() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            AuthRecipeUserInfo user = EmailPassword.signUp(main, "tenantless@example.com", "password123");
            String userId = user.getSupertokensUserId();

            simulateLegacyState(storage, userId);

            // Remove the user from every tenant: only the per-app recipe table row remains.
            storage.startTransaction(con -> {
                Connection sqlCon = (Connection) con.getConnection();
                try (Statement stmt = sqlCon.createStatement()) {
                    stmt.executeUpdate("DELETE FROM " + Config.getConfig(storage).getUsersTable()
                            + " WHERE user_id = '" + userId + "'");
                }
                return null;
            });

            assertEquals(1, backfillStorage.getBackfillPendingUsersCount(appIdentifier));

            int processed = backfillStorage.backfillUsersBatch(appIdentifier, 100);
            assertEquals(1, processed);

            // Previously the user stayed pending forever.
            assertEquals(0, backfillStorage.getBackfillPendingUsersCount(appIdentifier));

            // time_joined was taken from the recipe table, not zeroed or invented.
            long expectedTimeJoined = queryLong(storage,
                    "SELECT time_joined FROM " + Config.getConfig(storage).getEmailPasswordUsersTable()
                            + " WHERE user_id = '" + userId + "'");
            assertEquals(expectedTimeJoined, queryLong(storage,
                    "SELECT time_joined FROM " + Config.getConfig(storage).getAppIdToUserIdTable()
                            + " WHERE user_id = '" + userId + "'"));
            assertEquals(expectedTimeJoined, queryLong(storage,
                    "SELECT primary_or_recipe_user_time_joined FROM "
                            + Config.getConfig(storage).getAppIdToUserIdTable()
                            + " WHERE user_id = '" + userId + "'"));

            // The app-level email reservation is still backfilled even without tenant rows.
            assertEquals(1, countRows(storage, Config.getConfig(storage).getRecipeUserAccountInfosTable(),
                    "recipe_user_id = '" + userId + "'"));

            // Nothing left to process.
            assertEquals(0, backfillStorage.backfillUsersBatch(appIdentifier, 100));
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    /**
     * Bulk import before core 12.5.0 accepted timeJoinedInMSSinceEpoch: 0, so the source tables
     * (all_auth_recipe_users and the recipe table) can hold a real time_joined of 0. The backfill
     * used to copy that 0 back into app_id_to_user_id, where 0 is the "pending" marker, so the user
     * stayed pending forever and the MIGRATED transition could never pass. A copied 0 must be
     * treated as missing and fall through to the constant 1. primary_or_recipe_user_time_joined is
     * copied as-is (see the linked-group test below).
     */
    @Test
    public void backfillCompletesForUsersImportedWithTimeJoinedZero() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            AuthRecipeUserInfo user = EmailPassword.signUp(main, "imported-zero@example.com", "password123");
            String userId = user.getSupertokensUserId();

            simulateLegacyState(storage, userId);

            // Simulate a pre-12.5.0 bulk import with timeJoinedInMSSinceEpoch: 0.
            storage.startTransaction(con -> {
                Connection sqlCon = (Connection) con.getConnection();
                try (Statement stmt = sqlCon.createStatement()) {
                    stmt.executeUpdate("UPDATE " + Config.getConfig(storage).getUsersTable()
                            + " SET time_joined = 0, primary_or_recipe_user_time_joined = 0"
                            + " WHERE user_id = '" + userId + "'");
                    stmt.executeUpdate("UPDATE " + Config.getConfig(storage).getEmailPasswordUsersTable()
                            + " SET time_joined = 0 WHERE user_id = '" + userId + "'");
                }
                return null;
            });

            assertEquals(1, backfillStorage.getBackfillPendingUsersCount(appIdentifier));

            int processed = backfillStorage.backfillUsersBatch(appIdentifier, 100);
            assertEquals(1, processed);

            // Previously the 0 was copied back and the user stayed pending forever.
            assertEquals(0, backfillStorage.getBackfillPendingUsersCount(appIdentifier));
            String appIdToUserIdTable = Config.getConfig(storage).getAppIdToUserIdTable();
            assertEquals(1, queryLong(storage,
                    "SELECT time_joined FROM " + appIdToUserIdTable + " WHERE user_id = '" + userId + "'"));
            // primary_or_recipe_user_time_joined is not the pending marker: it is copied as-is.
            assertEquals(0, queryLong(storage,
                    "SELECT primary_or_recipe_user_time_joined FROM " + appIdToUserIdTable
                            + " WHERE user_id = '" + userId + "'"));

            // The source tables keep the imported value.
            assertEquals(0, queryLong(storage,
                    "SELECT time_joined FROM " + Config.getConfig(storage).getUsersTable()
                            + " WHERE user_id = '" + userId + "'"));

            // Nothing left to process.
            assertEquals(0, backfillStorage.backfillUsersBatch(appIdentifier, 100));
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    /**
     * A linked group where one member was imported (before core 12.5.0) with timeJoined 0: the
     * group's primary_or_recipe_user_time_joined in all_auth_recipe_users is then 0 (the group
     * MIN). Only time_joined is the pending marker, so only it may be turned from 0 into 1.
     * primary_or_recipe_user_time_joined must be copied as-is, so every member keeps the same
     * value (invariant I6). Otherwise user listing, which is DISTINCT on (primary id, primary
     * time), would return the linked account twice.
     */
    @Test
    public void backfillKeepsGroupPrimaryTimeJoinedForLinkedUserImportedWithTimeJoinedZero() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            AuthRecipeUserInfo primary = EmailPassword.signUp(main, "group-primary@example.com", "password123");
            AuthRecipeUserInfo linked = EmailPassword.signUp(main, "group-linked@example.com", "password123");
            AuthRecipe.createPrimaryUser(main, primary.getSupertokensUserId());
            AuthRecipe.linkAccounts(main, linked.getSupertokensUserId(), primary.getSupertokensUserId());
            String primaryId = primary.getSupertokensUserId();
            String linkedId = linked.getSupertokensUserId();

            simulateLegacyState(storage, primaryId);
            simulateLegacyState(storage, linkedId);

            // The primary was imported with timeJoined 0; the group MIN is therefore 0 as well.
            String usersTable = Config.getConfig(storage).getUsersTable();
            storage.startTransaction(con -> {
                Connection sqlCon = (Connection) con.getConnection();
                try (Statement stmt = sqlCon.createStatement()) {
                    stmt.executeUpdate("UPDATE " + usersTable + " SET time_joined = 0"
                            + " WHERE user_id = '" + primaryId + "'");
                    stmt.executeUpdate("UPDATE " + usersTable + " SET primary_or_recipe_user_time_joined = 0"
                            + " WHERE primary_or_recipe_user_id = '" + primaryId + "'");
                    stmt.executeUpdate("UPDATE " + Config.getConfig(storage).getEmailPasswordUsersTable()
                            + " SET time_joined = 0 WHERE user_id = '" + primaryId + "'");
                }
                return null;
            });
            long linkedTimeJoined = queryLong(storage, "SELECT time_joined FROM "
                    + Config.getConfig(storage).getEmailPasswordUsersTable() + " WHERE user_id = '" + linkedId + "'");
            assertTrue(linkedTimeJoined > 0);

            assertEquals(2, backfillStorage.getBackfillPendingUsersCount(appIdentifier));
            assertEquals(2, backfillStorage.backfillUsersBatch(appIdentifier, 100));
            assertEquals(0, backfillStorage.getBackfillPendingUsersCount(appIdentifier));

            String appIdToUserIdTable = Config.getConfig(storage).getAppIdToUserIdTable();
            // time_joined is per recipe user: the imported 0 becomes 1, the other keeps its own value.
            assertEquals(1, queryLong(storage, "SELECT time_joined FROM " + appIdToUserIdTable
                    + " WHERE user_id = '" + primaryId + "'"));
            assertEquals(linkedTimeJoined, queryLong(storage, "SELECT time_joined FROM " + appIdToUserIdTable
                    + " WHERE user_id = '" + linkedId + "'"));

            // primary_or_recipe_user_time_joined is the group's value (0) on both rows.
            assertEquals(1, queryLong(storage, "SELECT COUNT(DISTINCT primary_or_recipe_user_time_joined) FROM "
                    + appIdToUserIdTable + " WHERE primary_or_recipe_user_id = '" + primaryId + "'"));
            assertEquals(0, queryLong(storage, "SELECT MIN(primary_or_recipe_user_time_joined) FROM "
                    + appIdToUserIdTable + " WHERE primary_or_recipe_user_id = '" + primaryId + "'"));

            // The linked account is listed once.
            assertEquals(1, queryLong(storage, "SELECT COUNT(*) FROM (SELECT DISTINCT primary_or_recipe_user_id,"
                    + " primary_or_recipe_user_time_joined FROM " + appIdToUserIdTable
                    + " WHERE primary_or_recipe_user_id = '" + primaryId + "') x"));
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    private long queryLong(Start storage, String query) throws Exception {
        return storage.startTransaction(con -> {
            Connection sqlCon = (Connection) con.getConnection();
            try (Statement stmt = sqlCon.createStatement();
                 ResultSet rs = stmt.executeQuery(query)) {
                rs.next();
                return rs.getLong(1);
            }
        });
    }

    @Test
    public void backfillPopulatesEmailPasswordAccountInfo() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            AuthRecipeUserInfo user = EmailPassword.signUp(main, "ep@example.com", "password123");
            simulateLegacyState(storage, user.getSupertokensUserId());

            // Verify account infos cleared
            String accountInfosTable = Config.getConfig(storage).getRecipeUserAccountInfosTable();
            assertEquals(0, countRows(storage, accountInfosTable,
                    "recipe_user_id = '" + user.getSupertokensUserId() + "'"));

            // Run backfill
            backfillStorage.backfillUsersBatch(appIdentifier, 100);

            // Verify account info restored: 1 row (email)
            assertEquals(1, countRows(storage, accountInfosTable,
                    "recipe_user_id = '" + user.getSupertokensUserId() + "'"));
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    @Test
    public void backfillPopulatesPasswordlessAccountInfo() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            // Create passwordless user with email
            Passwordless.CreateCodeResponse code = Passwordless.createCode(
                    main, "pl@example.com", null, null, null);
            Passwordless.ConsumeCodeResponse plResponse = Passwordless.consumeCode(
                    main, code.deviceId, code.deviceIdHash, code.userInputCode, null);

            // Update to also have phone
            Passwordless.updateUser(main, plResponse.user.getSupertokensUserId(),
                    null, new Passwordless.FieldUpdate("+11234567890"));

            simulateLegacyState(storage, plResponse.user.getSupertokensUserId());

            // Run backfill
            backfillStorage.backfillUsersBatch(appIdentifier, 100);

            // Verify: 2 rows (email + phone)
            String accountInfosTable = Config.getConfig(storage).getRecipeUserAccountInfosTable();
            assertEquals(2, countRows(storage, accountInfosTable,
                    "recipe_user_id = '" + plResponse.user.getSupertokensUserId() + "'"));
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    @Test
    public void backfillPopulatesThirdPartyAccountInfo() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            ThirdParty.SignInUpResponse tpResponse = ThirdParty.signInUp(
                    main, "google", "google-user-1", "tp@example.com");

            simulateLegacyState(storage, tpResponse.user.getSupertokensUserId());

            // Run backfill
            backfillStorage.backfillUsersBatch(appIdentifier, 100);

            // Verify: 2 rows (email + tparty)
            String accountInfosTable = Config.getConfig(storage).getRecipeUserAccountInfosTable();
            assertEquals(2, countRows(storage, accountInfosTable,
                    "recipe_user_id = '" + tpResponse.user.getSupertokensUserId() + "'"));
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    @Test
    public void backfillPopulatesRecipeUserTenants() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            AuthRecipeUserInfo user = EmailPassword.signUp(main, "tenant@example.com", "password123");
            simulateLegacyState(storage, user.getSupertokensUserId());

            // Run backfill
            backfillStorage.backfillUsersBatch(appIdentifier, 100);

            // Verify recipe_user_tenants populated
            String recipeUserTenantsTable = Config.getConfig(storage).getRecipeUserTenantsTable();
            int tenantRows = countRows(storage, recipeUserTenantsTable,
                    "recipe_user_id = '" + user.getSupertokensUserId() + "'");
            assertTrue("Expected at least 1 recipe_user_tenants row, got " + tenantRows,
                    tenantRows >= 1);
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    @Test
    public void backfillPopulatesPrimaryUserTenants() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            // Create two users and link them
            AuthRecipeUserInfo epUser = EmailPassword.signUp(main, "primary@example.com", "password123");
            AuthRecipeUserInfo epUser2 = EmailPassword.signUp(main, "linked@example.com", "password123");
            AuthRecipe.createPrimaryUser(main, epUser.getSupertokensUserId());
            AuthRecipe.linkAccounts(main, epUser2.getSupertokensUserId(), epUser.getSupertokensUserId());

            // Simulate legacy state for both
            simulateLegacyState(storage, epUser.getSupertokensUserId());
            simulateLegacyState(storage, epUser2.getSupertokensUserId());

            // Also clear primary_user_tenants for the primary
            String primaryUserTenantsTable = Config.getConfig(storage).getPrimaryUserTenantsTable();
            storage.startTransaction(con -> {
                Connection sqlCon = (Connection) con.getConnection();
                try (Statement stmt = sqlCon.createStatement()) {
                    stmt.executeUpdate("DELETE FROM " + primaryUserTenantsTable
                            + " WHERE primary_user_id = '" + epUser.getSupertokensUserId() + "'");
                }
                return null;
            });

            // Run backfill for both users
            backfillStorage.backfillUsersBatch(appIdentifier, 100);

            // Verify primary_user_tenants populated
            int primaryTenantRows = countRows(storage, primaryUserTenantsTable,
                    "primary_user_id = '" + epUser.getSupertokensUserId() + "'");
            // Should have reservations for both primary@example.com and linked@example.com
            assertTrue("Expected at least 2 primary_user_tenants rows, got " + primaryTenantRows,
                    primaryTenantRows >= 2);
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    @Test
    public void backfillIsIdempotent() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            AuthRecipeUserInfo user = EmailPassword.signUp(main, "idempotent@example.com", "password123");
            simulateLegacyState(storage, user.getSupertokensUserId());

            // Run backfill twice
            int processed1 = backfillStorage.backfillUsersBatch(appIdentifier, 100);
            assertEquals(1, processed1);

            int processed2 = backfillStorage.backfillUsersBatch(appIdentifier, 100);
            assertEquals(0, processed2); // No more users to process

            // Verify data is correct
            String accountInfosTable = Config.getConfig(storage).getRecipeUserAccountInfosTable();
            assertEquals(1, countRows(storage, accountInfosTable,
                    "recipe_user_id = '" + user.getSupertokensUserId() + "'"));
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    @Test
    public void backfillCountReturnsCorrectPending() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            // No pending initially
            assertEquals(0, backfillStorage.getBackfillPendingUsersCount(appIdentifier));

            // Create 3 users
            AuthRecipeUserInfo u1 = EmailPassword.signUp(main, "u1@example.com", "password123");
            AuthRecipeUserInfo u2 = EmailPassword.signUp(main, "u2@example.com", "password123");
            AuthRecipeUserInfo u3 = EmailPassword.signUp(main, "u3@example.com", "password123");

            // Still 0 (users created with proper time_joined)
            assertEquals(0, backfillStorage.getBackfillPendingUsersCount(appIdentifier));

            // Simulate legacy for 2 of them
            simulateLegacyState(storage, u1.getSupertokensUserId());
            simulateLegacyState(storage, u2.getSupertokensUserId());

            assertEquals(2, backfillStorage.getBackfillPendingUsersCount(appIdentifier));

            // Backfill 1
            backfillStorage.backfillUsersBatch(appIdentifier, 1);
            assertEquals(1, backfillStorage.getBackfillPendingUsersCount(appIdentifier));

            // Backfill remaining
            backfillStorage.backfillUsersBatch(appIdentifier, 100);
            assertEquals(0, backfillStorage.getBackfillPendingUsersCount(appIdentifier));
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    @Test
    public void verifyBackfillCompletenessDetectsMissingData() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            // Empty DB is consistent
            assertEquals(0, backfillStorage.verifyBackfillCompleteness(appIdentifier));

            // Create user, then simulate legacy state. We additionally wipe
            // recipe_user_account_infos for this recipe_user_id explicitly to
            // guard against any lingering rows from dual-write signup.
            AuthRecipeUserInfo user = EmailPassword.signUp(main, "verify@example.com", "password123");
            simulateLegacyState(storage, user.getSupertokensUserId());
            final String uid = user.getSupertokensUserId();
            final String accountInfosTable = Config.getConfig(storage).getRecipeUserAccountInfosTable();
            storage.startTransaction(con -> {
                Connection sqlCon = (Connection) con.getConnection();
                try (Statement stmt = sqlCon.createStatement()) {
                    stmt.executeUpdate("DELETE FROM " + accountInfosTable
                            + " WHERE TRIM(recipe_user_id) = '" + uid + "'");
                }
                return null;
            });

            // User exists in app_id_to_user_id but NOT in recipe_user_account_infos → inconsistent
            assertEquals(1, backfillStorage.verifyBackfillCompleteness(appIdentifier));

            // Backfill the user
            backfillStorage.backfillUsersBatch(appIdentifier, 100);

            // Now consistent
            assertEquals(0, backfillStorage.verifyBackfillCompleteness(appIdentifier));
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    /**
     * Rows with no login method left are not inconsistent: the backfill has nothing to copy for them, so counting them
     * would block the MIGRATED transition for ever. Two shapes seen in production:
     * - the anchor of a linked group whose own login method was deleted: the group keeps the primary user id, and the
     *   surviving member's account info carries it as primary_user_id;
     * - a dangling app_id_to_user_id row with nothing else left, already processed by the backfill (time_joined = 1).
     */
    @Test
    public void verifyBackfillCompletenessIgnoresUsersWithoutLoginMethods() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);
            String appIdToUserIdTable = Config.getConfig(storage).getAppIdToUserIdTable();
            String accountInfosTable = Config.getConfig(storage).getRecipeUserAccountInfosTable();

            // Anchor: primary A with linked B, then A's own login method is deleted.
            AuthRecipeUserInfo primary = EmailPassword.signUp(main, "anchor@example.com", "password123");
            AuthRecipeUserInfo linked = EmailPassword.signUp(main, "anchor-child@example.com", "password123");
            String anchorId = primary.getSupertokensUserId();
            String childId = linked.getSupertokensUserId();
            AuthRecipe.createPrimaryUser(main, anchorId);
            AuthRecipe.linkAccounts(main, childId, anchorId);
            AuthRecipe.deleteUser(main, anchorId, false);

            assertEquals(1, countRows(storage, appIdToUserIdTable, "user_id = '" + anchorId + "'"));
            assertEquals(0, countRows(storage, Config.getConfig(storage).getEmailPasswordUsersTable(),
                    "user_id = '" + anchorId + "'"));
            assertEquals(0, countRows(storage, accountInfosTable, "recipe_user_id = '" + anchorId + "'"));
            assertEquals(1, countRows(storage, accountInfosTable,
                    "recipe_user_id = '" + childId + "' AND primary_user_id = '" + anchorId + "'"));

            // Dangling row: no login method, nothing references it.
            String danglingId = "20000000-0000-4000-8000-000000000001";
            storage.startTransaction(con -> {
                Connection sqlCon = (Connection) con.getConnection();
                try (Statement stmt = sqlCon.createStatement()) {
                    stmt.executeUpdate("INSERT INTO " + appIdToUserIdTable
                            + " (app_id, user_id, recipe_id, primary_or_recipe_user_id,"
                            + "  time_joined, primary_or_recipe_user_time_joined)"
                            + " VALUES ('public', '" + danglingId + "', 'emailpassword', '" + danglingId + "', 1, 1)");
                }
                return null;
            });

            assertEquals(0, backfillStorage.getBackfillPendingUsersCount(appIdentifier));
            assertEquals(0, backfillStorage.verifyBackfillCompleteness(appIdentifier));
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    /**
     * A user removed from every tenant has no all_auth_recipe_users rows but still has a login method in the per-app
     * recipe table. Without account info that user would be unreachable after MIGRATED, so it must still count.
     */
    @Test
    public void verifyBackfillCompletenessCountsUsersRemovedFromAllTenants() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            AuthRecipeUserInfo user = EmailPassword.signUp(main, "verify-tenantless@example.com", "password123");
            String userId = user.getSupertokensUserId();
            simulateLegacyState(storage, userId);
            storage.startTransaction(con -> {
                Connection sqlCon = (Connection) con.getConnection();
                try (Statement stmt = sqlCon.createStatement()) {
                    stmt.executeUpdate("DELETE FROM " + Config.getConfig(storage).getUsersTable()
                            + " WHERE user_id = '" + userId + "'");
                }
                return null;
            });

            assertEquals(1, backfillStorage.verifyBackfillCompleteness(appIdentifier));

            backfillStorage.backfillUsersBatch(appIdentifier, 100);

            assertEquals(0, backfillStorage.verifyBackfillCompleteness(appIdentifier));
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    /**
     * Users signed up while the core runs LEGACY mode have no reservation-table rows,
     * so they must be part of the backfill pending set — otherwise they are permanently
     * skipped by the backfill and surface as inconsistent once the tenant advances.
     */
    @Test
    public void legacyModeSignupsAreCountedAsPendingAndBackfilled() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            Config.getConfig(storage).setMigrationModeForTesting(MigrationMode.LEGACY);

            AuthRecipeUserInfo epUser = EmailPassword.signUp(main, "legacy-ep@example.com", "password123");

            Passwordless.CreateCodeResponse code = Passwordless.createCode(
                    main, "legacy-pl@example.com", null, null, null);
            Passwordless.ConsumeCodeResponse plResponse = Passwordless.consumeCode(
                    main, code.deviceId, code.deviceIdHash, code.userInputCode, null);

            ThirdParty.SignInUpResponse tpResponse = ThirdParty.signInUp(
                    main, "google", "legacy-g1", "legacy-tp@example.com");

            // All three users lack reservation rows, so all three need backfilling
            assertEquals(3, backfillStorage.getBackfillPendingUsersCount(appIdentifier));

            // Activate dual-write and drain the backfill
            Config.getConfig(storage).setMigrationModeForTesting(MigrationMode.DUAL_WRITE_READ_OLD);
            int processed = backfillStorage.backfillUsersBatch(appIdentifier, 100);
            assertEquals(3, processed);

            assertEquals(0, backfillStorage.getBackfillPendingUsersCount(appIdentifier));
            assertEquals(0, backfillStorage.verifyBackfillCompleteness(appIdentifier));

            // Reservation rows exist and time_joined was repaired from the legacy tables
            String accountInfosTable = Config.getConfig(storage).getRecipeUserAccountInfosTable();
            String appIdToUserIdTable = Config.getConfig(storage).getAppIdToUserIdTable();
            for (String uid : new String[]{
                    epUser.getSupertokensUserId(),
                    plResponse.user.getSupertokensUserId(),
                    tpResponse.user.getSupertokensUserId()}) {
                assertTrue(countRows(storage, accountInfosTable,
                        "recipe_user_id = '" + uid + "'") >= 1);
                assertEquals(1, countRows(storage, appIdToUserIdTable,
                        "user_id = '" + uid + "' AND time_joined > 0"));
            }
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    /**
     * A user with a real time_joined but no reservation rows (the damage left behind by
     * cores that ran before the LEGACY-sentinel fix) is invisible to pendingUsers. The
     * → MIGRATED transition must still be refused: it is the last gate before the old
     * tables leave the read path, after which such users become unreachable.
     */
    @Test
    public void migratedTransitionRejectedWhenVerifyFindsInconsistentUsers() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            Config.getConfig(storage).setMigrationModeForTesting(MigrationMode.LEGACY);
            AuthRecipeUserInfo user = EmailPassword.signUp(main, "orphan@example.com", "password123");
            final String uid = user.getSupertokensUserId();

            // Simulate the pre-fix write: real time_joined on app_id_to_user_id,
            // no reservation rows.
            String appIdToUserIdTable = Config.getConfig(storage).getAppIdToUserIdTable();
            storage.startTransaction(con -> {
                Connection sqlCon = (Connection) con.getConnection();
                try (Statement stmt = sqlCon.createStatement()) {
                    stmt.executeUpdate("UPDATE " + appIdToUserIdTable
                            + " SET time_joined = 1234, primary_or_recipe_user_time_joined = 1234"
                            + " WHERE user_id = '" + uid + "'");
                }
                return null;
            });

            // Invisible to the pending count, but the verify scan sees it
            assertEquals(0, backfillStorage.getBackfillPendingUsersCount(appIdentifier));
            assertEquals(1, backfillStorage.verifyBackfillCompleteness(appIdentifier));

            try {
                MigrationModeTransition.validate(main, appIdentifier,
                        MigrationMode.DUAL_WRITE_READ_NEW, MigrationMode.MIGRATED);
                fail("Expected transition to MIGRATED to be rejected while inconsistent users exist");
            } catch (InvalidConfigException e) {
                assertTrue("Expected message to mention inconsistent users, got: " + e.getMessage(),
                        e.getMessage().toLowerCase().contains("inconsistent"));
            }
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    @Test
    public void backfillMultipleRecipeTypes() throws Exception {
        TestingProcessManager.TestingProcess process = startProcess();
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }

            Start storage = (Start) StorageLayer.getStorage(main);
            MigrationBackfillStorage backfillStorage = (MigrationBackfillStorage) storage;
            AppIdentifier appIdentifier = new AppIdentifier(null, null);

            // Create one of each recipe type
            AuthRecipeUserInfo epUser = EmailPassword.signUp(main, "ep@example.com", "password123");

            Passwordless.CreateCodeResponse code = Passwordless.createCode(
                    main, "pl@example.com", null, null, null);
            Passwordless.ConsumeCodeResponse plResponse = Passwordless.consumeCode(
                    main, code.deviceId, code.deviceIdHash, code.userInputCode, null);

            ThirdParty.SignInUpResponse tpResponse = ThirdParty.signInUp(
                    main, "google", "g1", "tp@example.com");

            // Simulate legacy state for all
            simulateLegacyState(storage, epUser.getSupertokensUserId());
            simulateLegacyState(storage, plResponse.user.getSupertokensUserId());
            simulateLegacyState(storage, tpResponse.user.getSupertokensUserId());

            assertEquals(3, backfillStorage.getBackfillPendingUsersCount(appIdentifier));

            // Backfill all
            int processed = backfillStorage.backfillUsersBatch(appIdentifier, 100);
            assertEquals(3, processed);

            // All should be complete
            assertEquals(0, backfillStorage.getBackfillPendingUsersCount(appIdentifier));
            assertEquals(0, backfillStorage.verifyBackfillCompleteness(appIdentifier));

            // Verify each has correct account info count
            String accountInfosTable = Config.getConfig(storage).getRecipeUserAccountInfosTable();
            assertEquals(1, countRows(storage, accountInfosTable,
                    "recipe_user_id = '" + epUser.getSupertokensUserId() + "'")); // email
            assertEquals(1, countRows(storage, accountInfosTable,
                    "recipe_user_id = '" + plResponse.user.getSupertokensUserId() + "'")); // email
            assertEquals(2, countRows(storage, accountInfosTable,
                    "recipe_user_id = '" + tpResponse.user.getSupertokensUserId() + "'")); // email + tparty
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }
}
