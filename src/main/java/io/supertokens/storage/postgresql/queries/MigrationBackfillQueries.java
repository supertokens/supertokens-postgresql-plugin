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

package io.supertokens.storage.postgresql.queries;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import io.supertokens.pluginInterface.exceptions.StorageQueryException;
import io.supertokens.pluginInterface.multitenancy.AppIdentifier;
import io.supertokens.storage.postgresql.Start;
import static io.supertokens.storage.postgresql.QueryExecutorTemplate.execute;
import static io.supertokens.storage.postgresql.QueryExecutorTemplate.update;
import static io.supertokens.storage.postgresql.config.Config.getConfig;

public class MigrationBackfillQueries {

    /**
     * Returns the count of users with time_joined = 0, indicating they need backfilling.
     */
    public static int getBackfillPendingUsersCount(Start start, AppIdentifier appIdentifier)
            throws SQLException, StorageQueryException {
        String QUERY = "SELECT COUNT(*) FROM " + getConfig(start).getAppIdToUserIdTable()
                + " WHERE app_id = ? AND time_joined = 0";

        return execute(start, QUERY, pst -> {
            pst.setString(1, appIdentifier.getAppId());
        }, result -> {
            if (result.next()) {
                return result.getInt(1);
            }
            return 0;
        });
    }

    /**
     * Backfills a batch of users within a transaction.
     * Locks users with SELECT FOR UPDATE SKIP LOCKED, then populates all reservation tables.
     *
     * @return Number of users processed
     */
    public static int backfillUsersBatch(Start start, Connection con, AppIdentifier appIdentifier,
                                          int batchSize) throws SQLException, StorageQueryException {
        // Step 1: Lock batch of unbackfilled users
        String lockQuery = "SELECT user_id, recipe_id, primary_or_recipe_user_id, is_linked_or_is_a_primary_user"
                + " FROM " + getConfig(start).getAppIdToUserIdTable()
                + " WHERE app_id = ? AND time_joined = 0"
                + " ORDER BY user_id"
                + " LIMIT ?"
                + " FOR UPDATE SKIP LOCKED";

        List<UserToBackfill> users = execute(con, lockQuery, pst -> {
            pst.setString(1, appIdentifier.getAppId());
            pst.setInt(2, batchSize);
        }, result -> {
            List<UserToBackfill> list = new ArrayList<>();
            while (result.next()) {
                list.add(new UserToBackfill(
                        result.getString("user_id").trim(),
                        result.getString("recipe_id"),
                        result.getString("primary_or_recipe_user_id").trim(),
                        result.getBoolean("is_linked_or_is_a_primary_user")
                ));
            }
            return list;
        });

        if (users.isEmpty()) {
            return 0;
        }

        for (UserToBackfill user : users) {
            backfillSingleUser(start, con, appIdentifier, user);
        }

        return users.size();
    }

    private static void backfillSingleUser(Start start, Connection con, AppIdentifier appIdentifier,
                                            UserToBackfill user) throws SQLException, StorageQueryException {
        String appId = appIdentifier.getAppId();

        // Step 2: Backfill time_joined. all_auth_recipe_users has one row per tenant association,
        // so a user removed from every tenant has no rows there — falling back to 0 would keep the
        // user in the pending set (time_joined = 0) and wedge the backfill loop on them forever.
        // The per-app recipe table still has the user's row (with the exact same time_joined), so
        // fall back to it; the final constant 1 is a liveness backstop for dangling rows with no
        // recipe row at all, so a row can never stay 0 once processed.
        // time_joined's copied values are wrapped in NULLIF(.., 0): time_joined = 0 is the "pending"
        // marker here, but bulk import before 12.5.0 accepted timeJoinedInMSSinceEpoch: 0, so the
        // source tables can hold a real 0. COALESCE only skips NULL, so without NULLIF that 0 would be
        // copied back and the user would stay pending forever, blocking the MIGRATED transition.
        // primary_or_recipe_user_time_joined is NOT the pending marker and is copied as-is, 0
        // included: it must stay the same for every member of a linked group (invariant I6, user
        // listing is DISTINCT on (primary id, primary time)), including members backfilled earlier
        // and the group's value in all_auth_recipe_users.
        String recipeUsersTable = getRecipeUsersTable(start, user.recipeId);
        String recipeTimeJoined = "(SELECT MIN(time_joined) FROM " + recipeUsersTable + " WHERE app_id = ? AND user_id = ?)";
        String recipeFallbackTimeJoined = recipeUsersTable == null ? "" : ", NULLIF(" + recipeTimeJoined + ", 0)";
        String recipeFallbackPrimary = recipeUsersTable == null ? "" : ", " + recipeTimeJoined;

        String updateTimeJoined = "UPDATE " + getConfig(start).getAppIdToUserIdTable()
                + " SET time_joined = COALESCE(NULLIF(("
                + "   SELECT MIN(time_joined) FROM " + getConfig(start).getUsersTable()
                + "   WHERE app_id = ? AND user_id = ?"
                + " ), 0)" + recipeFallbackTimeJoined + ", 1),"
                + " primary_or_recipe_user_time_joined = COALESCE(("
                + "   SELECT MIN(primary_or_recipe_user_time_joined) FROM " + getConfig(start).getUsersTable()
                + "   WHERE app_id = ? AND user_id = ?"
                + " ), ("
                // A tenant-less linked user can still inherit the value from the rest of its
                // primary-user group's tenant rows.
                + "   SELECT MIN(primary_or_recipe_user_time_joined) FROM " + getConfig(start).getUsersTable()
                + "   WHERE app_id = ? AND primary_or_recipe_user_id = ?"
                + " )" + recipeFallbackPrimary + ", 1)"
                + " WHERE app_id = ? AND user_id = ? AND time_joined = 0";

        boolean hasRecipeFallback = recipeUsersTable != null;
        update(con, updateTimeJoined, pst -> {
            int i = 1;
            pst.setString(i++, appId);
            pst.setString(i++, user.userId);
            if (hasRecipeFallback) {
                pst.setString(i++, appId);
                pst.setString(i++, user.userId);
            }
            pst.setString(i++, appId);
            pst.setString(i++, user.userId);
            pst.setString(i++, appId);
            pst.setString(i++, user.primaryOrRecipeUserId);
            if (hasRecipeFallback) {
                pst.setString(i++, appId);
                pst.setString(i++, user.userId);
            }
            pst.setString(i++, appId);
            pst.setString(i++, user.userId);
        });

        // Step 3: Backfill recipe_user_account_infos based on recipe type
        backfillAccountInfos(start, con, appId, user);

        // Step 4: Backfill recipe_user_tenants
        backfillRecipeUserTenants(start, con, appId, user);

        // Step 5: Backfill primary_user_tenants (only for linked/primary users)
        if (user.isLinkedOrPrimary) {
            backfillPrimaryUserTenants(start, con, appId, user);
        }
    }

    /**
     * The per-app recipe table holding this recipe's users (and their time_joined). Returns null
     * for unknown recipes — backfillAccountInfos() then fails loudly and rolls the batch back.
     */
    private static String getRecipeUsersTable(Start start, String recipeId) {
        switch (recipeId) {
            case "emailpassword":
                return getConfig(start).getEmailPasswordUsersTable();
            case "passwordless":
                return getConfig(start).getPasswordlessUsersTable();
            case "thirdparty":
                return getConfig(start).getThirdPartyUsersTable();
            case "webauthn":
                return getConfig(start).getWebAuthNUsersTable();
            default:
                return null;
        }
    }

    private static void backfillAccountInfos(Start start, Connection con, String appId,
                                              UserToBackfill user) throws SQLException {
        String primaryUserId = user.isLinkedOrPrimary ? user.primaryOrRecipeUserId : null;
        String accountInfosTable = getConfig(start).getRecipeUserAccountInfosTable();

        switch (user.recipeId) {
            case "emailpassword": {
                String QUERY = "INSERT INTO " + accountInfosTable
                        + " (app_id, recipe_user_id, recipe_id, account_info_type, account_info_value,"
                        + "  third_party_id, third_party_user_id, primary_user_id)"
                        + " SELECT ep.app_id, ep.user_id, 'emailpassword', 'email', ep.email, '', '', ?"
                        + " FROM " + getConfig(start).getEmailPasswordUsersTable() + " ep"
                        + " WHERE ep.app_id = ? AND ep.user_id = ?"
                        + " ON CONFLICT DO NOTHING";
                update(con, QUERY, pst -> {
                    pst.setString(1, primaryUserId);
                    pst.setString(2, appId);
                    pst.setString(3, user.userId);
                });
                break;
            }
            case "passwordless": {
                // Email entry
                String emailQuery = "INSERT INTO " + accountInfosTable
                        + " (app_id, recipe_user_id, recipe_id, account_info_type, account_info_value,"
                        + "  third_party_id, third_party_user_id, primary_user_id)"
                        + " SELECT pu.app_id, pu.user_id, 'passwordless', 'email', pu.email, '', '', ?"
                        + " FROM " + getConfig(start).getPasswordlessUsersTable() + " pu"
                        + " WHERE pu.app_id = ? AND pu.user_id = ? AND pu.email IS NOT NULL"
                        + " ON CONFLICT DO NOTHING";
                update(con, emailQuery, pst -> {
                    pst.setString(1, primaryUserId);
                    pst.setString(2, appId);
                    pst.setString(3, user.userId);
                });

                // Phone entry
                String phoneQuery = "INSERT INTO " + accountInfosTable
                        + " (app_id, recipe_user_id, recipe_id, account_info_type, account_info_value,"
                        + "  third_party_id, third_party_user_id, primary_user_id)"
                        + " SELECT pu.app_id, pu.user_id, 'passwordless', 'phone', pu.phone_number, '', '', ?"
                        + " FROM " + getConfig(start).getPasswordlessUsersTable() + " pu"
                        + " WHERE pu.app_id = ? AND pu.user_id = ? AND pu.phone_number IS NOT NULL"
                        + " ON CONFLICT DO NOTHING";
                update(con, phoneQuery, pst -> {
                    pst.setString(1, primaryUserId);
                    pst.setString(2, appId);
                    pst.setString(3, user.userId);
                });
                break;
            }
            case "thirdparty": {
                // EMAIL entry (with thirdPartyId and thirdPartyUserId)
                String emailQuery = "INSERT INTO " + accountInfosTable
                        + " (app_id, recipe_user_id, recipe_id, account_info_type, account_info_value,"
                        + "  third_party_id, third_party_user_id, primary_user_id)"
                        + " SELECT tp.app_id, tp.user_id, 'thirdparty', 'email', tp.email,"
                        + "   tp.third_party_id, tp.third_party_user_id, ?"
                        + " FROM " + getConfig(start).getThirdPartyUsersTable() + " tp"
                        + " WHERE tp.app_id = ? AND tp.user_id = ?"
                        + " ON CONFLICT DO NOTHING";
                update(con, emailQuery, pst -> {
                    pst.setString(1, primaryUserId);
                    pst.setString(2, appId);
                    pst.setString(3, user.userId);
                });

                // THIRD_PARTY entry (composite value: thirdPartyId::thirdPartyUserId)
                String tpartyQuery = "INSERT INTO " + accountInfosTable
                        + " (app_id, recipe_user_id, recipe_id, account_info_type, account_info_value,"
                        + "  third_party_id, third_party_user_id, primary_user_id)"
                        + " SELECT tp.app_id, tp.user_id, 'thirdparty', 'tparty',"
                        + "   tp.third_party_id || '::' || tp.third_party_user_id,"
                        + "   '', '', ?"
                        + " FROM " + getConfig(start).getThirdPartyUsersTable() + " tp"
                        + " WHERE tp.app_id = ? AND tp.user_id = ?"
                        + " ON CONFLICT DO NOTHING";
                update(con, tpartyQuery, pst -> {
                    pst.setString(1, primaryUserId);
                    pst.setString(2, appId);
                    pst.setString(3, user.userId);
                });
                break;
            }
            case "webauthn": {
                String QUERY = "INSERT INTO " + accountInfosTable
                        + " (app_id, recipe_user_id, recipe_id, account_info_type, account_info_value,"
                        + "  third_party_id, third_party_user_id, primary_user_id)"
                        + " SELECT wu.app_id, wu.user_id, 'webauthn', 'email', wu.email, '', '', ?"
                        + " FROM " + getConfig(start).getWebAuthNUsersTable() + " wu"
                        + " WHERE wu.app_id = ? AND wu.user_id = ?"
                        + " ON CONFLICT DO NOTHING";
                update(con, QUERY, pst -> {
                    pst.setString(1, primaryUserId);
                    pst.setString(2, appId);
                    pst.setString(3, user.userId);
                });
                break;
            }
            default:
                // A recipe that writes rows into app_id_to_user_id was added without a
                // corresponding backfill case. Failing loudly here is intentional: silently
                // skipping would mark the user as backfilled (time_joined updated) while
                // leaving their reservation table rows empty, causing silent data loss once
                // migration_mode advances to MIGRATED.
                throw new IllegalStateException(
                        "Unknown recipeId during backfill: '" + user.recipeId
                        + "' for userId=" + user.userId
                        + ". Add a backfill case to backfillAccountInfos() or explicitly"
                        + " document why this recipe has no account info rows.");
        }
    }

    private static void backfillRecipeUserTenants(Start start, Connection con, String appId,
                                                   UserToBackfill user) throws SQLException {
        String QUERY = "INSERT INTO " + getConfig(start).getRecipeUserTenantsTable()
                + " (app_id, recipe_user_id, tenant_id, recipe_id, account_info_type, account_info_value,"
                + "  third_party_id, third_party_user_id)"
                + " SELECT u.app_id, u.user_id, u.tenant_id, u.recipe_id,"
                + "   rai.account_info_type, rai.account_info_value,"
                + "   rai.third_party_id, rai.third_party_user_id"
                + " FROM " + getConfig(start).getUsersTable() + " u"
                + " JOIN " + getConfig(start).getRecipeUserAccountInfosTable() + " rai"
                + "   ON u.app_id = rai.app_id AND u.user_id = rai.recipe_user_id"
                + " WHERE u.app_id = ? AND u.user_id = ?"
                + " ON CONFLICT DO NOTHING";

        update(con, QUERY, pst -> {
            pst.setString(1, appId);
            pst.setString(2, user.userId);
        });
    }

    private static void backfillPrimaryUserTenants(Start start, Connection con, String appId,
                                                    UserToBackfill user) throws SQLException {
        String QUERY = "INSERT INTO " + getConfig(start).getPrimaryUserTenantsTable()
                + " (app_id, tenant_id, primary_user_id, account_info_type, account_info_value)"
                + " SELECT DISTINCT rt.app_id, rt.tenant_id, a.primary_or_recipe_user_id,"
                + "   rt.account_info_type, rt.account_info_value"
                + " FROM " + getConfig(start).getRecipeUserTenantsTable() + " rt"
                + " JOIN " + getConfig(start).getAppIdToUserIdTable() + " a"
                + "   ON rt.app_id = a.app_id AND rt.recipe_user_id = a.user_id"
                + " WHERE a.is_linked_or_is_a_primary_user = TRUE AND a.app_id = ? AND a.user_id = ?"
                + " ON CONFLICT DO NOTHING";

        update(con, QUERY, pst -> {
            pst.setString(1, appId);
            pst.setString(2, user.userId);
        });
    }

    /**
     * Verifies backfill completeness: counts users that have a login method in the old per-recipe tables but no
     * recipe_user_account_infos row. Those are the users the MIGRATED transition would make unreachable, and exactly
     * the ones the backfill can still fix, since it copies account info from those same tables.
     *
     * <p>Users with no login method are not counted: the backfill has nothing to copy for them and the new read path
     * already serves them without account info. That covers the anchor of a linked group whose own login method was
     * deleted (the group keeps its primary user id; the surviving members carry it as primary_user_id) and a dangling
     * app_id_to_user_id row with nothing else left. Counting them would block MIGRATED for ever.
     *
     * <p>The check uses the per-recipe tables rather than all_auth_recipe_users so a user removed from every tenant,
     * who has no all_auth_recipe_users rows but still has a login method, is still counted.
     */
    public static int verifyBackfillCompleteness(Start start, AppIdentifier appIdentifier)
            throws SQLException, StorageQueryException {
        String QUERY = "SELECT COUNT(*) FROM " + getConfig(start).getAppIdToUserIdTable() + " a"
                + " WHERE a.app_id = ? AND NOT EXISTS ("
                + "   SELECT 1 FROM " + getConfig(start).getRecipeUserAccountInfosTable() + " rai"
                + "   WHERE rai.app_id = a.app_id AND rai.recipe_user_id = a.user_id"
                + " ) AND ("
                + hasLoginMethodIn(getConfig(start).getEmailPasswordUsersTable()) + " OR "
                + hasLoginMethodIn(getConfig(start).getThirdPartyUsersTable()) + " OR "
                + hasLoginMethodIn(getConfig(start).getPasswordlessUsersTable()) + " OR "
                + hasLoginMethodIn(getConfig(start).getWebAuthNUsersTable())
                + " )";

        return execute(start, QUERY, pst -> {
            pst.setString(1, appIdentifier.getAppId());
        }, result -> {
            if (result.next()) {
                return result.getInt(1);
            }
            return 0;
        });
    }

    /**
     * The per-recipe tables are the backfill's sources (see getRecipeUsersTable), one row per app and user.
     */
    private static String hasLoginMethodIn(String recipeUsersTable) {
        return "EXISTS (SELECT 1 FROM " + recipeUsersTable + " r WHERE r.app_id = a.app_id AND r.user_id = a.user_id)";
    }

    private static class UserToBackfill {
        final String userId;
        final String recipeId;
        final String primaryOrRecipeUserId;
        final boolean isLinkedOrPrimary;

        UserToBackfill(String userId, String recipeId, String primaryOrRecipeUserId, boolean isLinkedOrPrimary) {
            this.userId = userId;
            this.recipeId = recipeId;
            this.primaryOrRecipeUserId = primaryOrRecipeUserId;
            this.isLinkedOrPrimary = isLinkedOrPrimary;
        }
    }
}
