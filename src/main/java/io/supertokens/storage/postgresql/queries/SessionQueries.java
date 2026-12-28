/*
 *    Copyright (c) 2020, VRAI Labs and/or its affiliates. All rights reserved.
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

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.supertokens.pluginInterface.KeyValueInfo;
import io.supertokens.pluginInterface.RowMapper;
import io.supertokens.pluginInterface.exceptions.StorageQueryException;
import io.supertokens.pluginInterface.multitenancy.AppIdentifier;
import io.supertokens.pluginInterface.multitenancy.TenantIdentifier;
import io.supertokens.pluginInterface.session.SessionInfo;
import io.supertokens.storage.postgresql.PreparedStatementValueSetter;
import io.supertokens.storage.postgresql.Start;
import io.supertokens.storage.postgresql.config.Config;
import io.supertokens.storage.postgresql.utils.Utils;

import javax.annotation.Nullable;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static io.supertokens.storage.postgresql.QueryExecutorTemplate.execute;
import static io.supertokens.storage.postgresql.QueryExecutorTemplate.update;
import static io.supertokens.storage.postgresql.config.Config.getConfig;
import static java.lang.System.currentTimeMillis;
import io.supertokens.storage.postgresql.annotations.AtomicAutoCommitWrite;
import io.supertokens.storage.postgresql.annotations.UnauditedAutoCommitWrite;

public class SessionQueries {

    public static String getQueryToCreateSessionInfoTable(Start start) {
        String schema = Config.getConfig(start).getTableSchema();
        String sessionInfoTable = Config.getConfig(start).getSessionInfoTable();
        // @formatter:off
        return "CREATE TABLE IF NOT EXISTS " + sessionInfoTable + " ("
                + "app_id VARCHAR(64) DEFAULT 'public',"
                + "tenant_id VARCHAR(64) DEFAULT 'public',"
                + "session_handle VARCHAR(255) NOT NULL,"
                + "user_id VARCHAR(128) NOT NULL,"
                + "refresh_token_hash_2 VARCHAR(128) NOT NULL,"
                + "session_data TEXT,"
                + "expires_at BIGINT NOT NULL,"
                + "created_at_time BIGINT NOT NULL,"
                + "jwt_user_payload TEXT,"
                + "use_static_key BOOLEAN NOT NULL,"
                + "prev_refresh_token_hash_2 VARCHAR(128),"
                + "refresh_token_rotated_at BIGINT,"
                + "CONSTRAINT " + Utils.getConstraintName(schema, sessionInfoTable, null, "pkey")
                + " PRIMARY KEY(app_id, tenant_id, session_handle),"
                + "CONSTRAINT " + Utils.getConstraintName(schema, sessionInfoTable, "tenant_id", "fkey")
                + " FOREIGN KEY (app_id, tenant_id)"
                + " REFERENCES " + Config.getConfig(start).getTenantsTable() + "(app_id, tenant_id) ON DELETE CASCADE"
                + ");";
        // @formatter:on
    }

    // TODO: Add IF NOT EXISTS to prevent crash on dirty DB state from prior test failures
    public static String getQueryToCreateTenantIdIndexForSessionInfoTable(Start start) {
        return "CREATE INDEX session_info_tenant_id_index ON "
                + Config.getConfig(start).getSessionInfoTable() + "(app_id, tenant_id);";
    }

    static String getQueryToCreateAccessTokenSigningKeysTable(Start start) {
        String schema = Config.getConfig(start).getTableSchema();
        String accessTokenSigningKeysTable = Config.getConfig(start).getAccessTokenSigningKeysTable();
        // @formatter:off
        return "CREATE TABLE IF NOT EXISTS " + accessTokenSigningKeysTable + " ("
                + "app_id VARCHAR(64) DEFAULT 'public',"
                + "created_at_time BIGINT NOT NULL,"
                + "value TEXT,"
                + "CONSTRAINT " + Utils.getConstraintName(schema, accessTokenSigningKeysTable, null, "pkey")
                + " PRIMARY KEY(app_id, created_at_time),"
                + "CONSTRAINT " + Utils.getConstraintName(schema, accessTokenSigningKeysTable, "app_id", "fkey")
                + " FOREIGN KEY (app_id)"
                + " REFERENCES " + Config.getConfig(start).getAppsTable() + "(app_id) ON DELETE CASCADE"
                + ");";
        // @formatter:on
    }

    // TODO: Add IF NOT EXISTS to prevent crash on dirty DB state from prior test failures
    public static String getQueryToCreateAppIdIndexForAccessTokenSigningKeysTable(Start start) {
        return "CREATE INDEX access_token_signing_keys_app_id_index ON "
                + Config.getConfig(start).getAccessTokenSigningKeysTable() + "(app_id);";
    }

    // TODO: Add IF NOT EXISTS to prevent crash on dirty DB state from prior test failures
    static String getQueryToCreateSessionExpiryIndex(Start start) {
        return "CREATE INDEX session_expiry_index ON "
                + Config.getConfig(start).getSessionInfoTable() + "(expires_at);";
    }

    static String getQueryToCreateSessionAppIdUserIdIndex(Start start) {
        return "CREATE INDEX IF NOT EXISTS session_info_user_id_app_id_index ON "
                + Config.getConfig(start).getSessionInfoTable() + "(user_id, app_id);";
    }

    @UnauditedAutoCommitWrite(justification = "legacy auto-commit domain write; convert to an audited *_Transaction write")
    public static void createNewSession(Start start, TenantIdentifier tenantIdentifier, String sessionHandle,
                                        String userId, String refreshTokenHash2,
                                        JsonObject userDataInDatabase, long expiry, JsonObject userDataInJWT,
                                        long createdAtTime, boolean useStaticKey)
            throws SQLException, StorageQueryException {
        String QUERY = "INSERT INTO " + getConfig(start).getSessionInfoTable()
                + "(app_id, tenant_id, session_handle, user_id, refresh_token_hash_2, session_data, expires_at,"
                + " jwt_user_payload, created_at_time, use_static_key)" + " VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

        update(start, QUERY, pst -> {
            pst.setString(1, tenantIdentifier.getAppId());
            pst.setString(2, tenantIdentifier.getTenantId());
            pst.setString(3, sessionHandle);
            pst.setString(4, userId);
            pst.setString(5, refreshTokenHash2);
            pst.setString(6, userDataInDatabase.toString());
            pst.setLong(7, expiry);
            pst.setString(8, userDataInJWT.toString());
            pst.setLong(9, createdAtTime);
            pst.setBoolean(10, useStaticKey);
        });
    }

    public static void createNewSession_Transaction(Start start, Connection con,
                                                    TenantIdentifier tenantIdentifier, String sessionHandle,
                                                    String userId, String refreshTokenHash2,
                                                    JsonObject userDataInDatabase, long expiry, JsonObject userDataInJWT,
                                                    long createdAtTime, boolean useStaticKey)
            throws SQLException, StorageQueryException {
        String QUERY = "INSERT INTO " + getConfig(start).getSessionInfoTable()
                + "(app_id, tenant_id, session_handle, user_id, refresh_token_hash_2, session_data, expires_at,"
                + " jwt_user_payload, created_at_time, use_static_key)" + " VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

        update(con, QUERY, pst -> {
            pst.setString(1, tenantIdentifier.getAppId());
            pst.setString(2, tenantIdentifier.getTenantId());
            pst.setString(3, sessionHandle);
            pst.setString(4, userId);
            pst.setString(5, refreshTokenHash2);
            pst.setString(6, userDataInDatabase.toString());
            pst.setLong(7, expiry);
            pst.setString(8, userDataInJWT.toString());
            pst.setLong(9, createdAtTime);
            pst.setBoolean(10, useStaticKey);
        });
    }

    /** One monotonic deadline for a standby session read, started before taking a pooled connection. */
    public static final class ReadDeadline {
        private final long deadlineNanos;

        public ReadDeadline(int timeoutMillis) {
            this.deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        }

        public int remainingMillis() throws SQLTimeoutException {
            long remainingMillis = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
            if (remainingMillis <= 0) {
                // A JDBC network timeout of zero would disable the timeout, not fail immediately.
                throw new SQLTimeoutException("PostgreSQL read-only session read timed out");
            }
            return (int) remainingMillis;
        }

        public void beforeRoundTrip(Connection con) throws SQLException {
            // pgjdbc sets SO_TIMEOUT synchronously; this covers a server or network that sends no response.
            // Use the Hikari proxy so a successful borrow resets this timeout when returned to the pool.
            con.setNetworkTimeout(Runnable::run, remainingMillis());
        }
    }

    public static SessionInfo getSessionInfo_Transaction(Start start, Connection con, TenantIdentifier tenantIdentifier,
                                                         String sessionHandle)
            throws SQLException, StorageQueryException {
        return getSessionInfo(start, con, tenantIdentifier, sessionHandle, userIdTableOf(start), true, null);
    }

    /**
     * The same as {@link #getSessionInfo_Transaction}, for a caller whose transaction does not lock the session row:
     * one that only reads, as a core in read-only mode does (see {@code Start.getSessionInfo}). All of it runs on
     * the caller's transaction, so it is one snapshot.
     */
    public static SessionInfo getSessionInfo_WithoutLock(Start start, Connection con, TenantIdentifier tenantIdentifier,
                                                         String sessionHandle, @Nullable ReadDeadline deadline)
            throws SQLException, StorageQueryException {
        return getSessionInfo(start, con, tenantIdentifier, sessionHandle, userIdTableOf(start), false, deadline);
    }

    private static String userIdTableOf(Start start) throws SQLException, StorageQueryException {
        if (Config.getConfig(start).getMigrationMode().readsFromNewTables()) {
            return getConfig(start).getAppIdToUserIdTable();
        }
        return getConfig(start).getUsersTable();
    }

    // lockRow: with "FOR UPDATE", for a refresh that may update the session after reading it. A transaction that
    // refuses writes refuses the lock as well, so a caller that only reads asks for the row without it.
    private static SessionInfo getSessionInfo(Start start, Connection con, TenantIdentifier tenantIdentifier,
                                              String sessionHandle, String userIdTable, boolean lockRow,
                                              @Nullable ReadDeadline deadline)
            throws SQLException, StorageQueryException {
        String QUERY =
                "SELECT session_handle, user_id, refresh_token_hash_2, session_data, " +
                        "expires_at, created_at_time, jwt_user_payload, use_static_key, " +
                        "prev_refresh_token_hash_2, refresh_token_rotated_at FROM " +
                        getConfig(start).getSessionInfoTable()
                        + " WHERE app_id = ? AND tenant_id = ? AND session_handle = ?" + (lockRow ? " FOR UPDATE" : "");
        if (deadline != null) {
            deadline.beforeRoundTrip(con);
        }
        SessionInfo sessionInfo = execute(con, QUERY, pst -> {
            pst.setString(1, tenantIdentifier.getAppId());
            pst.setString(2, tenantIdentifier.getTenantId());
            pst.setString(3, sessionHandle);
        }, result -> {
            if (result.next()) {
                return SessionInfoRowMapper.getInstance().mapOrThrow(result, false);
            }
            return null;
        });

        if (sessionInfo == null) {
            return null;
        }

        // one snapshot of the app's opt-out for the whole decision
        Start.UserIdMappingReads userIdMappingReads = start.getUserIdMappingReads(tenantIdentifier.toAppIdentifier());
        if (userIdMappingReads != Start.UserIdMappingReads.ALL) {
            // disable_user_id_mapping: the session's user id is a SuperTokens user id, so only its primary user id
            // is resolved, without reading userid_mapping.
            if (deadline != null) {
                deadline.beforeRoundTrip(con);
            }
            String primaryUserId = execute(con, "SELECT primary_or_recipe_user_id FROM " + userIdTable +
                    " WHERE app_id = ? AND user_id = ? LIMIT 1", pst -> {
                pst.setString(1, tenantIdentifier.getAppId());
                pst.setString(2, sessionInfo.recipeUserId);
            }, result -> {
                if (result.next()) {
                    return result.getString(1);
                }
                return null;
            });
            if (primaryUserId != null) {
                sessionInfo.userId = primaryUserId;
                return sessionInfo;
            }
            if (userIdMappingReads != Start.UserIdMappingReads.NONE_EXCEPT_PRE_FORCE_SESSIONS) {
                // a session of a user id that isn't a SuperTokens user (sessions don't need one)
                sessionInfo.userId = sessionInfo.recipeUserId;
                return sessionInfo;
            }
            // Under disable_user_id_mapping_force, a session created under an external id before force was turned
            // on. It keeps the user id it had then (for a linked login method, its primary user's), so it is
            // resolved through the mapping below, as before force.
        }

        QUERY = "SELECT external_user_id, 0 as o " +
                "FROM " + getConfig(start).getUserIdMappingTable() + " um2 " +
                "WHERE um2.app_id = ? AND um2.supertokens_user_id IN (" +
                    "SELECT primary_or_recipe_user_id " +
                    "FROM " + userIdTable + " " +
                    "WHERE app_id = ? AND user_id IN (" +
                        "SELECT user_id FROM (" +
                            "SELECT um1.supertokens_user_id as user_id, 0 as o1 " +
                            "FROM " + getConfig(start).getUserIdMappingTable() + " um1 " +
                            "WHERE um1.app_id = ? AND um1.external_user_id = ? " +
                            "UNION " +
                            "SELECT ?, 1 as o1 " +
                            "ORDER BY o1 ASC " +
                        ") uid1" +
                    ")" +
                ") " +
                "UNION " +
                "SELECT primary_or_recipe_user_id, 1 as o " +
                "FROM " + userIdTable + " " +
                "WHERE app_id = ? AND user_id IN (" +
                    "SELECT user_ID FROM (" +
                        "SELECT um1.supertokens_user_id as user_id, 0 as o2 " +
                        "FROM " + getConfig(start).getUserIdMappingTable() + " um1 " +
                        "WHERE um1.app_id = ? AND um1.external_user_id = ? " +
                        "UNION " +
                        "SELECT ?, 1 as o2 " +
                        "ORDER BY o2 ASC " +
                    ") uid2 " +
                ") " +
                "ORDER BY o ASC " +
                "LIMIT 1";

        if (deadline != null) {
            deadline.beforeRoundTrip(con);
        }
        String finalUserId = execute(con, QUERY, pst -> {
            pst.setString(1, tenantIdentifier.getAppId());
            pst.setString(2, tenantIdentifier.getAppId());
            pst.setString(3, tenantIdentifier.getAppId());
            pst.setString(4, sessionInfo.recipeUserId);
            pst.setString(5, sessionInfo.recipeUserId);
            pst.setString(6, tenantIdentifier.getAppId());
            pst.setString(7, tenantIdentifier.getAppId());
            pst.setString(8, sessionInfo.recipeUserId);
            pst.setString(9, sessionInfo.recipeUserId);
        }, result -> {
            if (result.next()) {
                return result.getString(1);
            }
            return sessionInfo.recipeUserId;
        });

        if (finalUserId != null) {
            sessionInfo.userId = finalUserId;
        }

        return sessionInfo;
    }

    public static void updateSessionInfo_Transaction(Start start, Connection con, TenantIdentifier tenantIdentifier,
                                                     String sessionHandle,
                                                     String refreshTokenHash2, String prevRefreshTokenHash2,
                                                     Long refreshTokenRotatedAt, long expiry, boolean useStaticKey)
            throws SQLException, StorageQueryException {
        String QUERY = "UPDATE " + getConfig(start).getSessionInfoTable()
                + " SET refresh_token_hash_2 = ?, prev_refresh_token_hash_2 = ?, refresh_token_rotated_at = ?,"
                + " expires_at = ?, use_static_key = ?"
                + " WHERE app_id = ? AND tenant_id = ? AND session_handle = ?";

        update(con, QUERY, pst -> {
            pst.setString(1, refreshTokenHash2);
            pst.setString(2, prevRefreshTokenHash2);
            if (refreshTokenRotatedAt == null) {
                pst.setNull(3, Types.BIGINT);
            } else {
                pst.setLong(3, refreshTokenRotatedAt);
            }
            pst.setLong(4, expiry);
            pst.setBoolean(5, useStaticKey);
            pst.setString(6, tenantIdentifier.getAppId());
            pst.setString(7, tenantIdentifier.getTenantId());
            pst.setString(8, sessionHandle);
        });
    }

    public static int getNumberOfSessions(Start start, TenantIdentifier tenantIdentifier)
            throws SQLException, StorageQueryException {
        String QUERY = "SELECT count(*) as num FROM " + getConfig(start).getSessionInfoTable()
                + " WHERE app_id = ? AND tenant_id = ?";

        return execute(start, QUERY, pst -> {
            pst.setString(1, tenantIdentifier.getAppId());
            pst.setString(2, tenantIdentifier.getTenantId());
        }, result -> {
            if (result.next()) {
                return result.getInt("num");
            }
            throw new SQLException("Should not have come here.");
        });
    }

    @UnauditedAutoCommitWrite(justification = "legacy auto-commit domain write; convert to an audited *_Transaction write")
    public static int deleteSession(Start start, TenantIdentifier tenantIdentifier, String[] sessionHandles)
            throws SQLException, StorageQueryException {
        if (sessionHandles.length == 0) {
            return 0;
        }
        return update(start, getDeleteSessionQuery(start, sessionHandles.length),
                deleteSessionSetter(tenantIdentifier, sessionHandles));
    }

    // Transaction-aware twin of deleteSession: same delete run on the caller's connection, so it commits or rolls
    // back with the caller's transaction.
    public static int deleteSession_Transaction(Connection sqlCon, Start start, TenantIdentifier tenantIdentifier,
                                                String[] sessionHandles)
            throws SQLException, StorageQueryException {
        if (sessionHandles.length == 0) {
            return 0;
        }
        return update(sqlCon, getDeleteSessionQuery(start, sessionHandles.length),
                deleteSessionSetter(tenantIdentifier, sessionHandles));
    }

    private static String getDeleteSessionQuery(Start start, int numberOfSessionHandles) {
        StringBuilder QUERY = new StringBuilder(
                "DELETE FROM " + Config.getConfig(start).getSessionInfoTable()
                        + " WHERE app_id = ? AND tenant_id = ? AND session_handle IN (");
        for (int i = 0; i < numberOfSessionHandles; i++) {
            if (i == numberOfSessionHandles - 1) {
                QUERY.append("?)");
            } else {
                QUERY.append("?, ");
            }
        }
        return QUERY.toString();
    }

    private static PreparedStatementValueSetter deleteSessionSetter(TenantIdentifier tenantIdentifier,
                                                                    String[] sessionHandles) {
        return pst -> {
            pst.setString(1, tenantIdentifier.getAppId());
            pst.setString(2, tenantIdentifier.getTenantId());
            for (int i = 0; i < sessionHandles.length; i++) {
                pst.setString(i + 3, sessionHandles[i]);
            }
        };
    }

    @UnauditedAutoCommitWrite(justification = "legacy auto-commit domain write; convert to an audited *_Transaction write")
    public static void deleteSessionsOfUser(Start start, AppIdentifier appIdentifier, String userId)
            throws SQLException, StorageQueryException {
        String QUERY = "DELETE FROM " + getConfig(start).getSessionInfoTable()
                + " WHERE app_id = ? AND user_id = ?";

        update(start, QUERY.toString(), pst -> {
            pst.setString(1, appIdentifier.getAppId());
            pst.setString(2, userId);
        });
    }

    public static void deleteSessionsOfUser_Transaction(Connection sqlCon, Start start, AppIdentifier appIdentifier,
                                                        String userId)
            throws SQLException, StorageQueryException {
        String QUERY = "DELETE FROM " + getConfig(start).getSessionInfoTable()
                + " WHERE app_id = ? AND user_id = ?";

        update(sqlCon, QUERY.toString(), pst -> {
            pst.setString(1, appIdentifier.getAppId());
            pst.setString(2, userId);
        });
    }

    @UnauditedAutoCommitWrite(justification = "legacy auto-commit domain write; convert to an audited *_Transaction write")
    public static boolean deleteSessionsOfUser(Start start, TenantIdentifier tenantIdentifier, String userId)
            throws SQLException, StorageQueryException {
        String QUERY = "DELETE FROM " + getConfig(start).getSessionInfoTable()
                + " WHERE app_id = ? AND tenant_id = ? AND user_id = ?";

        int numRows = update(start, QUERY.toString(), pst -> {
            pst.setString(1, tenantIdentifier.getAppId());
            pst.setString(2, tenantIdentifier.getTenantId());
            pst.setString(3, userId);
        });
        return numRows > 0;
    }

    public static String[] getAllNonExpiredSessionHandlesForUser(Start start, TenantIdentifier tenantIdentifier,
                                                                 String userId)
            throws SQLException, StorageQueryException {
        return execute(start, getAllNonExpiredSessionHandlesForUserQuery(start),
                allNonExpiredSessionHandlesForUserSetter(tenantIdentifier, userId),
                SessionQueries::sessionHandlesFromResult);
    }

    // Transaction-aware twin of getAllNonExpiredSessionHandlesForUser: same read run on the caller's connection, so
    // it sees the caller's uncommitted writes.
    public static String[] getAllNonExpiredSessionHandlesForUser_Transaction(Connection sqlCon, Start start,
                                                                             TenantIdentifier tenantIdentifier,
                                                                             String userId)
            throws SQLException, StorageQueryException {
        return execute(sqlCon, getAllNonExpiredSessionHandlesForUserQuery(start),
                allNonExpiredSessionHandlesForUserSetter(tenantIdentifier, userId),
                SessionQueries::sessionHandlesFromResult);
    }

    private static String getAllNonExpiredSessionHandlesForUserQuery(Start start) {
        return "SELECT session_handle FROM " + getConfig(start).getSessionInfoTable()
                + " WHERE app_id = ? AND tenant_id = ? AND user_id = ? AND expires_at >= ?";
    }

    private static PreparedStatementValueSetter allNonExpiredSessionHandlesForUserSetter(
            TenantIdentifier tenantIdentifier, String userId) {
        return pst -> {
            pst.setString(1, tenantIdentifier.getAppId());
            pst.setString(2, tenantIdentifier.getTenantId());
            pst.setString(3, userId);
            pst.setLong(4, currentTimeMillis());
        };
    }

    private static String[] sessionHandlesFromResult(ResultSet result) throws SQLException {
        List<String> temp = new ArrayList<>();
        while (result.next()) {
            temp.add(result.getString("session_handle"));
        }
        String[] finalResult = new String[temp.size()];
        for (int i = 0; i < temp.size(); i++) {
            finalResult[i] = temp.get(i);
        }
        return finalResult;
    }

    public static boolean doesNonExpiredSessionExistForUser(Start start, AppIdentifier appIdentifier, String userId)
            throws SQLException, StorageQueryException {
        // existence check only: must not load the user's session handles, which can number in the
        // hundreds of thousands for long-lived / never-revoked sessions.
        String QUERY = "SELECT 1 FROM " + getConfig(start).getSessionInfoTable()
                + " WHERE app_id = ? AND user_id = ? AND expires_at >= ? LIMIT 1";

        return execute(start, QUERY, pst -> {
            pst.setString(1, appIdentifier.getAppId());
            pst.setString(2, userId);
            pst.setLong(3, currentTimeMillis());
        }, ResultSet::next);
    }

    public static String[] getAllNonExpiredSessionHandlesForUser(Start start, AppIdentifier appIdentifier,
                                                                 String userId)
            throws SQLException, StorageQueryException {
        String QUERY = "SELECT session_handle FROM " + getConfig(start).getSessionInfoTable()
                + " WHERE app_id = ? AND user_id = ? AND expires_at >= ?";

        return execute(start, QUERY, pst -> {
            pst.setString(1, appIdentifier.getAppId());
            pst.setString(2, userId);
            pst.setLong(3, currentTimeMillis());
        }, result -> {
            List<String> temp = new ArrayList<>();
            while (result.next()) {
                temp.add(result.getString("session_handle"));
            }
            String[] finalResult = new String[temp.size()];
            for (int i = 0; i < temp.size(); i++) {
                finalResult[i] = temp.get(i);
            }
            return finalResult;
        });
    }

    public static Map<String, List<String>> getAllNonExpiredSessionHandlesForUsers(Start start, AppIdentifier appIdentifier,
                                                                          List<String> userIds)
            throws SQLException, StorageQueryException {
        if(userIds == null || userIds.isEmpty()){
            return new HashMap<>();
        }
        String QUERY = "SELECT user_id, session_handle FROM " + getConfig(start).getSessionInfoTable()
                + " WHERE app_id = ? AND expires_at >= ? AND user_id IN ( " + Utils.generateCommaSeperatedQuestionMarks(userIds.size()) + " )";

        return execute(start, QUERY, pst -> {
            pst.setString(1, appIdentifier.getAppId());
            pst.setLong(2, currentTimeMillis());
            for(int i = 0; i < userIds.size() ; i++){
                pst.setString(3 + i, userIds.get(i));
            }
        }, result -> {
            Map<String, List<String>> temp = new HashMap<>();
            while (result.next()) {
                String userId = result.getString("user_id");
                if(!temp.containsKey(userId)){
                    temp.put(userId, new ArrayList<>());
                }
                temp.get(userId).add(result.getString("session_handle"));
            }
            return temp;
        });
    }

    @AtomicAutoCommitWrite(justification = "time-based cleanup sweep; single auto-commit DELETE with nothing to be atomic with")
    public static void deleteAllExpiredSessions(Start start) throws SQLException, StorageQueryException {
        String QUERY = "DELETE FROM " + getConfig(start).getSessionInfoTable() + " WHERE expires_at <= ?";

        update(start, QUERY, pst -> pst.setLong(1, currentTimeMillis()));
    }

    @UnauditedAutoCommitWrite(justification = "legacy auto-commit domain write; convert to an audited *_Transaction write")
    public static int updateSession(Start start, TenantIdentifier tenantIdentifier, String sessionHandle,
                                    @Nullable JsonObject sessionData,
                                    @Nullable JsonObject jwtPayload) throws SQLException, StorageQueryException {

        if (sessionData == null && jwtPayload == null) {
            throw new SQLException("sessionData and jwtPayload are null when updating session info");
        }

        String QUERY = "UPDATE " + Config.getConfig(start).getSessionInfoTable() + " SET";
        boolean somethingBefore = false;
        if (sessionData != null) {
            QUERY += " session_data = ?";
            somethingBefore = true;
        }
        if (jwtPayload != null) {
            QUERY += (somethingBefore ? "," : "") + " jwt_user_payload = ?";
        }
        QUERY += " WHERE app_id = ? AND tenant_id = ? AND session_handle = ?";

        return update(start, QUERY, pst -> {
            int currIndex = 1;
            if (sessionData != null) {
                pst.setString(currIndex, sessionData.toString());
                currIndex++;
            }
            if (jwtPayload != null) {
                pst.setString(currIndex, jwtPayload.toString());
                currIndex++;
            }
            pst.setString(currIndex++, tenantIdentifier.getAppId());
            pst.setString(currIndex++, tenantIdentifier.getTenantId());
            pst.setString(currIndex, sessionHandle);
        });
    }

    public static SessionInfo getSession(Start start, TenantIdentifier tenantIdentifier, String sessionHandle)
            throws SQLException, StorageQueryException {
        if (Config.getConfig(start).getMigrationMode().readsFromNewTables()) {
            return getSession_new(start, tenantIdentifier, sessionHandle);
        }
        return getSession_legacy(start, tenantIdentifier, sessionHandle);
    }

    private static SessionInfo getSession_legacy(Start start, TenantIdentifier tenantIdentifier, String sessionHandle)
            throws SQLException, StorageQueryException {
        return getSession_impl(start, tenantIdentifier, sessionHandle, getConfig(start).getUsersTable());
    }

    private static SessionInfo getSession_new(Start start, TenantIdentifier tenantIdentifier, String sessionHandle)
            throws SQLException, StorageQueryException {
        return getSession_impl(start, tenantIdentifier, sessionHandle, getConfig(start).getAppIdToUserIdTable());
    }

    private static SessionInfo getSession_impl(Start start, TenantIdentifier tenantIdentifier, String sessionHandle,
                                                String userIdTable)
            throws SQLException, StorageQueryException {
        String QUERY =
                "SELECT sess.session_handle, sess.user_id, sess.refresh_token_hash_2, sess.session_data, sess" +
                        ".expires_at, "
                        +
                        "sess.created_at_time, sess.jwt_user_payload, sess.use_static_key, " +
                        "sess.prev_refresh_token_hash_2, sess.refresh_token_rotated_at, users" +
                        ".primary_or_recipe_user_id FROM " +
                        getConfig(start).getSessionInfoTable()
                        + " AS sess LEFT JOIN " + userIdTable +
                        " as users ON sess.app_id = users.app_id AND sess.user_id = users.user_id WHERE sess.app_id =" +
                        " ? AND " +
                        "sess.tenant_id = ? AND sess.session_handle = ?";
        return execute(start, QUERY, pst -> {
            pst.setString(1, tenantIdentifier.getAppId());
            pst.setString(2, tenantIdentifier.getTenantId());
            pst.setString(3, sessionHandle);
        }, result -> {
            if (result.next()) {
                return SessionInfoRowMapper.getInstance().mapOrThrow(result, true);
            }
            return null;
        });
    }

    public static void addAccessTokenSigningKey_Transaction(Start start, Connection con, AppIdentifier appIdentifier,
                                                            long createdAtTime,
                                                            String value) throws SQLException, StorageQueryException {
        String QUERY = "INSERT INTO " + getConfig(start).getAccessTokenSigningKeysTable()
                + "(app_id, created_at_time, value)"
                + " VALUES(?, ?, ?)";

        update(con, QUERY, pst -> {
            pst.setString(1, appIdentifier.getAppId());
            pst.setLong(2, createdAtTime);
            pst.setString(3, value);
        });
    }

    public static KeyValueInfo[] getAccessTokenSigningKeys_Transaction(Start start, Connection con,
                                                                       AppIdentifier appIdentifier)
            throws SQLException, StorageQueryException {
        // Blocking on purpose: every core notices the same rotation moment, so contention here is the norm,
        // not the exception. The try-variant would make each loser roll back the whole transaction and sleep
        // 10ms-3.26s in the deadlock-retry loop - while the core-side SigningKeys refresh may be holding a
        // monitor that all of the app's session traffic funnels through. Queuing in the database costs only
        // the winner's actual hold time, and the loser's SELECT below then sees the winner's committed key.
        io.supertokens.storage.postgresql.queries.Utils.takeAdvisoryLockBlocking(con,
                appIdentifier.getAppId() + "~" + getConfig(start).getAccessTokenSigningKeysTable());

        String QUERY = "SELECT * FROM " + getConfig(start).getAccessTokenSigningKeysTable()
                + " WHERE app_id = ?";

        return execute(con, QUERY, pst -> {
            pst.setString(1, appIdentifier.getAppId());
        }, result -> {
            List<KeyValueInfo> temp = new ArrayList<>();
            while (result.next()) {
                temp.add(AccessTokenSigningKeyRowMapper.getInstance().mapOrThrow(result));
            }
            KeyValueInfo[] finalResult = new KeyValueInfo[temp.size()];
            for (int i = 0; i < temp.size(); i++) {
                finalResult[i] = temp.get(i);
            }
            return finalResult;
        });
    }

    @AtomicAutoCommitWrite(justification = "time-based cleanup sweep; single auto-commit DELETE with nothing to be atomic with")
    public static void removeAccessTokenSigningKeysBefore(Start start, AppIdentifier appIdentifier, long time)
            throws SQLException, StorageQueryException {
        String QUERY = "DELETE FROM " + getConfig(start).getAccessTokenSigningKeysTable()
                + " WHERE app_id = ? AND created_at_time < ?";

        update(start, QUERY, pst -> {
            pst.setString(1, appIdentifier.getAppId());
            pst.setLong(2, time);
        });
    }

    static class SessionInfoRowMapper {
        public static final SessionInfoRowMapper INSTANCE = new SessionInfoRowMapper();

        private SessionInfoRowMapper() {
        }

        private static SessionInfoRowMapper getInstance() {
            return INSTANCE;
        }

        public SessionInfo mapOrThrow(ResultSet result, boolean hasPrimaryOrRecipeUserId) throws StorageQueryException {
            JsonParser jp = new JsonParser();
            // if result.getString("primary_or_recipe_user_id") is null, it will be handled by SessionInfo
            // constructor
            try {
                // Rotation state is nullable: a BIGINT NULL reads back as 0, so distinguish it via wasNull().
                Long refreshTokenRotatedAt = result.getLong("refresh_token_rotated_at");
                if (result.wasNull()) {
                    refreshTokenRotatedAt = null;
                }
                return new SessionInfo(result.getString("session_handle"),
                        hasPrimaryOrRecipeUserId ? result.getString("primary_or_recipe_user_id") :
                                result.getString("user_id"),
                        result.getString("user_id"),
                        result.getString("refresh_token_hash_2"),
                        result.getString("prev_refresh_token_hash_2"),
                        refreshTokenRotatedAt,
                        jp.parse(result.getString("session_data")).getAsJsonObject(),
                        result.getLong("expires_at"),
                        jp.parse(result.getString("jwt_user_payload")).getAsJsonObject(),
                        result.getLong("created_at_time"), result.getBoolean("use_static_key"));
            } catch (Exception e) {
                throw new StorageQueryException(e);
            }
        }
    }

    private static class AccessTokenSigningKeyRowMapper implements RowMapper<KeyValueInfo, ResultSet> {
        private static final AccessTokenSigningKeyRowMapper INSTANCE = new AccessTokenSigningKeyRowMapper();

        private AccessTokenSigningKeyRowMapper() {
        }

        private static AccessTokenSigningKeyRowMapper getInstance() {
            return INSTANCE;
        }

        @Override
        public KeyValueInfo map(ResultSet result) throws Exception {
            return new KeyValueInfo(result.getString("value"), result.getLong("created_at_time"));
        }
    }
}
