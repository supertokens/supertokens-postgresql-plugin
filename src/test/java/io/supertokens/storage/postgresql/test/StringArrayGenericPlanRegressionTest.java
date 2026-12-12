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

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.supertokens.Main;
import io.supertokens.ProcessState;
import io.supertokens.pluginInterface.STORAGE_TYPE;
import io.supertokens.storage.postgresql.ConnectionPool;
import io.supertokens.storage.postgresql.Start;
import io.supertokens.storage.postgresql.config.Config;
import io.supertokens.storageLayer.StorageLayer;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestRule;
import org.postgresql.PGStatement;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.junit.Assert.*;

/**
 * Generic-plan regression test for {@link io.supertokens.storage.postgresql.queries.Utils#setStringArray}.
 *
 * <p>{@link QueryIndexPrefixAuditTest} prepares extracted SQL via {@code PREPARE ... AS} with inferred
 * parameter types, so PostgreSQL infers {@code bpchar[]} for {@code CHAR(36)} keys regardless of what
 * {@code setStringArray} sends over JDBC. This test prepares statements through pgjdbc with
 * {@code prepareThreshold = 1} and {@code Utils.setStringArray}, then runs {@code EXPLAIN (FORMAT JSON)
 * EXECUTE} on the resulting server-side prepared statement under {@code plan_cache_mode = force_generic_plan}
 * against a seeded table so PostgreSQL plans with the exact wire parameter OIDs sent by {@code setStringArray}:
 * <ul>
 *   <li>{@code setStringArray} ({@code VARCHAR} array) prepares with {@code character varying[]} and keeps
 *       {@code app_id_to_user_id.user_id} ({@code CHAR(36)}) in an {@code Index Cond};</li>
 *   <li>a {@code TEXT} array control demotes {@code user_id} out of {@code Index Cond} into a
 *       {@code (user_id)::text = ANY (...)} filter (teeth); and</li>
 *   <li>the {@code unnest(?::varchar[], ?::varchar[])} tuple lookup from {@code ThirdPartyQueries} narrows
 *       {@code thirdparty_users} via its index under the generic plan.</li>
 * </ul>
 */
public class StringArrayGenericPlanRegressionTest {

    @Rule
    public TestRule watchman = Utils.getOnFailure();

    private static final int SEED_ROWS = 10_000;

    @AfterClass
    public static void afterTesting() {
        Utils.afterTesting();
    }

    @Before
    public void beforeEach() {
        Utils.reset();
    }

    @Test
    public void testSetStringArrayUsesIndexOnChar36KeyUnderGenericPlan() throws Exception {
        String[] args = {"../"};
        TestingProcessManager.TestingProcess process = TestingProcessManager.start(args, false);
        process.startProcess();
        assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STARTED));
        try {
            Main main = process.getProcess();
            if (StorageLayer.getStorage(main).getType() != STORAGE_TYPE.SQL) {
                return;
            }
            Start storage = (Start) StorageLayer.getStorage(main);
            String appsTable = Config.getConfig(storage).getAppsTable();
            String tenantsTable = Config.getConfig(storage).getTenantsTable();
            String appIdToUserIdTable = Config.getConfig(storage).getAppIdToUserIdTable();
            String thirdPartyUsersTable = Config.getConfig(storage).getThirdPartyUsersTable();
            String usersTable = Config.getConfig(storage).getUsersTable();

            String u1 = UUID.randomUUID().toString();
            String u2 = UUID.randomUUID().toString();

            try (Connection con = ConnectionPool.getConnection(storage)) {
                con.setAutoCommit(true);
                try {
                    seedRows(con, appsTable, tenantsTable, appIdToUserIdTable, usersTable, thirdPartyUsersTable);

                    exec(con, "SET plan_cache_mode = force_generic_plan");
                    exec(con, "SET max_parallel_workers_per_gather = 0");

                    String charKeyQuery = "SELECT user_id FROM " + appIdToUserIdTable
                            + " WHERE app_id = ? AND user_id = ANY(?)";

                    // 1. Positive case: Utils.setStringArray binds character varying[] and keeps user_id in Index Cond.
                    PreparedExplain varcharResult = prepareViaJdbcAndExplainGeneric(con, charKeyQuery, 2, pst -> {
                        pst.setString(1, "public");
                        io.supertokens.storage.postgresql.queries.Utils.setStringArray(pst, 2, Arrays.asList(u1, u2));
                    });
                    assertTrue("Expected character varying[] parameter type, got: " + varcharResult.parameterTypes,
                            varcharResult.parameterTypes.contains("character varying[]"));
                    assertFalse("Prepared statement must not use text[], got: " + varcharResult.parameterTypes,
                            varcharResult.parameterTypes.contains("text[]"));

                    List<JsonObject> varcharScans = collectScans(varcharResult.plan, "app_id_to_user_id");
                    assertFalse("Expected a scan node on app_id_to_user_id: " + varcharResult.plan,
                            varcharScans.isEmpty());
                    for (JsonObject scan : varcharScans) {
                        String nodeType = str(scan, "Node Type");
                        assertTrue("Expected index scan on app_id_to_user_id, got " + nodeType + ": "
                                + varcharResult.plan, nodeType.contains("Index"));
                        String indexCond = str(scan, "Index Cond");
                        assertTrue("Expected Index Cond to narrow on user_id, got: " + indexCond,
                                indexCond.contains("user_id"));
                        assertFalse("Unexpected text-cast Filter on user_id: " + str(scan, "Filter"),
                                str(scan, "Filter").contains("::text"));
                    }

                    // 2. Teeth (negative control): a TEXT array drops user_id out of Index Cond into a ::text Filter.
                    PreparedExplain textResult = prepareViaJdbcAndExplainGeneric(con, charKeyQuery, 2, pst -> {
                        pst.setString(1, "public");
                        pst.setArray(2, con.createArrayOf("TEXT", new String[]{u1, u2}));
                    });
                    assertTrue("Expected text[] parameter type in negative control, got: " + textResult.parameterTypes,
                            textResult.parameterTypes.contains("text[]"));

                    List<JsonObject> textScans = collectScans(textResult.plan, "app_id_to_user_id");
                    assertFalse("Expected a scan node on app_id_to_user_id: " + textResult.plan, textScans.isEmpty());
                    boolean textPlanDropsUserIdFromIndex = textScans.stream().anyMatch(scan ->
                            !str(scan, "Index Cond").contains("user_id")
                                    && str(scan, "Filter").contains("user_id")
                                    && str(scan, "Filter").contains("::text"));
                    assertTrue("Expected TEXT array control to demote user_id to a ::text Filter, got: "
                            + textResult.plan, textPlanDropsUserIdFromIndex);

                    // 3. Tuple unnest shape from ThirdPartyQueries with setStringArray.
                    String tupleQuery = "SELECT DISTINCT all_users.primary_or_recipe_user_id AS user_id "
                            + "FROM " + thirdPartyUsersTable + " AS tp"
                            + " JOIN " + usersTable + " AS all_users"
                            + " ON tp.app_id = all_users.app_id AND tp.user_id = all_users.user_id"
                            + " WHERE tp.app_id = ? AND (tp.third_party_id, tp.third_party_user_id) IN"
                            + " (SELECT * FROM unnest(?::varchar[], ?::varchar[]))";
                    PreparedExplain tupleResult = prepareViaJdbcAndExplainGeneric(con, tupleQuery, 3, pst -> {
                        pst.setString(1, "public");
                        io.supertokens.storage.postgresql.queries.Utils.setStringArray(pst, 2,
                                new String[]{"google", "github"});
                        io.supertokens.storage.postgresql.queries.Utils.setStringArray(pst, 3,
                                new String[]{"tp-user-1", "tp-user-2"});
                    });
                    List<JsonObject> tpScans = collectScans(tupleResult.plan, "thirdparty_users");
                    assertFalse("Expected a scan node on thirdparty_users: " + tupleResult.plan, tpScans.isEmpty());
                    boolean tpUsesIndex = tpScans.stream().anyMatch(scan ->
                            str(scan, "Node Type").contains("Index")
                                    && str(scan, "Index Cond").contains("third_party_user_id"));
                    assertTrue("Expected index scan narrowing on third_party_user_id, got: " + tupleResult.plan,
                            tpUsesIndex);
                } finally {
                    exec(con, "DEALLOCATE ALL");
                    exec(con, "RESET ALL");
                }
            }
        } finally {
            process.kill();
            assertNotNull(process.checkOrWaitForEvent(ProcessState.PROCESS_STATE.STOPPED));
        }
    }

    @FunctionalInterface
    private interface Binder {
        void bind(PreparedStatement pst) throws SQLException;
    }

    private record PreparedExplain(String parameterTypes, JsonObject plan) {
    }

    private static void seedRows(Connection con, String appsTable, String tenantsTable, String appIdToUserIdTable,
                                 String usersTable, String thirdPartyUsersTable) throws SQLException {
        exec(con, "INSERT INTO " + appsTable + " (app_id) VALUES ('public') ON CONFLICT DO NOTHING");
        exec(con, "INSERT INTO " + tenantsTable + " (app_id, tenant_id) VALUES ('public', 'public') ON CONFLICT DO NOTHING");
        exec(con, "INSERT INTO " + appIdToUserIdTable
                + " (app_id, user_id, recipe_id, primary_or_recipe_user_id, is_linked_or_is_a_primary_user,"
                + " time_joined, primary_or_recipe_user_time_joined)"
                + " SELECT 'public', md5(g::text) || '0000', 'thirdparty', md5(g::text) || '0000', false, g, g"
                + " FROM generate_series(1, " + SEED_ROWS + ") g");
        exec(con, "INSERT INTO " + usersTable
                + " (app_id, tenant_id, user_id, primary_or_recipe_user_id, is_linked_or_is_a_primary_user,"
                + " recipe_id, time_joined, primary_or_recipe_user_time_joined)"
                + " SELECT 'public', 'public', md5(g::text) || '0000', md5(g::text) || '0000', false,"
                + " 'thirdparty', g, g"
                + " FROM generate_series(1, " + SEED_ROWS + ") g");
        exec(con, "INSERT INTO " + thirdPartyUsersTable
                + " (app_id, third_party_id, third_party_user_id, user_id, email, time_joined)"
                + " SELECT 'public', 'google', 'tp-user-' || g::text, md5(g::text) || '0000',"
                + " 'u' || g::text || '@example.com', g"
                + " FROM generate_series(1, " + SEED_ROWS + ") g");
        exec(con, "ANALYZE " + appIdToUserIdTable);
        exec(con, "ANALYZE " + usersTable);
        exec(con, "ANALYZE " + thirdPartyUsersTable);
    }

    /**
     * Executes {@code sql} once through a pgjdbc {@link PreparedStatement} with {@code prepareThreshold = 1} so
     * PostgreSQL registers the real server-side prepared statement with the JDBC-bound parameter OIDs, then runs
     * {@code EXPLAIN (FORMAT JSON) EXECUTE} on that statement with {@code NULL} arguments under
     * {@code plan_cache_mode = force_generic_plan}.
     */
    private static PreparedExplain prepareViaJdbcAndExplainGeneric(Connection con, String sql, int paramCount,
                                                                   Binder binder) throws SQLException {
        exec(con, "DEALLOCATE ALL");
        // Keep the statement open while we query pg_prepared_statements and EXPLAIN EXECUTE it so pgjdbc
        // does not deallocate the server-side statement before EXPLAIN runs.
        try (PreparedStatement pst = con.prepareStatement(sql)) {
            pst.unwrap(PGStatement.class).setPrepareThreshold(1);
            binder.bind(pst);
            try (ResultSet rs = pst.executeQuery()) {
                while (rs.next()) {
                    // drain
                }
            }

            String stmtName = null;
            String paramTypes = null;
            try (Statement st = con.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT name, parameter_types::text FROM pg_prepared_statements "
                                 + "ORDER BY prepare_time DESC LIMIT 1")) {
                if (rs.next()) {
                    stmtName = rs.getString(1);
                    paramTypes = rs.getString(2);
                }
            }
            assertNotNull("Expected pgjdbc to register a server-side prepared statement in pg_prepared_statements",
                    stmtName);

            String nullArgs = String.join(", ", Collections.nCopies(paramCount, "NULL"));
            try (Statement st = con.createStatement();
                 ResultSet rs = st.executeQuery(
                         "EXPLAIN (FORMAT JSON) EXECUTE \"" + stmtName + "\"(" + nullArgs + ")")) {
                assertTrue("Expected EXPLAIN output row", rs.next());
                JsonArray arr = new JsonParser().parse(rs.getString(1)).getAsJsonArray();
                JsonObject plan = arr.get(0).getAsJsonObject().getAsJsonObject("Plan");
                return new PreparedExplain(paramTypes, plan);
            }
        }
    }

    private static List<JsonObject> collectScans(JsonObject node, String relationName) {
        List<JsonObject> out = new ArrayList<>();
        walkScans(node, relationName, out);
        return out;
    }

    private static void walkScans(JsonObject node, String relationName, List<JsonObject> out) {
        if (relationName.equals(str(node, "Relation Name"))) {
            out.add(node);
        }
        if (node.has("Plans")) {
            JsonArray children = node.getAsJsonArray("Plans");
            for (int i = 0; i < children.size(); i++) {
                walkScans(children.get(i).getAsJsonObject(), relationName, out);
            }
        }
    }

    private static String str(JsonObject node, String field) {
        return node.has(field) && !node.get(field).isJsonNull() ? node.get(field).getAsString() : "";
    }

    private static void exec(Connection con, String sql) throws SQLException {
        try (Statement st = con.createStatement()) {
            st.execute(sql);
        }
    }
}
