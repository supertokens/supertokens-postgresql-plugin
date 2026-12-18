/*
 *    Copyright (c) 2023, VRAI Labs and/or its affiliates. All rights reserved.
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
import io.supertokens.pluginInterface.exceptions.StorageQueryException;
import io.supertokens.pluginInterface.exceptions.StorageTransactionLogicException;
import io.supertokens.pluginInterface.multitenancy.TenantConfig;
import io.supertokens.pluginInterface.multitenancy.TenantIdentifier;
import io.supertokens.pluginInterface.multitenancy.ThirdPartyConfig;
import io.supertokens.pluginInterface.multitenancy.exceptions.TenantOrAppNotFoundException;
import io.supertokens.storage.postgresql.Start;
import io.supertokens.storage.postgresql.config.Config;
import io.supertokens.storage.postgresql.queries.multitenancy.MfaSqlHelper;
import io.supertokens.storage.postgresql.queries.multitenancy.TenantConfigSQLHelper;
import io.supertokens.storage.postgresql.queries.multitenancy.ThirdPartyProviderClientSQLHelper;
import io.supertokens.storage.postgresql.queries.multitenancy.ThirdPartyProviderSQLHelper;
import io.supertokens.storage.postgresql.queries.utils.JsonUtils;
import io.supertokens.storage.postgresql.utils.Utils;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

import static io.supertokens.storage.postgresql.QueryExecutorTemplate.execute;
import static io.supertokens.storage.postgresql.QueryExecutorTemplate.update;
import static io.supertokens.storage.postgresql.config.Config.getConfig;
import io.supertokens.storage.postgresql.annotations.UnauditedAutoCommitWrite;

public class MultitenancyQueries {
    public static boolean simulateErrorInAddingTenantIdInTargetStorage_forTesting = false;

    static String getQueryToCreateTenantConfigsTable(Start start) {
        String schema = Config.getConfig(start).getTableSchema();
        String tenantConfigsTable = Config.getConfig(start).getTenantConfigsTable();
        // @formatter:off
        return "CREATE TABLE IF NOT EXISTS " + tenantConfigsTable + " ("
                + "connection_uri_domain VARCHAR(256) DEFAULT '',"
                + "app_id VARCHAR(64) DEFAULT 'public',"
                + "tenant_id VARCHAR(64) DEFAULT 'public',"
                + "core_config TEXT,"
                + "email_password_enabled BOOLEAN,"
                + "passwordless_enabled BOOLEAN,"
                + "third_party_enabled BOOLEAN,"
                + "is_first_factors_null BOOLEAN,"
                + "CONSTRAINT " + Utils.getConstraintName(schema, tenantConfigsTable, null, "pkey") +
                " PRIMARY KEY (connection_uri_domain, app_id, tenant_id)"
                + ");";
        // @formatter:on
    }

    static String getQueryToCreateTenantThirdPartyProvidersTable(Start start) {
        String schema = Config.getConfig(start).getTableSchema();
        String tenantThirdPartyProvidersTable = Config.getConfig(start).getTenantThirdPartyProvidersTable();
        // @formatter:off
        return "CREATE TABLE IF NOT EXISTS " + tenantThirdPartyProvidersTable + " ("
                + "connection_uri_domain VARCHAR(256) DEFAULT '',"
                + "app_id VARCHAR(64) DEFAULT 'public',"
                + "tenant_id VARCHAR(64) DEFAULT 'public',"
                + "third_party_id VARCHAR(28) NOT NULL,"
                + "name VARCHAR(64),"
                + "authorization_endpoint TEXT,"
                + "authorization_endpoint_query_params TEXT,"
                + "token_endpoint TEXT,"
                + "token_endpoint_body_params TEXT,"
                + "user_info_endpoint TEXT,"
                + "user_info_endpoint_query_params TEXT,"
                + "user_info_endpoint_headers TEXT,"
                + "jwks_uri TEXT,"
                + "oidc_discovery_endpoint TEXT,"
                + "require_email BOOLEAN,"
                + "user_info_map_from_id_token_payload_user_id VARCHAR(64),"
                + "user_info_map_from_id_token_payload_email VARCHAR(64),"
                + "user_info_map_from_id_token_payload_email_verified VARCHAR(64),"
                + "user_info_map_from_user_info_endpoint_user_id VARCHAR(64),"
                + "user_info_map_from_user_info_endpoint_email VARCHAR(64),"
                + "user_info_map_from_user_info_endpoint_email_verified VARCHAR(64),"
                + "CONSTRAINT " + Utils.getConstraintName(schema, tenantThirdPartyProvidersTable, null, "pkey") +
                " PRIMARY KEY (connection_uri_domain, app_id, tenant_id, third_party_id),"
                + "CONSTRAINT " + Utils.getConstraintName(schema, tenantThirdPartyProvidersTable, "tenant_id", "fkey")
                + " FOREIGN KEY(connection_uri_domain, app_id, tenant_id)"
                + " REFERENCES " + Config.getConfig(start).getTenantConfigsTable() +
                " (connection_uri_domain, app_id, tenant_id) ON DELETE CASCADE"
                + ");";
        // @formatter:on
    }

    public static String getQueryToCreateTenantIdIndexForTenantThirdPartyProvidersTable(Start start) {
        return "CREATE INDEX IF NOT EXISTS tenant_thirdparty_providers_tenant_id_index ON "
                + getConfig(start).getTenantThirdPartyProvidersTable() + " (connection_uri_domain, app_id, tenant_id);";
    }

    static String getQueryToCreateTenantThirdPartyProviderClientsTable(Start start) {
        String schema = Config.getConfig(start).getTableSchema();
        String tenantThirdPartyProvidersTable = Config.getConfig(start).getTenantThirdPartyProviderClientsTable();
        return "CREATE TABLE IF NOT EXISTS " + tenantThirdPartyProvidersTable + " ("
                + "connection_uri_domain VARCHAR(256) DEFAULT '',"
                + "app_id VARCHAR(64) DEFAULT 'public',"
                + "tenant_id VARCHAR(64) DEFAULT 'public',"
                + "third_party_id VARCHAR(28) NOT NULL,"
                + "client_type VARCHAR(64) NOT NULL DEFAULT '',"
                + "client_id VARCHAR(256) NOT NULL,"
                + "client_secret TEXT,"
                + "scope VARCHAR(128)[],"
                + "force_pkce BOOLEAN,"
                + "additional_config TEXT,"
                + "CONSTRAINT " + Utils.getConstraintName(schema, tenantThirdPartyProvidersTable, null, "pkey") +
                " PRIMARY KEY (connection_uri_domain, app_id, tenant_id, third_party_id, client_type),"
                + "CONSTRAINT " +
                Utils.getConstraintName(schema, tenantThirdPartyProvidersTable, "third_party_id", "fkey")
                + " FOREIGN KEY(connection_uri_domain, app_id, tenant_id, third_party_id)"
                + " REFERENCES " + Config.getConfig(start).getTenantThirdPartyProvidersTable() +
                " (connection_uri_domain, app_id, tenant_id, third_party_id) ON DELETE CASCADE"
                + ");";
    }

    public static String getQueryToCreateThirdPartyIdIndexForTenantThirdPartyProviderClientsTable(Start start) {
        return "CREATE INDEX IF NOT EXISTS tenant_thirdparty_provider_clients_third_party_id_index ON "
                + getConfig(start).getTenantThirdPartyProviderClientsTable() +
                " (connection_uri_domain, app_id, tenant_id, third_party_id);";
    }

    public static String getQueryToCreateFirstFactorsTable(Start start) {
        String schema = Config.getConfig(start).getTableSchema();
        String tableName = Config.getConfig(start).getTenantFirstFactorsTable();
        // @formatter:off
        return "CREATE TABLE IF NOT EXISTS " + tableName + " ("
                + "connection_uri_domain VARCHAR(256) DEFAULT '',"
                + "app_id VARCHAR(64) DEFAULT 'public',"
                + "tenant_id VARCHAR(64) DEFAULT 'public',"
                + "factor_id VARCHAR(128),"
                + "CONSTRAINT " + Utils.getConstraintName(schema, tableName, null, "pkey")
                + " PRIMARY KEY (connection_uri_domain, app_id, tenant_id, factor_id),"
                + "CONSTRAINT " + Utils.getConstraintName(schema, tableName, "tenant_id", "fkey")
                + " FOREIGN KEY (connection_uri_domain, app_id, tenant_id)"
                + " REFERENCES " + Config.getConfig(start).getTenantConfigsTable() +
                " (connection_uri_domain, app_id, tenant_id) ON DELETE CASCADE"
                + ");";
        // @formatter:on
    }

    public static String getQueryToCreateTenantIdIndexForFirstFactorsTable(Start start) {
        return "CREATE INDEX IF NOT EXISTS tenant_first_factors_tenant_id_index ON "
                + getConfig(start).getTenantFirstFactorsTable() + " (connection_uri_domain, app_id, tenant_id);";
    }

    public static String getQueryToCreateRequiredSecondaryFactorsTable(Start start) {
        String schema = Config.getConfig(start).getTableSchema();
        String tableName = Config.getConfig(start).getTenantRequiredSecondaryFactorsTable();
        // @formatter:off
        return "CREATE TABLE IF NOT EXISTS " + tableName + " ("
                + "connection_uri_domain VARCHAR(256) DEFAULT '',"
                + "app_id VARCHAR(64) DEFAULT 'public',"
                + "tenant_id VARCHAR(64) DEFAULT 'public',"
                + "factor_id VARCHAR(128),"
                + "CONSTRAINT " + Utils.getConstraintName(schema, tableName, null, "pkey")
                + " PRIMARY KEY (connection_uri_domain, app_id, tenant_id, factor_id),"
                + "CONSTRAINT " + Utils.getConstraintName(schema, tableName, "tenant_id", "fkey")
                + " FOREIGN KEY (connection_uri_domain, app_id, tenant_id)"
                + " REFERENCES " + Config.getConfig(start).getTenantConfigsTable() +
                " (connection_uri_domain, app_id, tenant_id) ON DELETE CASCADE"
                + ");";
        // @formatter:on
    }

    public static String getQueryToCreateTenantIdIndexForRequiredSecondaryFactorsTable(Start start) {
        return "CREATE INDEX IF NOT EXISTS tenant_default_required_factor_ids_tenant_id_index ON "
                + getConfig(start).getTenantRequiredSecondaryFactorsTable() +
                " (connection_uri_domain, app_id, tenant_id);";
    }


    private static void executeCreateTenantQueries(Start start, Connection sqlCon, TenantConfig tenantConfig)
            throws SQLException, StorageQueryException {

        TenantConfigSQLHelper.create(start, sqlCon, tenantConfig);

        if (tenantConfig.thirdPartyConfig.providers != null) {
            for (ThirdPartyConfig.Provider provider : tenantConfig.thirdPartyConfig.providers) {
                ThirdPartyProviderSQLHelper.create(start, sqlCon, tenantConfig, provider);

                for (ThirdPartyConfig.ProviderClient providerClient : provider.clients) {
                    ThirdPartyProviderClientSQLHelper.create(start, sqlCon, tenantConfig, provider, providerClient);
                }
            }
        }

        MfaSqlHelper.createFirstFactors(start, sqlCon, tenantConfig.tenantIdentifier, tenantConfig.firstFactors);
        MfaSqlHelper.createRequiredSecondaryFactors(start, sqlCon, tenantConfig.tenantIdentifier,
                tenantConfig.requiredSecondaryFactors);
    }

    public static void createTenantConfig(Start start, TenantConfig tenantConfig)
            throws StorageQueryException, StorageTransactionLogicException {
        start.startTransaction(con -> {
            Connection sqlCon = (Connection) con.getConnection();
            {
                try {
                    executeCreateTenantQueries(start, sqlCon, tenantConfig);
                    sqlCon.commit();
                } catch (SQLException throwables) {
                    throw new StorageTransactionLogicException(throwables);
                }
            }

            return null;
        });
    }

    public static void createTenantConfig_Transaction(Start start, Connection sqlCon, TenantConfig tenantConfig)
            throws SQLException, StorageQueryException {
        executeCreateTenantQueries(start, sqlCon, tenantConfig);
    }

    public static boolean deleteTenantConfig_Transaction(Start start, Connection sqlCon,
                                                         TenantIdentifier tenantIdentifier) throws SQLException {
        String QUERY = "DELETE FROM " + getConfig(start).getTenantConfigsTable()
                + " WHERE connection_uri_domain = ? AND app_id = ? AND tenant_id = ?";

        int numRows = update(sqlCon, QUERY, pst -> {
            pst.setString(1, tenantIdentifier.getConnectionUriDomain());
            pst.setString(2, tenantIdentifier.getAppId());
            pst.setString(3, tenantIdentifier.getTenantId());
        });
        return numRows > 0;
    }

    @UnauditedAutoCommitWrite(justification = "legacy auto-commit domain write; convert to an audited *_Transaction write")
    public static boolean deleteTenantConfig(Start start, TenantIdentifier tenantIdentifier)
            throws StorageQueryException {
        try {
            String QUERY = "DELETE FROM " + getConfig(start).getTenantConfigsTable()
                    + " WHERE connection_uri_domain = ? AND app_id = ? AND tenant_id = ?";

            int numRows = update(start, QUERY, pst -> {
                pst.setString(1, tenantIdentifier.getConnectionUriDomain());
                pst.setString(2, tenantIdentifier.getAppId());
                pst.setString(3, tenantIdentifier.getTenantId());
            });

            return numRows > 0;

        } catch (SQLException throwables) {
            throw new StorageQueryException(throwables);
        }
    }

    public static void overwriteTenantConfig(Start start, TenantConfig tenantConfig)
            throws StorageQueryException, StorageTransactionLogicException {
        start.startTransaction(con -> {
            Connection sqlCon = (Connection) con.getConnection();
            try {
                overwriteTenantConfig_Transaction(start, sqlCon, tenantConfig);
                sqlCon.commit();
            } catch (SQLException throwables) {
                throw new StorageTransactionLogicException(throwables);
            } catch (TenantOrAppNotFoundException e) {
                throw new StorageTransactionLogicException(e);
            }
            return null;
        });
    }

    public static void overwriteTenantConfig_Transaction(Start start, Connection sqlCon, TenantConfig tenantConfig)
            throws SQLException, StorageQueryException, TenantOrAppNotFoundException {
        io.supertokens.storage.postgresql.queries.Utils.takeAdvisoryLock(sqlCon,
                getTenantConfigWriteLockKey(tenantConfig.tenantIdentifier));

        String QUERY = "DELETE FROM " + getConfig(start).getTenantConfigsTable()
                + " WHERE connection_uri_domain = ? AND app_id = ? AND tenant_id = ?;";
        int rowsAffected = update(sqlCon, QUERY, pst -> {
            pst.setString(1, tenantConfig.tenantIdentifier.getConnectionUriDomain());
            pst.setString(2, tenantConfig.tenantIdentifier.getAppId());
            pst.setString(3, tenantConfig.tenantIdentifier.getTenantId());
        });
        if (rowsAffected == 0) {
            throw new TenantOrAppNotFoundException(tenantConfig.tenantIdentifier);
        }

        executeCreateTenantQueries(start, sqlCon, tenantConfig);
    }

    // The lock a write of the tenant's config takes. It is a try-lock: a second writer fails with LockFailure, which
    // Start.startTransaction retries.
    private static String getTenantConfigWriteLockKey(TenantIdentifier tenantIdentifier) {
        return tenantIdentifier.getConnectionUriDomain() + "~" + tenantIdentifier.getAppId() + "~"
                + tenantIdentifier.getTenantId();
    }

    // The locks come first, so the query that follows (a new snapshot under READ COMMITTED) reads rows no write is
    // replacing. A row lock (FOR UPDATE) wouldn't do: a config write deletes and re-inserts the row, and a locking
    // read that waited on the deleted row would return nothing for it. One query for any number of tenants (the keys
    // go in as three arrays).
    public static Map<TenantIdentifier, JsonObject> getTenantCoreConfigs_Transaction(Start start, Connection sqlCon,
            Collection<TenantIdentifier> tenantIdentifiers, boolean lockAgainstConfigWrites)
            throws SQLException, StorageQueryException {
        Map<TenantIdentifier, JsonObject> coreConfigs = new HashMap<>();
        if (tenantIdentifiers.isEmpty()) {
            return coreConfigs;
        }
        if (lockAgainstConfigWrites) {
            for (TenantIdentifier tenantIdentifier : tenantIdentifiers) {
                io.supertokens.storage.postgresql.queries.Utils.takeAdvisoryLock(sqlCon,
                        getTenantConfigWriteLockKey(tenantIdentifier));
            }
        }
        String[] connectionUriDomains = new String[tenantIdentifiers.size()];
        String[] appIds = new String[tenantIdentifiers.size()];
        String[] tenantIds = new String[tenantIdentifiers.size()];
        int i = 0;
        for (TenantIdentifier tenantIdentifier : tenantIdentifiers) {
            connectionUriDomains[i] = tenantIdentifier.getConnectionUriDomain();
            appIds[i] = tenantIdentifier.getAppId();
            tenantIds[i] = tenantIdentifier.getTenantId();
            i++;
        }
        String QUERY = "SELECT connection_uri_domain, app_id, tenant_id, core_config FROM "
                + getConfig(start).getTenantConfigsTable()
                + " WHERE (connection_uri_domain, app_id, tenant_id) IN"
                + " (SELECT * FROM UNNEST(?::VARCHAR[], ?::VARCHAR[], ?::VARCHAR[]))";
        execute(sqlCon, QUERY, pst -> {
            pst.setArray(1, sqlCon.createArrayOf("VARCHAR", connectionUriDomains));
            pst.setArray(2, sqlCon.createArrayOf("VARCHAR", appIds));
            pst.setArray(3, sqlCon.createArrayOf("VARCHAR", tenantIds));
        }, result -> {
            while (result.next()) {
                coreConfigs.put(new TenantIdentifier(result.getString("connection_uri_domain"),
                                result.getString("app_id"), result.getString("tenant_id")),
                        JsonUtils.stringToJsonObject(result.getString("core_config")));
            }
            return null;
        });
        return coreConfigs;
    }

    public static TenantConfig[] getAllTenants(Start start) throws StorageQueryException {
        try {

            // Map TenantIdentifier -> thirdPartyId -> clientType
            HashMap<TenantIdentifier, HashMap<String, HashMap<String, ThirdPartyConfig.ProviderClient>>> providerClientsMap = ThirdPartyProviderClientSQLHelper.selectAll(
                    start);

            // Map (tenantIdentifier) -> thirdPartyId -> provider
            HashMap<TenantIdentifier, HashMap<String, ThirdPartyConfig.Provider>> providerMap =
                    ThirdPartyProviderSQLHelper.selectAll(
                            start, providerClientsMap);

            // Map (tenantIdentifier) -> firstFactors
            HashMap<TenantIdentifier, String[]> firstFactorsMap = MfaSqlHelper.selectAllFirstFactors(start);

            // Map (tenantIdentifier) -> requiredSecondaryFactors
            HashMap<TenantIdentifier, String[]> requiredSecondaryFactorsMap =
                    MfaSqlHelper.selectAllRequiredSecondaryFactors(
                            start);

            return TenantConfigSQLHelper.selectAll(start, providerMap, firstFactorsMap, requiredSecondaryFactorsMap);
        } catch (SQLException throwables) {
            throw new StorageQueryException(throwables);
        }
    }

    public static void addTenantIdInTargetStorage(Start start, TenantIdentifier tenantIdentifier) throws
            StorageTransactionLogicException, StorageQueryException {
        {
            start.startTransaction(con -> {
                Connection sqlCon = (Connection) con.getConnection();
                try {
                    addTenantIdInTargetStorage_Transaction(start, sqlCon, tenantIdentifier);
                    sqlCon.commit();
                } catch (SQLException throwables) {
                    throw new StorageTransactionLogicException(throwables);
                }
                return null;
            });
        }
    }

    public static void addTenantIdInTargetStorage_Transaction(Start start, Connection con,
                                                              TenantIdentifier tenantIdentifier) throws
            SQLException, StorageQueryException {
        {
            if (Start.isTesting && simulateErrorInAddingTenantIdInTargetStorage_forTesting) {
                String QUERY = "SELECT 1 FROM " + getConfig(start).getAppsTable() + " WHERE app_id = ?";
                int val = execute(con, QUERY, pst -> {
                    pst.setString(1, tenantIdentifier.getAppId());
                }, rs -> {
                    if (rs.next()) {
                        return rs.getInt(1);
                    }
                    return -1;
                });
                if (val == -1) {
                    throw new SQLException("Simulated error in addTenantIdInTargetStorage");
                }
            }

            long currentTime = System.currentTimeMillis();
            {
                String QUERY = "INSERT INTO " + getConfig(start).getAppsTable()
                        + "(app_id, created_at_time)" + " VALUES(?, ?) ON CONFLICT DO NOTHING";
                update(con, QUERY, pst -> {
                    pst.setString(1, tenantIdentifier.getAppId());
                    pst.setLong(2, currentTime);
                });
            }

            {
                String QUERY = "INSERT INTO " + getConfig(start).getTenantsTable()
                        + "(app_id, tenant_id, created_at_time)" + " VALUES(?, ?, ?)";

                update(con, QUERY, pst -> {
                    pst.setString(1, tenantIdentifier.getAppId());
                    pst.setString(2, tenantIdentifier.getTenantId());
                    pst.setLong(3, currentTime);
                });
            }
        }
    }

    @UnauditedAutoCommitWrite(justification = "legacy auto-commit domain write; convert to an audited *_Transaction write")
    public static void deleteTenantIdInTargetStorage(Start start, TenantIdentifier tenantIdentifier)
            throws StorageQueryException {
        try {
            if (tenantIdentifier.getTenantId().equals(TenantIdentifier.DEFAULT_TENANT_ID)) {
                // Delete the app
                String QUERY = "DELETE FROM " + getConfig(start).getAppsTable()
                        + " WHERE app_id = ?";

                update(start, QUERY, pst -> {
                    pst.setString(1, tenantIdentifier.getAppId());
                });
            } else {
                // Delete the tenant
                String QUERY = "DELETE FROM " + getConfig(start).getTenantsTable()
                        + " WHERE app_id = ? AND tenant_id = ?";

                update(start, QUERY, pst -> {
                    pst.setString(1, tenantIdentifier.getAppId());
                    pst.setString(2, tenantIdentifier.getTenantId());
                });
            }

        } catch (SQLException throwables) {
            throw new StorageQueryException(throwables);
        }
    }
}
