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
 *
 */

package io.supertokens.storage.postgresql.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import io.supertokens.pluginInterface.ConfigFieldInfo;
import io.supertokens.pluginInterface.LOG_LEVEL;
import io.supertokens.pluginInterface.MigrationMode;
import io.supertokens.pluginInterface.exceptions.InvalidConfigException;
import io.supertokens.storage.postgresql.CacheInvalidationNotifications;
import io.supertokens.storage.postgresql.Start;
import org.jetbrains.annotations.TestOnly;
import io.supertokens.storage.postgresql.annotations.*;

import java.lang.reflect.Field;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

@JsonIgnoreProperties(ignoreUnknown = true)
public class PostgreSQLConfig {

    @JsonProperty
    @IgnoreForAnnotationCheck
    private int postgresql_config_version = -1;

    @EnvName("POSTGRESQL_CONNECTION_POOL_SIZE")
    @JsonProperty
    @ConnectionPoolProperty
    @DashboardInfo(
            description = "Defines the connection pool size to PostgreSQL. Please see https://github" +
                    ".com/brettwooldridge/HikariCP/wiki/About-Pool-Sizing",
            defaultValue = "10", isOptional = true, isEditable = true)
    private int postgresql_connection_pool_size = 10;

    @EnvName("POSTGRESQL_HOST")
    @JsonProperty
    @UserPoolProperty
    @DashboardInfo(
            description = "Specify the postgresql host url here. For example: - \"localhost\" - \"192.168.0.1\" - " +
                    "\"<IP to cloud instance>\" - \"example.com\"",
            defaultValue = "\"localhost\"", isOptional = true)
    private String postgresql_host = null;

    @EnvName("POSTGRESQL_PORT")
    @JsonProperty
    @UserPoolProperty
    @DashboardInfo(description = "Specify the port to use when connecting to PostgreSQL instance.",
            defaultValue = "5432", isOptional = true)
    private int postgresql_port = -1;

    @EnvName("POSTGRESQL_USER")
    @JsonProperty
    @ConnectionPoolProperty
    @DashboardInfo(
            description = "The PostgreSQL user to use to query the database. If the relevant tables are not already " +
                    "created by you, this user should have the ability to create new tables. To see the tables " +
                    "needed, visit: https://supertokens.com/docs/thirdpartyemailpassword/pre-built-ui/setup/database" +
                    "-setup/postgresql",
            defaultValue = "null")
    private String postgresql_user = null;

    @EnvName("POSTGRESQL_PASSWORD")
    @JsonProperty
    @ConnectionPoolProperty
    @DashboardInfo(
            description = "Password for the PostgreSQL user. If you have not set a password make this an empty string.",
            defaultValue = "null")
    private String postgresql_password = null;

    @EnvName("POSTGRESQL_DATABASE_NAME")
    @JsonProperty
    @UserPoolProperty
    @DashboardInfo(description = "The database name to store SuperTokens related data.",
            defaultValue = "\"supertokens\"", isOptional = true)
    private String postgresql_database_name = null;

    @EnvName("POSTGRESQL_TABLE_NAMES_PREFIX")
    @JsonProperty
    @NotConflictingWithinUserPool
    @DashboardInfo(
            description = "A prefix to add to all table names managed by SuperTokens. An \"_\" will be added between " +
                    "this prefix and the actual table name if the prefix is defined.",
            defaultValue = "\"\"", isOptional = true)
    private String postgresql_table_names_prefix = "";

    @EnvName("POSTGRESQL_KEY_VALUE_TABLE_NAME")
    @JsonProperty
    @NotConflictingWithinUserPool
    @DashboardInfo(
            description = "Specify the name of the table that will store secret keys and app info necessary for the " +
                    "functioning sessions.",
            defaultValue = "\"key_value\"", isOptional = true)
    private String postgresql_key_value_table_name = null;

    @EnvName("POSTGRESQL_SESSION_INFO_TABLE_NAME")
    @JsonProperty
    @NotConflictingWithinUserPool
    @DashboardInfo(description = "Specify the name of the table that will store the session info for users.",
            defaultValue = "\"session_info\"", isOptional = true)
    private String postgresql_session_info_table_name = null;

    @EnvName("POSTGRESQL_EMAILPASSWORD_USERS_TABLE_NAME")
    @JsonProperty
    @NotConflictingWithinUserPool
    @DashboardInfo(
            description = "Specify the name of the table that will store the user information, along with their email" +
                    " and hashed password.",
            defaultValue = "\"emailpassword_users\"", isOptional = true)
    private String postgresql_emailpassword_users_table_name = null;

    @EnvName("POSTGRESQL_EMAILPASSWORD_PSWD_RESET_TOKENS_TABLE_NAME")
    @JsonProperty
    @NotConflictingWithinUserPool
    @DashboardInfo(description = "Specify the name of the table that will store the password reset tokens for users.",
            defaultValue = "\"emailpassword_pswd_reset_tokens\"", isOptional = true)
    private String postgresql_emailpassword_pswd_reset_tokens_table_name = null;

    @EnvName("POSTGRESQL_EMAILVERIFICATION_TOKENS_TABLE_NAME")
    @JsonProperty
    @NotConflictingWithinUserPool
    @DashboardInfo(
            description = "Specify the name of the table that will store the email verification tokens for users.",
            defaultValue = "\"emailverification_tokens\"", isOptional = true)
    private String postgresql_emailverification_tokens_table_name = null;

    @EnvName("POSTGRESQL_EMAILVERIFICATION_VERIFIED_EMAILS_TABLE_NAME")
    @JsonProperty
    @NotConflictingWithinUserPool
    @DashboardInfo(description = "Specify the name of the table that will store the verified email addresses.",
            defaultValue = "\"emailverification_verified_emails\"", isOptional = true)
    private String postgresql_emailverification_verified_emails_table_name = null;

    @EnvName("POSTGRESQL_THIRDPARTY_USERS_TABLE_NAME")
    @JsonProperty
    @NotConflictingWithinUserPool
    @DashboardInfo(description = "Specify the name of the table that will store the thirdparty recipe users.",
            defaultValue = "\"thirdparty_users\"", isOptional = true)
    private String postgresql_thirdparty_users_table_name = null;

    @EnvName("POSTGRESQL_TABLE_SCHEMA")
    @JsonProperty
    @UserPoolProperty
    @DashboardInfo(description = "The schema for tables.", defaultValue = "\"public\"", isOptional = true)
    private String postgresql_table_schema = "public";

    @EnvName("POSTGRESQL_CONNECTION_URI")
    @JsonProperty
    @IgnoreForAnnotationCheck
    @DashboardInfo(
            description = "Specify the PostgreSQL connection URI in the following format: " +
                    "postgresql://[user[:[password]]@]host[:port][/dbname][?attr1=val1&attr2=val2... Values provided " +
                    "via other configs will override values provided by this config.",
            defaultValue = "null", isOptional = true)
    private String postgresql_connection_uri = null;

    @EnvName("POSTGRESQL_LISTEN_CONNECTION_URI")
    @JsonProperty
    @NotConflictingWithinUserPool
    @DashboardInfo(
            description = "Only needed when a connection pooler that does not keep sessions (such as PgBouncer in " +
                    "transaction mode) sits between SuperTokens and PostgreSQL. Core instances that share a " +
                    "database tell each other to reload cached settings over a LISTEN connection, which needs a " +
                    "session: point this at PostgreSQL directly. Same format as postgresql_connection_uri; the " +
                    "parts it leaves out are taken from the regular connection settings.",
            defaultValue = "null", isOptional = true)
    private String postgresql_listen_connection_uri = null;

    @EnvName("POSTGRESQL_CONNECTION_ATTRIBUTES")
    @ConnectionPoolProperty
    @DashboardInfo(description = "The connection attributes of the PostgreSQL database.",
            defaultValue = "\"allowPublicKeyRetrieval=true\"", isOptional = true)
    private String postgresql_connection_attributes = "allowPublicKeyRetrieval=true";

    @EnvName("POSTGRESQL_CONNECTION_SCHEME")
    @ConnectionPoolProperty
    @DashboardInfo(description = "The scheme of the PostgreSQL database.", defaultValue = "\"postgresql\"",
            isOptional = true)
    private String postgresql_connection_scheme = "postgresql";

    @EnvName("POSTGRESQL_IDLE_CONNECTION_TIMEOUT")
    @JsonProperty
    @ConnectionPoolProperty
    @DashboardInfo(description = "Timeout in milliseconds for the idle connections to be closed.",
            defaultValue = "60000", isOptional = true, isEditable = true)
    private long postgresql_idle_connection_timeout = 60000;

    @EnvName("POSTGRESQL_MINIMUM_IDLE_CONNECTIONS")
    @JsonProperty
    @ConnectionPoolProperty
    @DashboardInfo(
            description = "Minimum number of idle connections to be kept active. If not set, minimum idle connections" +
                    " will be same as the connection pool size.",
            defaultValue = "null", isOptional = true, isEditable = true)
    private Integer postgresql_minimum_idle_connections = null;


    @EnvName("POSTGRESQL_USERS_COUNT_CHUNK_SIZE")
    @JsonProperty
    @NotConflictingWithinUserPool
    @DashboardInfo(description = "Number of users (or user groups) each statement of a full user count covers. The " +
            "count runs as many short statements of this size inside one snapshot. Values below 1000 make many " +
            "round trips and are meant for tests.", defaultValue = "100000",
            isOptional = true, isEditable = true)
    private int postgresql_users_count_chunk_size = 100000;

    @EnvName("POSTGRESQL_USERS_COUNT_CHUNK_TIMEOUT")
    @JsonProperty
    @NotConflictingWithinUserPool
    @DashboardInfo(description = "Timeout in milliseconds for each statement of a full user count. A count that hits " +
            "it fails, and counts of the same scope are not retried for this long.", defaultValue = "60000",
            isOptional = true, isEditable = true)
    private long postgresql_users_count_chunk_timeout = 60000;

    @EnvName("POSTGRESQL_USERS_COUNT_MAX_DURATION")
    @JsonProperty
    @NotConflictingWithinUserPool
    @DashboardInfo(description = "Maximum duration in milliseconds of a full user count; it stops between statements " +
            "once exceeded and fails. 0 means no limit.", defaultValue = "0", isOptional = true, isEditable = true)
    private long postgresql_users_count_max_duration = 0;

    @EnvName("POSTGRESQL_HIKARI_LOG_LEVEL")
    @JsonProperty
    // Not a property of a user pool or a connection pool: Hikari's logger is shared by the whole process, so only the
    // base config's value is used (see HikariLoggingAppender.applyLogLevels).
    @IgnoreForAnnotationCheck
    @DashboardInfo(
            description = "Logging level for HikariCP, the connection pool. Values are \"DEBUG\" | \"INFO\" | " +
                    "\"WARN\" | \"ERROR\" | \"NONE\". At DEBUG it logs the state of every connection pool " +
                    "every 30 seconds. It never logs more than log_level allows, and only the value in the " +
                    "base config is used.",
            defaultValue = "\"INFO\"", isOptional = true)
    private String postgresql_hikari_log_level = "INFO";

    @EnvName("SUPERTOKENS_MIGRATION_MODE")
    @JsonProperty
    // migration_mode participates in the connection pool identity so that a mode change on an
    // existing tenant yields a different connectionPoolId, which makes the storage layer build a
    // fresh instance (with the new mode) instead of reusing the stale one. It is normalised to a
    // canonical non-null value in validateAndNormalise so absent == LEGACY for the pool key.
    @ConnectionPoolProperty
    @DashboardInfo(
            description = "Migration mode for all_auth_recipe_users table deprecation. " +
                    "Values: LEGACY, DUAL_WRITE_READ_OLD, DUAL_WRITE_READ_NEW, MIGRATED",
            defaultValue = "\"LEGACY\"", isOptional = true)
    private String migration_mode = null;

    @IgnoreForAnnotationCheck
    boolean isValidAndNormalised = false;

    public PostgreSQLConfig() {
    }

    public static Set<String> getValidFields() {
        PostgreSQLConfig config = new PostgreSQLConfig();
        JsonObject configObj = new GsonBuilder().serializeNulls().create().toJsonTree(config).getAsJsonObject();

        Set<String> validFields = new HashSet<>();
        for (Map.Entry<String, JsonElement> entry : configObj.entrySet()) {
            validFields.add(entry.getKey());
        }
        return validFields;
    }

    public static ArrayList<ConfigFieldInfo> getConfigFieldsInfoForDashboard(Start start) {
        ArrayList<ConfigFieldInfo> result = new ArrayList<ConfigFieldInfo>();

        JsonObject tenantConfig = new Gson().toJsonTree(Config.getConfig(start)).getAsJsonObject();

        PostgreSQLConfig defaultConfigObj = new PostgreSQLConfig();
        try {
            defaultConfigObj.validateAndNormalise(true); // skip validation and just populate defaults
        } catch (InvalidConfigException e) {
            throw new IllegalStateException(e); // should never happen
        }

        JsonObject defaultConfig = new Gson().toJsonTree(defaultConfigObj).getAsJsonObject();

        for (String fieldId : PostgreSQLConfig.getValidFields()) {
            try {
                Field field = PostgreSQLConfig.class.getDeclaredField(fieldId);
                if (!field.isAnnotationPresent(DashboardInfo.class)) {
                    continue;
                }

                if (field.getName().endsWith("_table_name")) {
                    continue; // do not show
                }

                String key = field.getName();
                String description = field.isAnnotationPresent(DashboardInfo.class)
                        ? field.getAnnotation(DashboardInfo.class).description()
                        : "";
                boolean isDifferentAcrossTenants = true;

                String valueType = null;

                Class<?> fieldType = field.getType();

                if (fieldType == String.class) {
                    valueType = "string";
                } else if (fieldType == boolean.class) {
                    valueType = "boolean";
                } else if (fieldType == int.class || fieldType == long.class || fieldType == Integer.class) {
                    valueType = "number";
                } else {
                    throw new RuntimeException("Unknown field type " + fieldType.getName());
                }

                JsonElement value = tenantConfig.get(field.getName());

                JsonElement defaultValue = defaultConfig.get(field.getName());
                boolean isNullable = defaultValue == null;

                boolean isEditable = field.getAnnotation(DashboardInfo.class).isEditable();

                result.add(new ConfigFieldInfo(
                        key, valueType, value, description, isDifferentAcrossTenants,
                        null, isNullable, defaultValue, true, isEditable));

            } catch (NoSuchFieldException e) {
                continue;
            }
        }
        return result;
    }

    public String getTableSchema() {
        return postgresql_table_schema;
    }

    public int getConnectionPoolSize() {
        return postgresql_connection_pool_size;
    }

    public String getConnectionScheme() {
        return postgresql_connection_scheme;
    }

    public String getConnectionAttributes() {
        return postgresql_connection_attributes;
    }

    public String getHostName() {
        return postgresql_host;
    }

    public int getPort() {
        return postgresql_port;
    }

    public String getUser() {
        return postgresql_user;
    }

    public String getPassword() {
        return postgresql_password;
    }

    public String getDatabaseName() {
        return postgresql_database_name;
    }

    public String getConnectionURI() {
        return postgresql_connection_uri;
    }

    public String getListenConnectionUri() {
        return postgresql_listen_connection_uri;
    }

    // Parsed-enum cache for migration_mode. Populated lazily on the first call to
    // getMigrationMode() and never invalidated — it doesn't need to be, because the
    // entire PostgreSQLConfig instance is reconstructed on every tenant-config refresh
    // (Multitenancy.addNewOrUpdateAppOrTenant → MultitenancyHelper.refreshAfterKnownTenantChange
    // → Config.loadConfig → new PostgreSQLConfig via ConfigMapper.mapConfig). A new instance
    // starts with parsedMigrationMode = null and re-derives on first use.
    //
    // transient so Gson skips it in getValidFields() / getConfigFieldsInfoForDashboard.
    // volatile so concurrent readers see the publication done by the first parser.
    @IgnoreForAnnotationCheck
    private transient volatile MigrationMode parsedMigrationMode = null;

    public MigrationMode getMigrationMode() {
        MigrationMode cached = parsedMigrationMode;
        if (cached != null) {
            return cached;
        }
        MigrationMode parsed;
        if (migration_mode == null) {
            parsed = MigrationMode.LEGACY;
        } else {
            try {
                parsed = MigrationMode.valueOf(migration_mode.toUpperCase());
            } catch (IllegalArgumentException e) {
                parsed = MigrationMode.LEGACY;
            }
        }
        parsedMigrationMode = parsed;
        return parsed;
    }

    @TestOnly
    public void setMigrationModeForTesting(MigrationMode mode) {
        this.migration_mode = mode.name();
        this.parsedMigrationMode = null; // force re-parse on next read
    }

    public String getUsersTable() {
        return addSchemaAndPrefixToTableName("all_auth_recipe_users");
    }

    public String getAppsTable() {
        return addSchemaAndPrefixToTableName("apps");
    }

    public String getTenantsTable() {
        return addSchemaAndPrefixToTableName("tenants");
    }

    public String getTenantConfigsTable() {
        return addSchemaAndPrefixToTableName("tenant_configs");
    }

    public String getTenantFirstFactorsTable() {
        return addSchemaAndPrefixToTableName("tenant_first_factors");
    }

    public String getTenantRequiredSecondaryFactorsTable() {
        return addSchemaAndPrefixToTableName("tenant_required_secondary_factors");
    }

    public String getTenantThirdPartyProvidersTable() {
        return addSchemaAndPrefixToTableName("tenant_thirdparty_providers");
    }

    public String getTenantThirdPartyProviderClientsTable() {
        return addSchemaAndPrefixToTableName("tenant_thirdparty_provider_clients");
    }

    public String getKeyValueTable() {
        return postgresql_key_value_table_name;
    }

    public String getAppIdToUserIdTable() {
        return addSchemaAndPrefixToTableName("app_id_to_user_id");
    }

    public String getUserLastActiveTable() {
        return addSchemaAndPrefixToTableName("user_last_active");
    }

    public String getAccessTokenSigningKeysTable() {
        return addSchemaAndPrefixToTableName("session_access_token_signing_keys");
    }

    public String getSessionInfoTable() {
        return postgresql_session_info_table_name;
    }

    public String getEmailPasswordUserToTenantTable() {
        return addSchemaAndPrefixToTableName("emailpassword_user_to_tenant");
    }

    public String getEmailPasswordUsersTable() {
        return postgresql_emailpassword_users_table_name;
    }

    public String getPasswordResetTokensTable() {
        return postgresql_emailpassword_pswd_reset_tokens_table_name;
    }

    public String getEmailVerificationTokensTable() {
        return postgresql_emailverification_tokens_table_name;
    }

    public String getEmailVerificationTable() {
        return postgresql_emailverification_verified_emails_table_name;
    }

    public String getThirdPartyUsersTable() {
        return postgresql_thirdparty_users_table_name;
    }

    public int getUsersCountChunkSize() {
        return postgresql_users_count_chunk_size;
    }

    public long getUsersCountChunkTimeout() {
        return postgresql_users_count_chunk_timeout;
    }

    public long getUsersCountMaxDuration() {
        return postgresql_users_count_max_duration;
    }

    public LOG_LEVEL getHikariLogLevel() {
        return LOG_LEVEL.valueOf(postgresql_hikari_log_level);
    }

    public long getIdleConnectionTimeout() {
        return postgresql_idle_connection_timeout;
    }

    public Integer getMinimumIdleConnections() {
        return postgresql_minimum_idle_connections;
    }


    public String getThirdPartyUserToTenantTable() {
        return addSchemaAndPrefixToTableName("thirdparty_user_to_tenant");
    }

    public String getPasswordlessUsersTable() {
        return addSchemaAndPrefixToTableName("passwordless_users");
    }

    public String getPasswordlessUserToTenantTable() {
        return addSchemaAndPrefixToTableName("passwordless_user_to_tenant");
    }

    public String getPasswordlessDevicesTable() {
        return addSchemaAndPrefixToTableName("passwordless_devices");
    }

    public String getPasswordlessCodesTable() {
        return addSchemaAndPrefixToTableName("passwordless_codes");
    }

    public String getJWTSigningKeysTable() {
        return addSchemaAndPrefixToTableName("jwt_signing_keys");
    }

    public String getUserMetadataTable() {
        return addSchemaAndPrefixToTableName("user_metadata");
    }

    public String getRolesTable() {
        return addSchemaAndPrefixToTableName("roles");
    }

    public String getUserRolesPermissionsTable() {
        return addSchemaAndPrefixToTableName("role_permissions");
    }

    public String getUserRolesTable() {
        return addSchemaAndPrefixToTableName("user_roles");
    }

    public String getUserIdMappingTable() {
        return addSchemaAndPrefixToTableName("userid_mapping");
    }

    public String getTablePrefix() {
        return postgresql_table_names_prefix;
    }

    public String getDashboardUsersTable() {
        return addSchemaAndPrefixToTableName("dashboard_users");
    }

    public String getDashboardSessionsTable() {
        return addSchemaAndPrefixToTableName("dashboard_user_sessions");
    }


    public String getTotpUsersTable() {
        return addSchemaAndPrefixToTableName("totp_users");
    }

    public String getTotpUserDevicesTable() {
        return addSchemaAndPrefixToTableName("totp_user_devices");
    }

    public String getTotpUsedCodesTable() {
        return addSchemaAndPrefixToTableName("totp_used_codes");
    }
    public String getOAuthClientsTable() {
        return addSchemaAndPrefixToTableName("oauth_clients");
    }

    public String getOAuthM2MTokensTable() {
        return addSchemaAndPrefixToTableName("oauth_m2m_tokens");
    }

    public String getOAuthM2MTokenStatsTable() {
        return addSchemaAndPrefixToTableName("oauth_m2m_token_stats");
    }

    public String getOAuthSessionsTable() {
        return addSchemaAndPrefixToTableName("oauth_sessions");
    }

    public String getOAuthLogoutChallengesTable() {
        return addSchemaAndPrefixToTableName("oauth_logout_challenges");
    }

    public String getWebAuthNUsersTable(){ return  addSchemaAndPrefixToTableName("webauthn_users");}

    public String getWebAuthNUserToTenantTable(){ return  addSchemaAndPrefixToTableName("webauthn_user_to_tenant"); }

    public String getWebAuthNGeneratedOptionsTable() { return   addSchemaAndPrefixToTableName("webauthn_generated_options"); }

    public String getWebAuthNCredentialsTable() { return  addSchemaAndPrefixToTableName("webauthn_credentials"); }

    public String getWebAuthNAccountRecoveryTokenTable() { return   addSchemaAndPrefixToTableName("webauthn_account_recovery_tokens"); }

    public String getSAMLClientsTable() { return addSchemaAndPrefixToTableName("saml_clients"); }

    public String getSAMLRelayStateTable() { return addSchemaAndPrefixToTableName("saml_relay_state"); }

    public String getSAMLClaimsTable() { return addSchemaAndPrefixToTableName("saml_claims"); }

    public String getSAMLConsumedAssertionsTable() { return addSchemaAndPrefixToTableName("saml_consumed_assertions"); }

    public String getBulkImportUsersTable() {
        return addSchemaAndPrefixToTableName("bulk_import_users");
    }

    public String getRecipeUserAccountInfosTable() {
        return addSchemaAndPrefixToTableName("recipe_user_account_infos");
    }

    public String getRecipeUserTenantsTable() {
        return addSchemaAndPrefixToTableName("recipe_user_tenants");
    }

    public String getPrimaryUserTenantsTable() {
        return addSchemaAndPrefixToTableName("primary_user_tenants");
    }

    public String getActivityLogTable() {
        return addSchemaAndPrefixToTableName("activity_log");
    }

    private String addSchemaAndPrefixToTableName(String tableName) {
        return addSchemaToTableName(postgresql_table_names_prefix + tableName);
    }

    private String addSchemaToTableName(String tableName) {
        String name = tableName;
        if (!getTableSchema().equals("public")) {
            name = getTableSchema() + "." + name;
        }
        return name;
    }

    public void validateAndNormalise() throws InvalidConfigException {
        validateAndNormalise(false);
    }

    private void validateAndNormalise(boolean skipValidation) throws InvalidConfigException {
        if (isValidAndNormalised) {
            return;
        }

        if (!skipValidation) {
            if (postgresql_listen_connection_uri != null) {
                try {
                    URI uri = URI.create(postgresql_listen_connection_uri);
                    if (uri.isOpaque()) {
                        // no "//" after the scheme, or no scheme at all ("host:5432", where URI takes the host
                        // for the scheme): nothing can be read from it, and the listener would silently use the
                        // regular connection settings for everything
                        throw new IllegalArgumentException("opaque URI");
                    }
                    // the listener reads the URI on every (re)connect: what it cannot read is refused here
                    CacheInvalidationNotifications.ListenUriAuthority.of(uri);
                } catch (Exception e) {
                    throw new InvalidConfigException(
                            "The provided postgresql listen connection URI has an incorrect format. Please use a "
                                    + "format like postgresql://[user[:[password]]@]host[:port][/dbname][?attr1=val1"
                                    + "&attr2=val2...");
                }
            }

            if (postgresql_connection_uri != null) {
                try {
                    URI ignored = URI.create(postgresql_connection_uri);
                } catch (Exception e) {
                    throw new InvalidConfigException(
                            "The provided postgresql connection URI has an incorrect format. Please use a format like "
                                    +
                                    "postgresql://[user[:[password]]@]host[:port][/dbname][?attr1=val1&attr2=val2...");
                }
            } else {
                if (this.getUser() == null) {
                    throw new InvalidConfigException(
                            "'postgresql_user' and 'postgresql_connection_uri' are not set. Please set at least one of "
                                    + "these values");
                }
            }

            if (postgresql_connection_pool_size <= 0) {
                throw new InvalidConfigException(
                        "'postgresql_connection_pool_size' in the config.yaml file must be > 0");
            }

            if (postgresql_minimum_idle_connections != null) {
                if (postgresql_minimum_idle_connections < 0) {
                    throw new InvalidConfigException(
                            "'postgresql_minimum_idle_connections' must be >= 0");
                }

                if (postgresql_minimum_idle_connections > postgresql_connection_pool_size) {
                    throw new InvalidConfigException(
                            "'postgresql_minimum_idle_connections' must be less than or equal to "
                                    + "'postgresql_connection_pool_size'");
                }
            }

            if (postgresql_users_count_chunk_size <= 0) {
                throw new InvalidConfigException("'postgresql_users_count_chunk_size' must be > 0");
            }
            // it becomes the statement_timeout of each chunk, an int setting in Postgres
            if (postgresql_users_count_chunk_timeout <= 0 || postgresql_users_count_chunk_timeout > Integer.MAX_VALUE) {
                throw new InvalidConfigException(
                        "'postgresql_users_count_chunk_timeout' must be > 0 and <= " + Integer.MAX_VALUE);
            }
            if (postgresql_users_count_max_duration < 0) {
                throw new InvalidConfigException("'postgresql_users_count_max_duration' must be >= 0");
            }

            if (postgresql_hikari_log_level != null) {
                try {
                    LOG_LEVEL.valueOf(postgresql_hikari_log_level.trim().toUpperCase());
                } catch (IllegalArgumentException e) {
                    throw new InvalidConfigException("Invalid postgresql_hikari_log_level value: '"
                            + postgresql_hikari_log_level + "'. Must be one of: DEBUG, INFO, WARN, ERROR, NONE");
                }
            }

            if (migration_mode != null) {
                try {
                    MigrationMode.valueOf(migration_mode.toUpperCase());
                } catch (IllegalArgumentException e) {
                    throw new InvalidConfigException(
                            "Invalid migration_mode value: '" + migration_mode +
                            "'. Must be one of: LEGACY, DUAL_WRITE_READ_OLD, DUAL_WRITE_READ_NEW, MIGRATED");
                }
            }
        }

        // migration_mode participates in the connectionPoolId (see the field annotation). Normalise
        // it to a canonical non-null value so that a tenant that omits it and one that sets it
        // explicitly to LEGACY resolve to the same pool: getConnectionPoolId skips null fields and
        // compares raw strings, so "absent" and "LEGACY" must map to the same string here.
        postgresql_hikari_log_level = postgresql_hikari_log_level == null ? LOG_LEVEL.INFO.name()
                : postgresql_hikari_log_level.trim().toUpperCase();

        if (migration_mode == null) {
            migration_mode = MigrationMode.LEGACY.name();
        } else {
            migration_mode = migration_mode.toUpperCase();
        }

        // Normalisation
        if (postgresql_connection_uri != null) {
            { // postgresql_connection_attributes
                URI uri = URI.create(postgresql_connection_uri);
                String query = uri.getQuery();
                if (query != null) {
                    if (query.contains("allowPublicKeyRetrieval=")) {
                        postgresql_connection_attributes = query;
                    } else {
                        postgresql_connection_attributes = query + "&allowPublicKeyRetrieval=true";
                    }
                }
            }

            { // postgresql_table_schema
                String connectionAttributes = postgresql_connection_attributes;
                if (connectionAttributes.contains("currentSchema=")) {
                    String[] splitted = connectionAttributes.split("currentSchema=");
                    String valueStr = splitted[1];
                    if (valueStr.contains("&")) {
                        postgresql_table_schema = valueStr.split("&")[0];
                    } else {
                        postgresql_table_schema = valueStr;
                    }
                    postgresql_table_schema = postgresql_table_schema.trim();
                }
            }

            { // postgresql_host
                URI uri = URI.create(postgresql_connection_uri);
                if (uri.getHost() != null) {
                    postgresql_host = uri.getHost();
                }
            }

            { // postgresql_port
                URI uri = URI.create(postgresql_connection_uri);
                if (uri.getPort() > 0) {
                    postgresql_port = uri.getPort();
                }
            }

            { // postgresql_connection_scheme
                URI uri = URI.create(postgresql_connection_uri);

                // sometimes if the scheme is missing, the host is returned as the scheme. To
                // prevent that,
                // we have a check
                String host = postgresql_host;
                if (uri.getScheme() != null && !uri.getScheme().equals(host)) {
                    postgresql_connection_scheme = uri.getScheme();
                }
            }

            {
                URI uri = URI.create(postgresql_connection_uri);
                String userInfo = uri.getUserInfo();
                if (userInfo != null) {
                    String[] userInfoArray = userInfo.split(":");
                    if (userInfoArray.length > 0 && !userInfoArray[0].equals("")) {
                        postgresql_user = userInfoArray[0];
                    }
                }
            }

            {
                URI uri = URI.create(postgresql_connection_uri);
                String userInfo = uri.getUserInfo();
                if (userInfo != null) {
                    String[] userInfoArray = userInfo.split(":");
                    if (userInfoArray.length > 1 && !userInfoArray[1].equals("")) {
                        postgresql_password = userInfoArray[1];
                    }
                }
            }

            {
                URI uri = URI.create(postgresql_connection_uri);
                String path = uri.getPath();
                if (path != null && !path.equals("") && !path.equals("/")) {
                    if (path.startsWith("/")) {
                        postgresql_database_name = path.substring(1);
                    } else {
                        postgresql_database_name = path;
                    }
                }
            }
        }

        { // postgresql_table_names_prefix
            if (postgresql_table_names_prefix == null) {
                postgresql_table_names_prefix = "";
            }
            postgresql_table_names_prefix = postgresql_table_names_prefix.trim();
            if (!postgresql_table_names_prefix.isEmpty()) {
                postgresql_table_names_prefix = postgresql_table_names_prefix + "_";
            }
        }

        { // postgresql_table_schema
            postgresql_table_schema = postgresql_table_schema.trim();
        }

        { // postgresql_connection_scheme
            postgresql_connection_scheme = postgresql_connection_scheme.trim();
        }

        { // postgresql_host
            if (postgresql_host == null) {
                postgresql_host = System.getProperty("ST_POSTGRESQL_PLUGIN_SERVER_HOST", "localhost");
            }
        }

        { // postgresql_port
            if (postgresql_port < 0) {
                postgresql_port = Integer.parseInt(System.getProperty("ST_POSTGRESQL_PLUGIN_SERVER_PORT", "5432"));
            }
        }

        { // postgresql_database_name
            if (postgresql_database_name == null) {
                postgresql_database_name = "supertokens";
            }
            postgresql_database_name = postgresql_database_name.trim();
        }

        if (postgresql_key_value_table_name != null) {
            postgresql_key_value_table_name = addSchemaToTableName(postgresql_key_value_table_name);
        } else {
            postgresql_key_value_table_name = addSchemaAndPrefixToTableName("key_value");
        }

        if (postgresql_session_info_table_name != null) {
            postgresql_session_info_table_name = addSchemaToTableName(postgresql_session_info_table_name);
        } else {
            postgresql_session_info_table_name = addSchemaAndPrefixToTableName("session_info");
        }

        if (postgresql_emailpassword_users_table_name != null) {
            postgresql_emailpassword_users_table_name = addSchemaToTableName(postgresql_emailpassword_users_table_name);
        } else {
            postgresql_emailpassword_users_table_name = addSchemaAndPrefixToTableName("emailpassword_users");
        }

        if (postgresql_emailpassword_pswd_reset_tokens_table_name != null) {
            postgresql_emailpassword_pswd_reset_tokens_table_name = addSchemaToTableName(
                    postgresql_emailpassword_pswd_reset_tokens_table_name);
        } else {
            postgresql_emailpassword_pswd_reset_tokens_table_name = addSchemaAndPrefixToTableName(
                    "emailpassword_pswd_reset_tokens");
        }

        if (postgresql_emailverification_tokens_table_name != null) {
            postgresql_emailverification_tokens_table_name = addSchemaToTableName(
                    postgresql_emailverification_tokens_table_name);
        } else {
            postgresql_emailverification_tokens_table_name = addSchemaAndPrefixToTableName("emailverification_tokens");
        }

        if (postgresql_emailverification_verified_emails_table_name != null) {
            postgresql_emailverification_verified_emails_table_name = addSchemaToTableName(
                    postgresql_emailverification_verified_emails_table_name);
        } else {
            postgresql_emailverification_verified_emails_table_name = addSchemaAndPrefixToTableName(
                    "emailverification_verified_emails");
        }

        if (postgresql_thirdparty_users_table_name != null) {
            postgresql_thirdparty_users_table_name = addSchemaToTableName(postgresql_thirdparty_users_table_name);
        } else {
            postgresql_thirdparty_users_table_name = addSchemaAndPrefixToTableName("thirdparty_users");
        }

        isValidAndNormalised = true;
    }

    void assertThatConfigFromSameUserPoolIsNotConflicting(PostgreSQLConfig otherConfig) throws InvalidConfigException {
        for (Field field : PostgreSQLConfig.class.getDeclaredFields()) {
            if (field.isAnnotationPresent(NotConflictingWithinUserPool.class)) {
                try {
                    if (!Objects.equals(field.get(this), field.get(otherConfig))) {
                        throw new InvalidConfigException(
                                "You cannot set different values for " + field.getName() +
                                        " for the same user pool");
                    }
                } catch (IllegalAccessException e) {
                    throw new RuntimeException(e);
                }
            }
        }
    }

    public String getUserPoolId() {
        StringBuilder userPoolId = new StringBuilder();
        for (Field field : PostgreSQLConfig.class.getDeclaredFields()) {
            if (field.isAnnotationPresent(UserPoolProperty.class)) {
                userPoolId.append("|");
                try {
                    if (field.get(this) != null) {
                        userPoolId.append(field.get(this).toString());
                    }
                } catch (IllegalAccessException e) {
                    throw new RuntimeException(e);
                }
            }
        }
        return userPoolId.toString();
    }

    private static String hashPassword(String password) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(password.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder();
            // 12 hex chars (48 bits) is ample to keep distinct credentials in distinct pools
            for (int i = 0; i < 6; i++) {
                hex.append(String.format("%02x", hash[i]));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }

    public String getConnectionPoolId() {
        StringBuilder connectionPoolId = new StringBuilder();
        for (Field field : PostgreSQLConfig.class.getDeclaredFields()) {
            if (field.isAnnotationPresent(ConnectionPoolProperty.class)) {
                try {
                    String fieldName = field.getName();
                    String fieldValue = field.get(this) != null ? field.get(this).toString() : null;
                    if (fieldValue == null) {
                        continue;
                    }
                    // The password must contribute to the uniqueness of the connectionPoolId, but must
                    // never appear in it verbatim: this id becomes the HikariCP pool name, which is
                    // included in Hikari log lines, exception messages and telemetry exports.
                    // A hash preserves uniqueness without exposing the secret.
                    if (fieldName.equals("postgresql_password")) {
                        connectionPoolId.append("|db_pass|" + hashPassword(fieldValue) + "|db_pass");
                    } else {
                        connectionPoolId.append("|" + fieldValue);
                    }
                } catch (IllegalAccessException e) {
                    throw new RuntimeException(e);
                }
            }
        }
        return connectionPoolId.toString();
    }
}
