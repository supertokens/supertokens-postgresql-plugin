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

package io.supertokens.storage.postgresql;

import ch.qos.logback.classic.Logger;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.zaxxer.hikari.pool.HikariPool;
import io.supertokens.pluginInterface.*;
import io.supertokens.pluginInterface.accountinfo.AccountInfoStorage;
import io.supertokens.pluginInterface.authRecipe.ACCOUNT_INFO_TYPE;
import io.supertokens.pluginInterface.authRecipe.UsersCountCacheStorage;
import io.supertokens.pluginInterface.cacheInvalidation.CacheInvalidationListener;
import io.supertokens.pluginInterface.cacheInvalidation.CacheInvalidationSubscription;
import io.supertokens.pluginInterface.authRecipe.UsersCountSnapshot;
import io.supertokens.pluginInterface.authRecipe.AuthRecipeUserInfo;
import io.supertokens.pluginInterface.authRecipe.CanBecomePrimaryResult;
import io.supertokens.pluginInterface.authRecipe.LoginMethod;
import io.supertokens.pluginInterface.authRecipe.exceptions.*;
import io.supertokens.pluginInterface.authRecipe.sqlStorage.AuthRecipeSQLStorage;
import io.supertokens.pluginInterface.bulkimport.BulkImportStorage;
import io.supertokens.pluginInterface.bulkimport.BulkImportUser;
import io.supertokens.pluginInterface.bulkimport.PrimaryUser;
import io.supertokens.pluginInterface.bulkimport.exceptions.BulkImportBatchInsertException;
import io.supertokens.pluginInterface.bulkimport.exceptions.BulkImportTransactionRolledBackException;
import io.supertokens.pluginInterface.bulkimport.sqlStorage.BulkImportProxyStoragePool;
import io.supertokens.pluginInterface.bulkimport.sqlStorage.BulkImportSQLStorage;
import io.supertokens.pluginInterface.dashboard.DashboardSearchTags;
import io.supertokens.pluginInterface.dashboard.DashboardSessionInfo;
import io.supertokens.pluginInterface.dashboard.DashboardUser;
import io.supertokens.pluginInterface.dashboard.exceptions.UserIdNotFoundException;
import io.supertokens.pluginInterface.dashboard.sqlStorage.DashboardSQLStorage;
import io.supertokens.pluginInterface.emailpassword.EmailPasswordImportUser;
import io.supertokens.pluginInterface.emailpassword.PasswordResetTokenInfo;
import io.supertokens.pluginInterface.emailpassword.exceptions.DuplicateEmailException;
import io.supertokens.pluginInterface.emailpassword.exceptions.DuplicatePasswordResetTokenException;
import io.supertokens.pluginInterface.emailpassword.exceptions.DuplicateUserIdException;
import io.supertokens.pluginInterface.emailpassword.sqlStorage.EmailPasswordSQLStorage;
import io.supertokens.pluginInterface.emailverification.EmailVerificationStorage;
import io.supertokens.pluginInterface.emailverification.EmailVerificationTokenInfo;
import io.supertokens.pluginInterface.emailverification.exception.DuplicateEmailVerificationTokenException;
import io.supertokens.pluginInterface.emailverification.sqlStorage.EmailVerificationSQLStorage;
import io.supertokens.pluginInterface.exceptions.DbInitException;
import io.supertokens.pluginInterface.exceptions.InvalidConfigException;
import io.supertokens.pluginInterface.exceptions.SchemaMismatchException;
import io.supertokens.pluginInterface.exceptions.StorageQueryException;
import io.supertokens.pluginInterface.exceptions.StorageTransactionLogicException;
import io.supertokens.pluginInterface.jwt.JWTRecipeStorage;
import io.supertokens.pluginInterface.jwt.JWTSigningKeyInfo;
import io.supertokens.pluginInterface.jwt.exceptions.DuplicateKeyIdException;
import io.supertokens.pluginInterface.jwt.sqlstorage.JWTRecipeSQLStorage;
import io.supertokens.pluginInterface.auditlog.ActivityLogSQLStorage;
import io.supertokens.pluginInterface.auditlog.AuditLogEvent;
import io.supertokens.pluginInterface.migration.MigrationBackfillStorage;
import io.supertokens.pluginInterface.multitenancy.AppIdentifier;
import io.supertokens.pluginInterface.multitenancy.MultitenancyStorage;
import io.supertokens.pluginInterface.multitenancy.TenantConfig;
import io.supertokens.pluginInterface.multitenancy.TenantIdentifier;
import io.supertokens.pluginInterface.multitenancy.exceptions.DuplicateClientTypeException;
import io.supertokens.pluginInterface.multitenancy.exceptions.DuplicateTenantException;
import io.supertokens.pluginInterface.multitenancy.exceptions.DuplicateThirdPartyIdException;
import io.supertokens.pluginInterface.multitenancy.exceptions.TenantOrAppNotFoundException;
import io.supertokens.pluginInterface.multitenancy.sqlStorage.MultitenancySQLStorage;
import io.supertokens.pluginInterface.oauth.OAuthClient;
import io.supertokens.pluginInterface.oauth.OAuthLogoutChallenge;
import io.supertokens.pluginInterface.oauth.OAuthStorage;
import io.supertokens.pluginInterface.oauth.exception.DuplicateOAuthLogoutChallengeException;
import io.supertokens.pluginInterface.oauth.exception.OAuthClientNotFoundException;
import io.supertokens.pluginInterface.oauth.sqlStorage.OAuthSQLStorage;
import io.supertokens.pluginInterface.opentelemetry.OtelProvider;
import io.supertokens.pluginInterface.opentelemetry.WithinOtelSpan;
import io.supertokens.pluginInterface.passwordless.PasswordlessCode;
import io.supertokens.pluginInterface.passwordless.PasswordlessDevice;
import io.supertokens.pluginInterface.passwordless.PasswordlessImportUser;
import io.supertokens.pluginInterface.passwordless.exception.*;
import io.supertokens.pluginInterface.passwordless.sqlStorage.PasswordlessSQLStorage;
import io.supertokens.pluginInterface.saml.SAMLClaimsInfo;
import io.supertokens.pluginInterface.saml.SAMLClient;
import io.supertokens.pluginInterface.saml.SAMLRelayStateInfo;
import io.supertokens.pluginInterface.saml.SAMLStorage;
import io.supertokens.pluginInterface.session.SessionInfo;
import io.supertokens.pluginInterface.session.SessionStorage;
import io.supertokens.pluginInterface.session.sqlStorage.SessionSQLStorage;
import io.supertokens.pluginInterface.sqlStorage.TransactionConnection;
import io.supertokens.pluginInterface.thirdparty.ThirdPartyImportUser;
import io.supertokens.pluginInterface.thirdparty.exception.DuplicateThirdPartyUserException;
import io.supertokens.pluginInterface.thirdparty.sqlStorage.ThirdPartySQLStorage;
import io.supertokens.pluginInterface.totp.TOTPDevice;
import io.supertokens.pluginInterface.totp.TOTPStorage;
import io.supertokens.pluginInterface.totp.TOTPUsedCode;
import io.supertokens.pluginInterface.totp.exception.DeviceAlreadyExistsException;
import io.supertokens.pluginInterface.totp.exception.UnknownDeviceException;
import io.supertokens.pluginInterface.totp.exception.UnknownTotpUserIdException;
import io.supertokens.pluginInterface.totp.exception.UsedCodeAlreadyExistsException;
import io.supertokens.pluginInterface.totp.sqlStorage.TOTPSQLStorage;
import io.supertokens.pluginInterface.useridmapping.*;
import io.supertokens.pluginInterface.useridmapping.exception.UnknownSuperTokensUserIdException;
import io.supertokens.pluginInterface.useridmapping.exception.UserIdMappingAlreadyExistsException;
import io.supertokens.pluginInterface.useridmapping.sqlStorage.UserIdMappingSQLStorage;
import io.supertokens.pluginInterface.usermetadata.UserMetadataStorage;
import io.supertokens.pluginInterface.usermetadata.sqlStorage.UserMetadataSQLStorage;
import io.supertokens.pluginInterface.userroles.UserRolesStorage;
import io.supertokens.pluginInterface.userroles.exception.DuplicateUserRoleMappingException;
import io.supertokens.pluginInterface.userroles.exception.UnknownRoleException;
import io.supertokens.pluginInterface.userroles.sqlStorage.UserRolesSQLStorage;
import io.supertokens.pluginInterface.webauthn.AccountRecoveryTokenInfo;
import io.supertokens.pluginInterface.webauthn.WebAuthNOptions;
import io.supertokens.pluginInterface.webauthn.WebAuthNStoredCredential;
import io.supertokens.pluginInterface.webauthn.exceptions.*;
import io.supertokens.pluginInterface.webauthn.slqStorage.WebAuthNSQLStorage;
import io.supertokens.storage.postgresql.annotations.EnvName;
import io.supertokens.storage.postgresql.config.Config;
import io.supertokens.storage.postgresql.config.PostgreSQLConfig;
import io.supertokens.storage.postgresql.output.Logging;
import io.supertokens.storage.postgresql.queries.*;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.postgresql.util.PSQLException;
import org.postgresql.util.ServerErrorMessage;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;
import java.lang.reflect.Field;
import java.sql.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

import static io.supertokens.storage.postgresql.QueryExecutorTemplate.execute;

@WithinOtelSpan
public class Start
        implements SessionSQLStorage, EmailPasswordSQLStorage, EmailVerificationSQLStorage, ThirdPartySQLStorage,
        JWTRecipeSQLStorage, PasswordlessSQLStorage, UserMetadataSQLStorage, UserRolesSQLStorage, UserIdMappingStorage,
        UserIdMappingSQLStorage, MultitenancyStorage, MultitenancySQLStorage, DashboardSQLStorage, TOTPSQLStorage,
        ActiveUsersStorage, ActiveUsersSQLStorage, AuthRecipeSQLStorage, OAuthStorage, OAuthSQLStorage,
        BulkImportSQLStorage, WebAuthNSQLStorage, SAMLStorage, UserLockingStorage, AccountInfoStorage,
        MigrationBackfillStorage, ActivityLogSQLStorage, UsersCountCacheStorage {

    // these configs are protected from being modified / viewed by the dev using the SuperTokens
    // SaaS. If the core is not running in SuperTokens SaaS, this array has no effect.
    private static String[] PROTECTED_DB_CONFIG = new String[]{"postgresql_connection_pool_size",
            "postgresql_connection_uri", "postgresql_host", "postgresql_port", "postgresql_user", "postgresql_password",
            "postgresql_database_name", "postgresql_table_schema", "postgresql_idle_connection_timeout",
            "postgresql_minimum_idle_connections", "postgresql_connection_attributes", "postgresql_connection_scheme",
            "postgresql_table_names_prefix", "postgresql_users_count_chunk_size", "postgresql_users_count_chunk_timeout",
            "postgresql_users_count_max_duration", "postgresql_listen_connection_uri"
    };
    // ReentrantLock, not a monitor: see ConnectionPool.initLock. Held only while wiring loggers, but a virtual
    // thread parked on a monitor is pinned, so keep the storage-init path free of synchronized sections.
    private static final ReentrantLock appenderLock = new ReentrantLock();
    public static boolean silent = false;
    // closed with the storage
    private final Set<CacheInvalidationNotifications.Subscription> cacheInvalidationSubscriptions =
            ConcurrentHashMap.newKeySet();
    private ResourceDistributor resourceDistributor = new ResourceDistributor();
    private String processId;
    private HikariLoggingAppender appender;
    private static final String ACCESS_TOKEN_SIGNING_KEY_NAME = "access_token_signing_key";
    private static final String REFRESH_TOKEN_KEY_NAME = "refresh_token_key";
    public static boolean isTesting = false;
    boolean enabled = true;
    static Thread mainThread = Thread.currentThread();
    private Thread shutdownHook;

    private boolean isBaseTenant = false;

    // How the core that owns this storage uses it, as given to the latest initStorage that did not return early.
    // ConnectionPool reads it for every pool it opens, so that a pool which is created after this storage was
    // closed is opened the same way. volatile: that can be on another thread than the one that initialised it.
    private volatile StorageInitMode initMode = StorageInitMode.READ_WRITE;

    // Startup schema verification state (see verifySchema). A successful check is cached for the lifetime of
    // this instance. In strict mode (schema_check_strict_mode) a failed check sets schemaMismatchMessage and
    // every ConnectionPool.getConnection(this) throws with it until a later verification succeeds - the core
    // retries every minute (SyncCoreConfigWithDb), so the storage resumes within a minute of the migration
    // being applied; in non-strict mode a failure is only reported (the core logs it) and just the queries
    // that hit the missing schema fail at runtime, with a schema-mismatch hint (see QueryExecutorTemplate).
    private volatile boolean schemaVerified = false;
    volatile String schemaMismatchMessage = null;

    public ResourceDistributor getResourceDistributor() {
        return resourceDistributor;
    }

    public String getProcessId() {
        return this.processId;
    }

    StorageInitMode getInitMode() {
        return initMode;
    }

    @Override
    public void constructor(String processId, boolean silent, boolean isTesting) {
        this.processId = processId;
        Start.silent = silent;
        Start.isTesting = isTesting;
    }

    @Override
    public STORAGE_TYPE getType() {
        return STORAGE_TYPE.SQL;
    }

    @Override
    @Deprecated
    public Storage createBulkImportProxyStorageInstance() {
        throw new UnsupportedOperationException(
                "Bulk import proxy storages are created from a pool, see openBulkImportProxyStoragePool()");
    }

    @Override
    public BulkImportProxyStoragePool openBulkImportProxyStoragePool(int maxConnections) throws DbInitException {
        return BulkImportConnectionPool.open(this, maxConnections);
    }

    @Override
    public void closeConnectionForBulkImportProxyStorage() throws StorageQueryException {
        throw new UnsupportedOperationException(
                "closeConnectionForBulkImportProxyStorage should only be called from BulkImportProxyStorage");
    }

    @Override
    public void commitTransactionForBulkImportProxyStorage() throws StorageQueryException {
        throw new UnsupportedOperationException(
                "commitTransactionForBulkImportProxyStorage should only be called from BulkImportProxyStorage");
    }

    @Override
    public void rollbackTransactionForBulkImportProxyStorage() throws StorageQueryException {
        throw new UnsupportedOperationException(
                "rollbackTransactionForBulkImportProxyStorage should only be called from BulkImportProxyStorage");
    }

    @Override
    public void loadConfig(JsonObject configJson, Set<LOG_LEVEL> logLevels, TenantIdentifier tenantIdentifier)
            throws InvalidConfigException {
        Config.loadConfig(this, configJson, logLevels, tenantIdentifier);
    }

    @Override
    public String getUserPoolId() {
        return Config.getUserPoolId(this);
    }

    @Override
    public String getConnectionPoolId() {
        return Config.getConnectionPoolId(this);
    }

    @Override
    public void assertThatConfigFromSameUserPoolIsNotConflicting(JsonObject otherConfig) throws InvalidConfigException {
        Config.assertThatConfigFromSameUserPoolIsNotConflicting(this, otherConfig);
    }

    @Override
    public void initFileLogging(String infoLogPath, String errorLogPath, OtelProvider otelProvider) {
        if (Logging.isAlreadyInitialised(this)) {
            return;
        }

        appenderLock.lock();
        try {
            Logging.initFileLogging(this, infoLogPath, errorLogPath);

            /*
             * NOTE: The log this produces is only accurate in production or development.
             *
             * For testing, it may happen that multiple processes are running at the same
             * time which can lead to one of them being the winner and its start instance
             * being attached to logger class. This would yield inaccurate processIds during
             * logging.
             *
             * Finally, during testing, the winner's logger might be removed, in which case
             * nothing will be handling logging and hikari's logs would not be outputed
             * anywhere.
             */
            final Logger infoLog = (Logger) LoggerFactory.getLogger("com.zaxxer.hikari");
            appender = new HikariLoggingAppender(this);
            appender.setOtelProvider(otelProvider);
            if (infoLog.getAppender(HikariLoggingAppender.NAME) == null) {
                infoLog.setAdditive(false);
                infoLog.addAppender(appender);
            }
        } finally {
            appenderLock.unlock();
        }
    }

    @Override
    public void stopLogging() {
        if (isBaseTenant) {
            ConnectionPool.resetNestedAcquisitionGuard();
            appenderLock.lock();
            try {
                Logging.stopLogging(this);

                final Logger infoLog = (Logger) LoggerFactory.getLogger("com.zaxxer.hikari");
                if (infoLog.getAppender(HikariLoggingAppender.NAME) != null) {
                    infoLog.detachAppender(HikariLoggingAppender.NAME);
                }
            } finally {
                appenderLock.unlock();
            }
        }
    }

    @Override
    public void initStorage(boolean shouldWait, List<TenantIdentifier> tenantIdentifiers) throws DbInitException {
        initStorage(shouldWait, tenantIdentifiers, StorageInitMode.READ_WRITE);
    }

    @Override
    public void initStorage(boolean shouldWait, List<TenantIdentifier> tenantIdentifiers,
                            StorageInitMode initMode) throws DbInitException {
        if (ConnectionPool.isAlreadyInitialised(this)) {
            return;
        }
        this.initMode = initMode;
        this.isBaseTenant = shouldWait;
        if (isBaseTenant) {
            // We are doing this so that the tests don't hang on to the first main thread
            mainThread = Thread.currentThread();
        }
        try {
            if (initMode == StorageInitMode.READ_ONLY) {
                // The core that owns this storage never writes. The schema and the tenants already exist (for
                // example this database is a replica of one that read-write cores maintain), and on a read-only
                // database every statement of the read-write initialisation below fails. So only the pool is
                // created. Its connections refuse writes (see ConnectionPool.newHikariConfig), so that a write
                // that gets this far by mistake fails at the database, also on one that accepts writes.
                Logging.info(this, "Initialising the storage in read-only mode: schema creation and tenant " +
                        "registration are skipped.", true);
                ConnectionPool.initPool(this, shouldWait, (con) -> {});
                return;
            }
            ConnectionPool.initPool(this, shouldWait, (con) -> {
                try {
                    GeneralQueries.createTablesIfNotExists(this, con);
                } catch (SQLException e) {
                    throw new StorageQueryException(e);
                }
                for (TenantIdentifier tenantIdentifier : tenantIdentifiers) {
                    try {
                        this.addTenantIdInTargetStorage_Transaction(con, tenantIdentifier);
                    } catch (DuplicateTenantException e) {
                        // ignore
                    }
                }
            });
        } catch (Exception e) {
            throw new DbInitException(e);
        }
    }

    @Override
    public <T> T startTransaction(TransactionLogic<T> logic)
            throws StorageTransactionLogicException, StorageQueryException {
        final int NUM_TRIES = 50;
        int tries = 0;
        while (true) {
            tries++;
            try {
                return startTransactionHelper(logic);
            } catch (SQLException | StorageQueryException | StorageTransactionLogicException |
                     TenantOrAppNotFoundException e) {
                Throwable actualException = e;
                if (e instanceof StorageQueryException) {
                    actualException = e.getCause();
                } else if (e instanceof StorageTransactionLogicException) {
                    actualException = ((StorageTransactionLogicException) e).actualException;
                }
                String exceptionMessage = actualException.getMessage();
                if (exceptionMessage == null) {
                    exceptionMessage = "";
                }

                // see: https://github.com/supertokens/supertokens-postgresql-plugin/pull/3

                // We set this variable to the current (or cause) exception casted to
                // PSQLException if we can safely cast it
                PSQLException psqlException = actualException instanceof PSQLException ? (PSQLException) actualException
                        : null;

                // PSQL error class 40 is transaction rollback. See:
                // https://www.postgresql.org/docs/12/errcodes-appendix.html
                boolean isPSQLRollbackException = psqlException != null
                        && psqlException.getServerErrorMessage() != null
                        && psqlException.getServerErrorMessage().getSQLState().startsWith("40");

                // We keep the old exception detection logic to ensure backwards compatibility.
                // We could get here if the new logic hits a false negative,
                // e.g., in case someone renamed constraints/tables
                boolean isDeadlockException = actualException instanceof SQLTransactionRollbackException
                        || actualException instanceof LockFailure
                        || exceptionMessage.toLowerCase().contains("concurrent update")
                        || exceptionMessage.toLowerCase().contains("concurrent delete")
                        || exceptionMessage.toLowerCase().contains("the transaction might succeed if retried") ||

                        // we have deadlock as well due to the DeadlockTest.java
                        exceptionMessage.toLowerCase().contains("deadlock");

                if ((isPSQLRollbackException || isDeadlockException) && tries < NUM_TRIES) {
                    try {
                        if(this instanceof BulkImportProxyStorage){
                            throw new StorageTransactionLogicException(new BulkImportTransactionRolledBackException(e));
                            // if the current instance is of BulkImportProxyStorage, that means we are doing a bulk import
                            // which uses nested transactions. With MySQL this retry logic doesn't going to work, we have
                            // to retry the whole "big" transaction, not just the innermost, current one.
                            // @see BulkImportTransactionRolledBackException for more explanation.
                        }
                        Thread.sleep((long) (10 + (250 + Math.min(Math.pow(2, tries), 3000)) * Math.random()));
                    } catch (InterruptedException ignored) {
                    }
                    ProcessState.getInstance(this).addState(ProcessState.PROCESS_STATE.DEADLOCK_FOUND, e);
                    // this because deadlocks are not necessarily a result of faulty logic. They can
                    // happen
                    continue;
                }

                if ((isPSQLRollbackException || isDeadlockException) && tries == NUM_TRIES) {
                    ProcessState.getInstance(this).addState(ProcessState.PROCESS_STATE.DEADLOCK_NOT_RESOLVED, e);
                }
                if (e instanceof StorageQueryException) {
                    throw (StorageQueryException) e;
                } else if (e instanceof StorageTransactionLogicException) {
                    throw (StorageTransactionLogicException) e;
                } else if  (e instanceof TenantOrAppNotFoundException) {
                    throw new StorageTransactionLogicException(e);
                }
                throw new StorageQueryException(e);
            }
        }
    }

    protected <T> T startTransactionHelper(TransactionLogic<T> logic)
            throws StorageQueryException, StorageTransactionLogicException, SQLException, TenantOrAppNotFoundException {
        Connection con = null;
        try {
            con = ConnectionPool.getConnection(this);
            con.setAutoCommit(false);
            // Transactions run at READ COMMITTED, which pooled connections are already at (the pool's
            // connectionInitSql), so there is nothing to read, set or reset around the transaction.
            // Mark this thread as holding a connection from this pool for the duration of the callback, so
            // that a nested same-pool borrow (a helper not threading `con`) is caught by ConnectionPool's
            // test-only guard against pool-exhausting call chains.
            String guardKey = ConnectionPool.enterTransaction(this);
            try {
                return logic.mainLogicAndCommit(new TransactionConnection(con));
            } finally {
                ConnectionPool.exitTransaction(guardKey);
            }
        } catch (Exception e) {
            if (con != null) {
                con.rollback();
            }
            throw e;
        } finally {
            if (con != null) {
                try {
                    con.setAutoCommit(true);
                } finally {
                    // must run even if the reset above throws: a connection that is never closed is never
                    // returned to the pool, permanently shrinking it
                    con.close();
                }
            }
        }
    }

    @Override
    public void commitTransaction(TransactionConnection con) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            sqlCon.commit();
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }

    }

    @Override
    public KeyValueInfo getLegacyAccessTokenSigningKey_Transaction(AppIdentifier appIdentifier,
                                                                   TransactionConnection con)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return GeneralQueries.getKeyValue_Transaction(this, sqlCon,
                    appIdentifier.getAsPublicTenantIdentifier(), ACCESS_TOKEN_SIGNING_KEY_NAME);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void removeLegacyAccessTokenSigningKey_Transaction(AppIdentifier appIdentifier,
                                                              TransactionConnection con) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            GeneralQueries.deleteKeyValue_Transaction(this, sqlCon,
                    appIdentifier.getAsPublicTenantIdentifier(), ACCESS_TOKEN_SIGNING_KEY_NAME);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public KeyValueInfo[] getAccessTokenSigningKeys_Transaction(AppIdentifier appIdentifier,
                                                                TransactionConnection con)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return SessionQueries.getAccessTokenSigningKeys_Transaction(this, sqlCon, appIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void addAccessTokenSigningKey_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                     KeyValueInfo info)
            throws StorageQueryException, TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            SessionQueries.addAccessTokenSigningKey_Transaction(this, sqlCon, appIdentifier, info.createdAtTime,
                    info.value);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isForeignKeyConstraintError(serverMessage, config.getAccessTokenSigningKeysTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(appIdentifier);
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void removeAccessTokenSigningKeysBefore(AppIdentifier appIdentifier, long time)
            throws StorageQueryException {
        try {
            SessionQueries.removeAccessTokenSigningKeysBefore(this, appIdentifier, time);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public KeyValueInfo getRefreshTokenSigningKey_Transaction(AppIdentifier appIdentifier,
                                                              TransactionConnection con) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return GeneralQueries.getKeyValue_Transaction(this, sqlCon,
                    appIdentifier.getAsPublicTenantIdentifier(), REFRESH_TOKEN_KEY_NAME);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void setRefreshTokenSigningKey_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                      KeyValueInfo info)
            throws StorageQueryException, TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            GeneralQueries.setKeyValue_Transaction(this, sqlCon,
                    appIdentifier.getAsPublicTenantIdentifier(), REFRESH_TOKEN_KEY_NAME, info);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @TestOnly
    @Override
    public void deleteAllInformation() throws StorageQueryException {
        if (!isTesting) {
            throw new UnsupportedOperationException("This method is only for testing");
        }
        ProcessState.getInstance(this).clear();
        try {
            initStorage(false, new ArrayList<>());
            enabled = true; // Allow get connection to work, to delete the data
            GeneralQueries.deleteAllTables(this);

            // had initStorage with false, so stop logging needs to be forced here
            isBaseTenant = true;
            stopLogging();
            close();
        } catch (SQLException e) {
            if (e.getCause() instanceof HikariPool.PoolInitializationException) {
                // this can happen if the db being connected to is not actually present.
                // So we ignore this since there are tests in which we are adding a non existent db for a tenant,
                // and we want to not throw errors in the next test wherein this function is called.
            } else {
                throw new StorageQueryException(e);
            }
        } catch (DbInitException e) {
            // ignore
        }
    }

    @Override
    public void close() {
        for (CacheInvalidationNotifications.Subscription subscription : new ArrayList<>(
                cacheInvalidationSubscriptions)) {
            subscription.close();
        }
        ConnectionPool.close(this);
    }

    @Override
    public void publishCacheInvalidation_Transaction(TransactionConnection con, String payload)
            throws StorageQueryException {
        try {
            CacheInvalidationNotifications.publish(this, (Connection) con.getConnection(), payload);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public CacheInvalidationSubscription subscribeToCacheInvalidations(CacheInvalidationListener listener) {
        CacheInvalidationNotifications.Subscription subscription = CacheInvalidationNotifications.subscribe(this,
                listener);
        cacheInvalidationSubscriptions.add(subscription);
        return subscription;
    }

    void removeCacheInvalidationSubscription(CacheInvalidationNotifications.Subscription subscription) {
        cacheInvalidationSubscriptions.remove(subscription);
    }

    @Override
    public void verifySchema(boolean strictMode) throws SchemaMismatchException, StorageQueryException {
        if (schemaVerified) {
            return;
        }
        try (Connection con = ConnectionPool.getConnectionForSchemaVerification(this)) {
            SchemaVerifier.verify(this, con);
            if (schemaMismatchMessage != null) {
                Logging.info(this, "Database schema verification now passes; resuming queries on this storage.",
                        true);
            }
            schemaMismatchMessage = null;
            schemaVerified = true;
        } catch (SchemaMismatchException e) {
            if (strictMode) {
                schemaMismatchMessage = e.getMessage();
            }
            throw e;
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void createNewSession(TenantIdentifier tenantIdentifier, String sessionHandle, String userId,
                                 String refreshTokenHash2,
                                 JsonObject userDataInDatabase, long expiry, JsonObject userDataInJWT,
                                 long createdAtTime, boolean useStaticKey)
            throws StorageQueryException, TenantOrAppNotFoundException {
        try {
            SessionQueries.createNewSession(this, tenantIdentifier, sessionHandle, userId, refreshTokenHash2,
                    userDataInDatabase, expiry, userDataInJWT, createdAtTime, useStaticKey);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isForeignKeyConstraintError(serverMessage, config.getSessionInfoTable(), "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void createNewSession_Transaction(TransactionConnection con, TenantIdentifier tenantIdentifier,
                                             String sessionHandle, String userId, String refreshTokenHash2,
                                             JsonObject userDataInDatabase, long expiry, JsonObject userDataInJWT,
                                             long createdAtTime, boolean useStaticKey)
            throws StorageQueryException, TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            SessionQueries.createNewSession_Transaction(this, sqlCon, tenantIdentifier, sessionHandle, userId,
                    refreshTokenHash2, userDataInDatabase, expiry, userDataInJWT, createdAtTime, useStaticKey);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isForeignKeyConstraintError(serverMessage, config.getSessionInfoTable(), "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteSessionsOfUser(AppIdentifier appIdentifier, String userId)
            throws StorageQueryException {
        try {
            SessionQueries.deleteSessionsOfUser(this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean deleteSessionsOfUser(TenantIdentifier tenantIdentifier, String userId)
            throws StorageQueryException {
        try {
            return SessionQueries.deleteSessionsOfUser(this, tenantIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int getNumberOfSessions(TenantIdentifier tenantIdentifier) throws StorageQueryException {
        try {
            return SessionQueries.getNumberOfSessions(this, tenantIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int deleteSession(TenantIdentifier tenantIdentifier, String[] sessionHandles) throws StorageQueryException {
        try {
            return SessionQueries.deleteSession(this, tenantIdentifier, sessionHandles);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public String[] getAllNonExpiredSessionHandlesForUser(TenantIdentifier tenantIdentifier, String userId)
            throws StorageQueryException {
        try {
            return SessionQueries.getAllNonExpiredSessionHandlesForUser(this, tenantIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteAllExpiredSessions() throws StorageQueryException {
        try {
            SessionQueries.deleteAllExpiredSessions(this);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public KeyValueInfo getKeyValue(TenantIdentifier tenantIdentifier, String key) throws StorageQueryException {
        try {
            return GeneralQueries.getKeyValue(this, tenantIdentifier, key);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void setKeyValue(TenantIdentifier tenantIdentifier, String key, KeyValueInfo info)
            throws StorageQueryException, TenantOrAppNotFoundException {
        try {
            GeneralQueries.setKeyValue(this, tenantIdentifier, key, info);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isForeignKeyConstraintError(serverMessage, config.getKeyValueTable(), "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void setStorageLayerEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    @Override
    public SessionInfo getSession(TenantIdentifier tenantIdentifier, String sessionHandle)
            throws StorageQueryException {
        try {
            return SessionQueries.getSession(this, tenantIdentifier, sessionHandle);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int updateSession(TenantIdentifier tenantIdentifier, String sessionHandle, JsonObject sessionData,
                             JsonObject jwtPayload)
            throws StorageQueryException {
        try {
            return SessionQueries.updateSession(this, tenantIdentifier, sessionHandle, sessionData, jwtPayload);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public SessionInfo getSessionInfo_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                                  String sessionHandle)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return SessionQueries.getSessionInfo_Transaction(this, sqlCon, tenantIdentifier, sessionHandle);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public SessionInfo getSessionInfo(TenantIdentifier tenantIdentifier, String sessionHandle)
            throws StorageQueryException {
        if (initMode == StorageInitMode.READ_ONLY) {
            return getSessionInfoOnStandby(tenantIdentifier, sessionHandle);
        }
        Connection con = null;
        try {
            con = ConnectionPool.getConnection(this);
            return readSessionInSnapshot(con, tenantIdentifier, sessionHandle, null);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        } finally {
            closeAfterReading(con);
        }
    }

    private SessionInfo getSessionInfoOnStandby(TenantIdentifier tenantIdentifier, String sessionHandle)
            throws StorageQueryException {
        SessionQueries.ReadDeadline deadline = new SessionQueries.ReadDeadline(
                Config.getConfig(this).getReadOnlySessionTimeoutMs());
        try (Connection con = ConnectionPool.getConnectionForReadOnlySession(this)) {
            try {
                return readSessionInSnapshot(con, tenantIdentifier, sessionHandle, deadline);
            } catch (SQLException | StorageQueryException | RuntimeException | Error failure) {
                // Do not spend another round trip rolling back after a stall or deadline expiry. pgjdbc's
                // abort closes the socket without waiting for the server; the Hikari proxy is closed below.
                try {
                    if (!con.isClosed()) {
                        con.abort(Runnable::run);
                    }
                } catch (SQLException cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
                throw failure;
            }
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    private SessionInfo readSessionInSnapshot(Connection con, TenantIdentifier tenantIdentifier, String sessionHandle,
                                              @Nullable SessionQueries.ReadDeadline deadline)
            throws SQLException, StorageQueryException {
        // Unlike startTransaction, this is one snapshot that cannot write or lock session rows.
        con.setAutoCommit(false);
        String guardKey = ConnectionPool.enterTransaction(this);
        try {
            try (Statement statement = con.createStatement()) {
                if (deadline != null) {
                    deadline.beforeRoundTrip(con);
                }
                statement.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY");
            }
            SessionInfo sessionInfo = SessionQueries.getSessionInfo_WithoutLock(this, con, tenantIdentifier,
                    sessionHandle, deadline);
            if (deadline != null) {
                deadline.beforeRoundTrip(con);
            }
            con.commit();
            if (deadline != null) {
                deadline.remainingMillis();
            }
            return sessionInfo;
        } finally {
            ConnectionPool.exitTransaction(guardKey);
        }
    }

    // Gives the connection back the way the pool expects it, whatever became of the read.
    private static void closeAfterReading(@Nullable Connection con) {
        if (con == null) {
            return;
        }
        try {
            con.rollback();
        } catch (SQLException ignored) {
            // nothing is left open that a rollback would end; the connection is closed below either way
        }
        try {
            con.setAutoCommit(true);
        } catch (SQLException ignored) {
            // closed below either way
        } finally {
            // Must run even if the reset above throws: a connection that is never closed is never returned to
            // the pool, permanently shrinking it.
            try {
                con.close();
            } catch (SQLException ignored) {
                // nothing more can be done for this connection
            }
        }
    }

    @Override
    public void updateSessionInfo_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                              String sessionHandle, String refreshTokenHash2,
                                              String prevRefreshTokenHash2, Long refreshTokenRotatedAt,
                                              long expiry, boolean useStaticKey) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            SessionQueries.updateSessionInfo_Transaction(this, sqlCon, tenantIdentifier, sessionHandle,
                    refreshTokenHash2, prevRefreshTokenHash2, refreshTokenRotatedAt, expiry, useStaticKey);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int deleteSession_Transaction(TransactionConnection con, TenantIdentifier tenantIdentifier,
                                         String[] sessionHandles) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return SessionQueries.deleteSession_Transaction(sqlCon, this, tenantIdentifier, sessionHandles);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public String[] getAllNonExpiredSessionHandlesForUser_Transaction(TransactionConnection con,
                                                                      TenantIdentifier tenantIdentifier,
                                                                      String userId)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return SessionQueries.getAllNonExpiredSessionHandlesForUser_Transaction(sqlCon, this, tenantIdentifier,
                    userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteSessionsOfUser_Transaction(TransactionConnection con, AppIdentifier appIdentifier, String userId)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            SessionQueries.deleteSessionsOfUser_Transaction(sqlCon, this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void setKeyValue_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con, String key,
                                        KeyValueInfo info)
            throws StorageQueryException, TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            GeneralQueries.setKeyValue_Transaction(this, sqlCon, tenantIdentifier, key, info);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isForeignKeyConstraintError(serverMessage, config.getKeyValueTable(), "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public KeyValueInfo getKeyValue_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                                String key) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return GeneralQueries.getKeyValue_Transaction(this, sqlCon, tenantIdentifier, key);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    void removeShutdownHook() {
        if (shutdownHook != null) {
            try {
                Runtime.getRuntime().removeShutdownHook(shutdownHook);
                shutdownHook = null;
            } catch (IllegalStateException ignored) {
            }
        }
    }

    void handleKillSignalForWhenItHappens() {
        if (shutdownHook != null) {
            return;
        }
        shutdownHook = new Thread(() -> {
            mainThread.interrupt();
        });
        Runtime.getRuntime().addShutdownHook(shutdownHook);
    }

    @Override
    public boolean canBeUsed(JsonObject configJson) throws InvalidConfigException {
        return Config.canBeUsed(configJson);
    }

    @Override
    public void updateConfigJsonFromEnv(JsonObject configJson) {
        Map<String, String> env = System.getenv();

        for (Field field : PostgreSQLConfig.class.getDeclaredFields()) {
            if (field.isAnnotationPresent(EnvName.class)) {
                String envName = field.getAnnotation(EnvName.class).value();
                String stringValue = env.get(envName);

                if (stringValue == null || stringValue.isEmpty()) {
                    continue;
                }

                if (stringValue.startsWith("\"") && stringValue.endsWith("\"")) {
                    stringValue = stringValue.substring(1, stringValue.length() - 1);
                    stringValue = stringValue
                            .replace("\\n", "\n")
                            .replace("\\t", "\t")
                            .replace("\\r", "\r")
                            .replace("\\\"", "\"")
                            .replace("\\'", "'")
                            .replace("\\\\", "\\");
                }

                // Empty/unset stringValue is already handled above (null/empty check),
                // so boxed types (Integer, Long, etc.) can safely share branches
                // with their primitive counterparts.
                if (field.getType().equals(String.class)) {
                    configJson.addProperty(field.getName(), stringValue);
                } else if (field.getType().equals(int.class) || field.getType().equals(Integer.class)) {
                    configJson.addProperty(field.getName(), Integer.parseInt(stringValue));
                } else if (field.getType().equals(long.class) || field.getType().equals(Long.class)) {
                    configJson.addProperty(field.getName(), Long.parseLong(stringValue));
                } else if (field.getType().equals(boolean.class) || field.getType().equals(Boolean.class)) {
                    configJson.addProperty(field.getName(), Boolean.parseBoolean(stringValue));
                } else if (field.getType().equals(float.class) || field.getType().equals(Float.class)) {
                    configJson.addProperty(field.getName(), Float.parseFloat(stringValue));
                } else if (field.getType().equals(double.class) || field.getType().equals(Double.class)) {
                    configJson.addProperty(field.getName(), Double.parseDouble(stringValue));
                } else {
                    throw new RuntimeException(
                            "Unknown field type " + field.getType().getName() + " for config field " + field.getName());
                }
            }
        }
    }

    @Override
    public boolean isUserIdBeingUsedInNonAuthRecipe(AppIdentifier appIdentifier, String className, String userId)
            throws StorageQueryException {
        // check if the input userId is being used in nonAuthRecipes.
        if (className.equals(SessionStorage.class.getName())) {
            try {
                return SessionQueries.doesNonExpiredSessionExistForUser(this, appIdentifier, userId);
            } catch (SQLException e) {
                throw new StorageQueryException(e);
            }
        } else if (className.equals(UserRolesStorage.class.getName())) {
            try {
                return UserRolesQueries.doesUserHaveAnyRole(this, appIdentifier, userId);
            } catch (SQLException e) {
                throw new StorageQueryException(e);
            }
        } else if (className.equals(UserMetadataStorage.class.getName())) {
            JsonObject userMetadata = getUserMetadata(appIdentifier, userId);
            return userMetadata != null;
        } else if (className.equals(EmailVerificationStorage.class.getName())) {
            try {
                return EmailVerificationQueries.isUserIdBeingUsedForEmailVerification(this, appIdentifier, userId);
            } catch (SQLException e) {
                throw new StorageQueryException(e);
            }
        } else if (className.equals(TOTPStorage.class.getName())) {
            try {
                return TOTPQueries.doesUserHaveAnyDevice(this, appIdentifier, userId);
            } catch (SQLException e) {
                throw new StorageQueryException(e);
            }
        } else if (className.equals(JWTRecipeStorage.class.getName())) {
            return false;
        } else if (className.equals(ActiveUsersStorage.class.getName())) {
            return ActiveUsersQueries.getLastActiveByUserId(this, appIdentifier, userId) != null;
        } else {
            throw new IllegalStateException("ClassName: " + className + " is not part of NonAuthRecipeStorage");
        }
    }

    @Override
    public Map<String, List<String>> findNonAuthRecipesWhereForUserIdsUsed(AppIdentifier appIdentifier,
                                                                           List<String> userIds)
            throws StorageQueryException {
        try {
            Map<String, List<String>> sessionHandlesByUserId = SessionQueries.getAllNonExpiredSessionHandlesForUsers(this, appIdentifier, userIds);
            Map<String, List<String>> rolesByUserIds = UserRolesQueries.getRolesForUsers(this, appIdentifier, userIds);
            Map<String, JsonObject> userMetadatasByIds = UserMetadataQueries.getMultipleUserMetadatas(this, appIdentifier, userIds);
            Set<String> userIdsUsedInEmailVerification = EmailVerificationQueries.findUserIdsBeingUsedForEmailVerification(this, appIdentifier, userIds);
            Map<String, List<TOTPDevice>> devicesByUserIds = TOTPQueries.getDevicesForMultipleUsers(this, appIdentifier, userIds);
            Map<String, Long> lastActivesByUserIds = ActiveUsersQueries.getLastActiveByMultipleUserIds(this, appIdentifier, userIds);

            Map<String, List<String>> nonAuthRecipeClassnamesByUserIds = new HashMap<>();
            //session recipe
            for(String userId: sessionHandlesByUserId.keySet()){
                if(!nonAuthRecipeClassnamesByUserIds.containsKey(userId)){
                    nonAuthRecipeClassnamesByUserIds.put(userId, new ArrayList<>());
                }
                nonAuthRecipeClassnamesByUserIds.get(userId).add(SessionStorage.class.getName());
            }

            //role recipe
            for(String userId: rolesByUserIds.keySet()){
                if(!nonAuthRecipeClassnamesByUserIds.containsKey(userId)){
                    nonAuthRecipeClassnamesByUserIds.put(userId, new ArrayList<>());
                }
                nonAuthRecipeClassnamesByUserIds.get(userId).add(UserRolesStorage.class.getName());
            }

            //usermetadata recipe
            for(String userId: userMetadatasByIds.keySet()){
                if(!nonAuthRecipeClassnamesByUserIds.containsKey(userId)){
                    nonAuthRecipeClassnamesByUserIds.put(userId, new ArrayList<>());
                }
                nonAuthRecipeClassnamesByUserIds.get(userId).add(UserMetadataStorage.class.getName());
            }

            //emailverification recipe
            for(String userId: userIdsUsedInEmailVerification){
                if(!nonAuthRecipeClassnamesByUserIds.containsKey(userId)){
                    nonAuthRecipeClassnamesByUserIds.put(userId, new ArrayList<>());
                }
                nonAuthRecipeClassnamesByUserIds.get(userId).add(EmailVerificationStorage.class.getName());
            }

            //totp recipe
            for(String userId: devicesByUserIds.keySet()){
                if(!nonAuthRecipeClassnamesByUserIds.containsKey(userId)){
                    nonAuthRecipeClassnamesByUserIds.put(userId, new ArrayList<>());
                }
                nonAuthRecipeClassnamesByUserIds.get(userId).add(TOTPStorage.class.getName());
            }

            //active users
            for(String userId: lastActivesByUserIds.keySet()){
                if(!nonAuthRecipeClassnamesByUserIds.containsKey(userId)){
                    nonAuthRecipeClassnamesByUserIds.put(userId, new ArrayList<>());
                }
                nonAuthRecipeClassnamesByUserIds.get(userId).add(ActiveUsersStorage.class.getName());
            }

            return nonAuthRecipeClassnamesByUserIds;
        } catch (SQLException | StorageTransactionLogicException exc) {
            throw new StorageQueryException(exc);
        }
    }

    @TestOnly
    @Override
    public void addInfoToNonAuthRecipesBasedOnUserId(TenantIdentifier tenantIdentifier, String className, String userId)
            throws StorageQueryException {
        if (!isTesting) {
            throw new UnsupportedOperationException("This method is only for testing");
        }
        // add entries to nonAuthRecipe tables with input userId
        if (className.equals(SessionStorage.class.getName())) {
            try {
                createNewSession(tenantIdentifier, "sessionHandle", userId, "refreshTokenHash",
                        new JsonObject(),
                        System.currentTimeMillis() + 1000000, new JsonObject(), System.currentTimeMillis(), false);
            } catch (Exception e) {
                throw new StorageQueryException(e);
            }
        } else if (className.equals(UserRolesStorage.class.getName())) {
            try {
                String role = "testRole";
                this.startTransaction(con -> {
                    try {
                        createNewRoleOrDoNothingIfExists_Transaction(tenantIdentifier.toAppIdentifier(), con, role);
                    } catch (TenantOrAppNotFoundException e) {
                        throw new IllegalStateException(e);
                    }
                    return null;
                });
                try {
                    addRoleToUser(tenantIdentifier, userId, role);
                } catch (Exception e) {
                    throw new StorageTransactionLogicException(e);
                }
            } catch (StorageTransactionLogicException e) {
                throw new StorageQueryException(e.actualException);
            }
        } else if (className.equals(EmailVerificationStorage.class.getName())) {
            try {
                EmailVerificationTokenInfo info = new EmailVerificationTokenInfo(userId, "someToken", 10000,
                        "test123@example.com");
                addEmailVerificationToken(tenantIdentifier, info);

            } catch (DuplicateEmailVerificationTokenException e) {
                throw new StorageQueryException(e);
            } catch (TenantOrAppNotFoundException e) {
                throw new IllegalStateException(e);
            }
        } else if (className.equals(UserMetadataStorage.class.getName())) {
            JsonObject data = new JsonObject();
            data.addProperty("test", "testData");
            try {
                this.startTransaction(con -> {
                    try {
                        setUserMetadata_Transaction(tenantIdentifier.toAppIdentifier(), con, userId, data);
                    } catch (TenantOrAppNotFoundException e) {
                        throw new StorageTransactionLogicException(e);
                    }
                    return null;
                });
            } catch (StorageTransactionLogicException e) {
                if (e.actualException instanceof TenantOrAppNotFoundException) {
                    throw new IllegalStateException(e);
                }
                throw new StorageQueryException(e);
            }
        } else if (className.equals(TOTPStorage.class.getName())) {
            try {
                TOTPDevice device = new TOTPDevice(userId, "testDevice", "secret", 0, 30, false,
                        System.currentTimeMillis());
                this.startTransaction(con -> {
                    try {
                        long now = System.currentTimeMillis();
                        Connection sqlCon = (Connection) con.getConnection();
                        TOTPQueries.createDevice_Transaction(this, sqlCon, tenantIdentifier.toAppIdentifier(), device);
                        TOTPQueries.insertUsedCode_Transaction(this,
                                sqlCon, tenantIdentifier,
                                new TOTPUsedCode(userId, "123456", true, 1000 + now, now));
                    } catch (SQLException e) {
                        throw new StorageTransactionLogicException(e);
                    }
                    return null;
                });

            } catch (StorageTransactionLogicException e) {
                throw new StorageQueryException(e.actualException);
            }
        } else if (className.equals(JWTRecipeStorage.class.getName())) {
            /* Since JWT recipe tables do not store userId we do not add any data to them */

        } else if (className.equals(BulkImportStorage.class.getName())){
            //ignore
        } else if (className.equals(OAuthStorage.class.getName())) {
            /* Since OAuth recipe tables do not store userId we do not add any data to them */
        } else if (className.equals(SAMLStorage.class.getName())) {
            //ignore
        } else if (className.equals(ActiveUsersStorage.class.getName())) {
            try {
                ActiveUsersQueries.updateUserLastActive(this, tenantIdentifier.toAppIdentifier(), userId);
            } catch (SQLException e) {
                throw new StorageQueryException(e);
            }
        } else {
            throw new IllegalStateException("ClassName: " + className + " is not part of NonAuthRecipeStorage");
        }
    }

    // Track which auxiliary databases have already been DROP'd + CREATE'd in this JVM.
    // The first call per DB name does a full DROP + CREATE for clean state between tests.
    // Subsequent calls for the same DB name skip the DROP/CREATE entirely — avoiding the ~5s
    // block that occurs when DROP DATABASE hits a database with active HikariCP connections.
    private static final java.util.Set<String> ensuredDatabases = java.util.concurrent.ConcurrentHashMap.newKeySet();

    @Override
    public void modifyConfigToAddANewUserPoolForTesting(JsonObject config, int poolNumber) {
        // Use worker-specific database names to avoid conflicts during parallel test execution
        String workerId = System.getProperty("org.gradle.test.worker", "");
        String dbName = workerId.isEmpty() ? "st" + poolNumber : "st" + poolNumber + "_w" + workerId;

        // Only auto-create databases for standard pool numbers (0-50).
        // Higher pool numbers (like 1000) are used in tests that expect the database
        // NOT to exist (for testing error handling).
        if (poolNumber >= 0 && poolNumber <= 50) {
            if (ensuredDatabases.add(dbName)) {
                // First time seeing this DB in this JVM — do the full DROP + CREATE
                ensureTestDatabaseExists(dbName, config);
            }
            // Otherwise, the DB was already created earlier in this JVM — skip
        }

        config.add("postgresql_database_name", new JsonPrimitive(dbName));
    }

    /**
     * Helper method to get configuration values from environment variables or system properties.
     */
    private static String getConfigValue(String name, String defaultValue) {
        String value = System.getenv(name);
        if (value == null || value.isEmpty()) {
            value = System.getProperty(name);
        }
        return (value != null && !value.isEmpty()) ? value : defaultValue;
    }

    /**
     * Ensures a test database exists, creating it if necessary.
     * This is called during test setup to create auxiliary databases for multitenancy tests.
     */
    private void ensureTestDatabaseExists(String dbName, JsonObject config) {
        // Get connection info from config or use defaults
        // Check both environment variables and system properties, matching DatabaseTestHelper behavior
        String host = config.has("postgresql_host")
            ? config.get("postgresql_host").getAsString()
            : getConfigValue("TEST_PG_HOST", "localhost");
        String port = config.has("postgresql_port")
            ? String.valueOf(config.get("postgresql_port").getAsInt())
            : getConfigValue("TEST_PG_PORT", getConfigValue("ST_POSTGRESQL_PLUGIN_SERVER_PORT", "5432"));
        String user = config.has("postgresql_user")
            ? config.get("postgresql_user").getAsString()
            : getConfigValue("TEST_PG_USER", "root");
        String password = config.has("postgresql_password")
            ? config.get("postgresql_password").getAsString()
            : getConfigValue("TEST_PG_PASSWORD", "root");

        String adminUrl = "jdbc:postgresql://" + host + ":" + port + "/postgres";

        try {
            // Ensure driver is loaded
            Class.forName("org.postgresql.Driver");
        } catch (ClassNotFoundException e) {
            // Driver should already be available
            return;
        }

        try (Connection conn = DriverManager.getConnection(adminUrl, user, password);
             Statement stmt = conn.createStatement()) {

            // Terminate any lingering connections from previous test runs, then drop for clean state.
            try {
                stmt.executeUpdate(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '" + dbName + "' AND pid <> pg_backend_pid()");
            } catch (SQLException ignored) {
                // pg_stat_activity query might fail on some setups
            }

            try {
                stmt.executeUpdate("DROP DATABASE IF EXISTS " + dbName);
            } catch (SQLException ignored) {
                // Ignore errors - database might still have connections
            }

            // Create fresh database
            stmt.executeUpdate("CREATE DATABASE " + dbName);

        } catch (SQLException e) {
            // Database might already exist or creation failed - log but don't fail
            // The actual connection attempt will surface any real issues
            System.err.println("[Start] Warning: Could not create test database " + dbName + ": " + e.getMessage());
        }
    }

    @Override
    public String[] getProtectedConfigsFromSuperTokensSaaSUsers() {
        return PROTECTED_DB_CONFIG;
    }

    @Override
    public AuthRecipeUserInfo signUp(TenantIdentifier tenantIdentifier, String id, String email, String passwordHash,
                                     long timeJoined)
            throws StorageQueryException, DuplicateUserIdException, DuplicateEmailException,
            TenantOrAppNotFoundException {
        try {
            return EmailPasswordQueries.signUp(this, tenantIdentifier, id, email, passwordHash, timeJoined);
        } catch (StorageTransactionLogicException eTemp) {
            Exception e = eTemp.actualException;
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isUniqueConstraintError(serverMessage, config.getEmailPasswordUserToTenantTable(), "email")) {
                    throw new DuplicateEmailException();
                } else if (isPrimaryKeyError(serverMessage, config.getRecipeUserTenantsTable())) {
                    throw new DuplicateEmailException();
                } else if (isPrimaryKeyError(serverMessage, config.getEmailPasswordUsersTable())
                        || isPrimaryKeyError(serverMessage, config.getUsersTable())
                        || isPrimaryKeyError(serverMessage, config.getEmailPasswordUserToTenantTable())
                        || isPrimaryKeyError(serverMessage, config.getAppIdToUserIdTable())) {
                    throw new DuplicateUserIdException();
                } else if (isForeignKeyConstraintError(serverMessage, config.getEmailPasswordUsersTable(), "user_id")) {
                    // This should never happen because we add the user to app_id_to_user_id table first
                    throw new IllegalStateException("should never come here");
                } else if (isForeignKeyConstraintError(serverMessage, config.getAppIdToUserIdTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier.toAppIdentifier());
                } else if (isForeignKeyConstraintError(serverMessage, config.getUsersTable(), "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);
                }
            }

            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo signUp_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                                 String id, String email, String passwordHash, long timeJoined)
            throws StorageQueryException, DuplicateUserIdException, DuplicateEmailException,
            TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return EmailPasswordQueries.signUp_Transaction(this, sqlCon, tenantIdentifier, id, email, passwordHash,
                    timeJoined);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isUniqueConstraintError(serverMessage, config.getEmailPasswordUserToTenantTable(), "email")) {
                    throw new DuplicateEmailException();
                } else if (isPrimaryKeyError(serverMessage, config.getRecipeUserTenantsTable())) {
                    throw new DuplicateEmailException();
                } else if (isPrimaryKeyError(serverMessage, config.getEmailPasswordUsersTable())
                        || isPrimaryKeyError(serverMessage, config.getUsersTable())
                        || isPrimaryKeyError(serverMessage, config.getEmailPasswordUserToTenantTable())
                        || isPrimaryKeyError(serverMessage, config.getAppIdToUserIdTable())) {
                    throw new DuplicateUserIdException();
                } else if (isForeignKeyConstraintError(serverMessage, config.getEmailPasswordUsersTable(), "user_id")) {
                    // This should never happen because we add the user to app_id_to_user_id table first
                    throw new IllegalStateException("should never come here");
                } else if (isForeignKeyConstraintError(serverMessage, config.getAppIdToUserIdTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier.toAppIdentifier());
                } else if (isForeignKeyConstraintError(serverMessage, config.getUsersTable(), "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);
                }
            }

            throw new StorageQueryException(e);
        }
    }

    @Override
    public void signUpMultipleViaBulkImport_Transaction(TransactionConnection connection, List<EmailPasswordImportUser> users)
            throws StorageQueryException, StorageTransactionLogicException {
        try {
            Connection sqlConnection = (Connection) connection.getConnection();
            EmailPasswordQueries.importUsers_Transaction(this, sqlConnection, users);
        } catch (StorageQueryException | StorageTransactionLogicException e) {
            Throwable actual = e.getCause();
            if (actual instanceof BatchUpdateException batchUpdateException) {
                Map<String, Exception> errorByPosition = new HashMap<>();
                SQLException nextException = batchUpdateException.getNextException();
                while (nextException != null) {

                    if (nextException instanceof PSQLException) {
                        PostgreSQLConfig config = Config.getConfig(this);
                        ServerErrorMessage serverMessage = ((PSQLException) nextException).getServerErrorMessage();

                        int position = getErroneousEntryPosition(batchUpdateException);
                        if (isUniqueConstraintError(serverMessage, config.getEmailPasswordUserToTenantTable(),
                                "email")) {

                            errorByPosition.put(users.get(position).userId, new DuplicateEmailException());

                        } else if (isPrimaryKeyError(serverMessage, config.getRecipeUserTenantsTable())) {
                            EmailPasswordImportUser user = null;
                            for (var u : users) {
                                if (position < u.recipeUserTenantIds.size()) {
                                    user = u;
                                    break;
                                }
                                position -= u.recipeUserTenantIds.size();
                            }
                            assert user != null;
                            errorByPosition.put(user.userId, new DuplicateEmailException());
                        } else if (isPrimaryKeyError(serverMessage, config.getRecipeUserAccountInfosTable())) {
                            errorByPosition.put(users.get(position).userId,
                                    new IllegalStateException("should never happen"));
                        } else if (isPrimaryKeyError(serverMessage, config.getThirdPartyUsersTable())
                                || isPrimaryKeyError(serverMessage, config.getUsersTable())
                                || isPrimaryKeyError(serverMessage, config.getThirdPartyUserToTenantTable())
                                || isPrimaryKeyError(serverMessage, config.getAppIdToUserIdTable())) {
                            errorByPosition.put(users.get(position).userId,
                                    new io.supertokens.pluginInterface.thirdparty.exception.DuplicateUserIdException());
                        } else if (isForeignKeyConstraintError(serverMessage, config.getAppIdToUserIdTable(), "app_id")) {
                            errorByPosition.put(users.get(position).userId, new TenantOrAppNotFoundException(users.get(position).appIdentifier));
                        } else if (isForeignKeyConstraintError(serverMessage, config.getUsersTable(), "tenant_id")) {
                            EmailPasswordImportUser user = null;
                            for (var u : users) {
                                if (position < u.recipeUserTenantIds.size()) {
                                    user = u;
                                    break;
                                }
                                position -= u.recipeUserTenantIds.size();
                            }
                            assert user != null;
                            errorByPosition.put(user.userId, new TenantOrAppNotFoundException(new TenantIdentifier(user.appIdentifier.getConnectionUriDomain(), user.appIdentifier.getAppId(), user.recipeUserTenantIds.get(position))));
                        }
                    }
                    nextException = nextException.getNextException();
                }
                throw new StorageTransactionLogicException(new BulkImportBatchInsertException("emailpassword errors", errorByPosition));
            }
            throw new StorageQueryException(e);
        }
    }

    private static int getErroneousEntryPosition(BatchUpdateException batchUpdateException) {
        String errorMessage = batchUpdateException.getMessage();
        String searchFor = "Batch entry ";
        int searchForIndex = errorMessage.indexOf("Batch entry ");
        String entryIndex = errorMessage.substring(searchForIndex + searchFor.length(), errorMessage.indexOf(" ", searchForIndex + searchFor.length()));
        int position = Integer.parseInt(entryIndex);
        return position;
    }

    @Override
    public void deleteEmailPasswordUser_Transaction(TransactionConnection con, AppIdentifier appIdentifier,
                                                    String userId, boolean deleteUserIdMappingToo)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            EmailPasswordQueries.deleteUser_Transaction(sqlCon, this, appIdentifier, userId, deleteUserIdMappingToo);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void addPasswordResetToken(AppIdentifier appIdentifier, PasswordResetTokenInfo passwordResetTokenInfo)
            throws StorageQueryException, UnknownUserIdException, DuplicatePasswordResetTokenException {
        try {
            EmailPasswordQueries.addPasswordResetToken(this, appIdentifier, passwordResetTokenInfo.userId,
                    passwordResetTokenInfo.token, passwordResetTokenInfo.tokenExpiry, passwordResetTokenInfo.email);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isPrimaryKeyError(serverMessage, Config.getConfig(this).getPasswordResetTokensTable())) {
                    throw new DuplicatePasswordResetTokenException();
                } else if (isForeignKeyConstraintError(serverMessage,
                        Config.getConfig(this).getPasswordResetTokensTable(), "user_id")) {
                    throw new UnknownUserIdException();
                }
            }

            throw new StorageQueryException(e);
        }
    }

    @Override
    public PasswordResetTokenInfo getPasswordResetTokenInfo(AppIdentifier appIdentifier, String token)
            throws StorageQueryException {
        try {
            return EmailPasswordQueries.getPasswordResetTokenInfo(this, appIdentifier, token);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public PasswordResetTokenInfo[] getAllPasswordResetTokenInfoForUser(AppIdentifier appIdentifier,
                                                                        String userId) throws StorageQueryException {
        try {
            return EmailPasswordQueries.getAllPasswordResetTokenInfoForUser(this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public PasswordResetTokenInfo[] getAllPasswordResetTokenInfoForUser_Transaction(AppIdentifier appIdentifier,
                                                                                    TransactionConnection con,
                                                                                    String userId)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return EmailPasswordQueries.getAllPasswordResetTokenInfoForUser_Transaction(this, sqlCon, appIdentifier,
                    userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteAllPasswordResetTokensForUser_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                                String userId)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            EmailPasswordQueries.deleteAllPasswordResetTokensForUser_Transaction(this, sqlCon, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateUsersPassword_Transaction(AppIdentifier appIdentifier, TransactionConnection con, String userId,
                                                String newPassword)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            EmailPasswordQueries.updateUsersPassword_Transaction(this, sqlCon, appIdentifier, userId, newPassword);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateUsersEmail_Transaction(AppIdentifier appIdentifier, TransactionConnection conn, String userId,
                                             String email)
            throws StorageQueryException, DuplicateEmailException, EmailChangeNotAllowedException,
            UnknownUserIdException {
        Connection sqlCon = (Connection) conn.getConnection();
        try {
            MigrationMode mode = Config.getConfig(this).getMigrationMode();
            // Acquire lock to get LockedUser for the new API
            LockedUser lockedUser = UserLockingQueries.lockUser(this, sqlCon, appIdentifier, userId);
            if (mode.writesToNewTables()) {
                AccountInfoQueries.updateAccountInfo_Transaction(this, sqlCon, appIdentifier, lockedUser,
                        ACCOUNT_INFO_TYPE.EMAIL, email);
            } else {
                // In legacy mode, AccountInfoQueries is not used, so we need to check for
                // email conflicts with other primary users manually
                AuthRecipeUserInfo user = GeneralQueries.getPrimaryUserInfoForUserId_Transaction(this, sqlCon,
                        appIdentifier, userId);
                if (user != null && user.isPrimaryUser) {
                    lockLegacyAccountInfoKeys_Transaction(sqlCon, appIdentifier,
                            List.of("email~" + email));
                    // Reads below stay on the transaction's own connection: other transactions may be queued on
                    // the lock above while holding pool connections, so this one must not need another.
                    for (String tenantId : user.tenantIds) {
                        AuthRecipeUserInfo[] existingUsers = GeneralQueries.listPrimaryUsersByEmail_legacy_Transaction(
                                this, sqlCon, new TenantIdentifier(
                                        appIdentifier.getConnectionUriDomain(), appIdentifier.getAppId(), tenantId),
                                email);
                        for (AuthRecipeUserInfo existingUser : existingUsers) {
                            if (existingUser.isPrimaryUser
                                    && !existingUser.getSupertokensUserId().equals(user.getSupertokensUserId())
                                    && existingUser.tenantIds.contains(tenantId)) {
                                throw new EmailChangeNotAllowedException();
                            }
                        }
                    }
                }
            }
            EmailPasswordQueries.updateUsersEmail_Transaction(this, sqlCon, appIdentifier, userId, email);
        } catch (SQLException e) {
            if (e instanceof PSQLException && isUniqueConstraintError(((PSQLException) e).getServerErrorMessage(),
                    Config.getConfig(this).getEmailPasswordUserToTenantTable(), "email")) {
                throw new DuplicateEmailException();
            }

            throw new StorageQueryException(e);
        } catch (DuplicatePhoneNumberException | DuplicateThirdPartyUserException | PhoneNumberChangeNotAllowedException e) {
            throw new IllegalStateException("should never happen");
        } catch (UserNotFoundForLockingException e) {
            throw new UnknownUserIdException();
        }
    }

    @Override
    public void deleteExpiredEmailVerificationTokens() throws StorageQueryException {
        try {
            EmailVerificationQueries.deleteExpiredEmailVerificationTokens(this);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public EmailVerificationTokenInfo[] getAllEmailVerificationTokenInfoForUser_Transaction(
            TenantIdentifier tenantIdentifier,
            TransactionConnection con,
            String userId, String email)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return EmailVerificationQueries.getAllEmailVerificationTokenInfoForUser_Transaction(this, sqlCon,
                    tenantIdentifier, userId, email);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteAllEmailVerificationTokensForUser_Transaction(TenantIdentifier tenantIdentifier,
                                                                    TransactionConnection con, String userId,
                                                                    String email) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            EmailVerificationQueries.deleteAllEmailVerificationTokensForUser_Transaction(this, sqlCon, tenantIdentifier,
                    userId, email);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateIsEmailVerified_Transaction(AppIdentifier appIdentifier, TransactionConnection con, String userId,
                                                  String email,
                                                  boolean isEmailVerified)
            throws StorageQueryException, TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            EmailVerificationQueries.updateUsersIsEmailVerified_Transaction(this, sqlCon, appIdentifier, userId,
                    email,
                    isEmailVerified);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isForeignKeyConstraintError(serverMessage, config.getEmailVerificationTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(appIdentifier);
                }
            }

            boolean isPSQLPrimKeyError = e instanceof PSQLException && isPrimaryKeyError(
                    ((PSQLException) e).getServerErrorMessage(),
                    Config.getConfig(this).getEmailVerificationTable());

            if (!isEmailVerified || !isPSQLPrimKeyError) {
                throw new StorageQueryException(e);
            }
            // we do not throw an error since the email is already verified
        }
    }

    /**
     * Update the isEmailVerified column for multiple users in the email verification table. This method is used in the
     * Bulk Migration process.
     * Important note: this method expects a Map of email to userId, but if there is an error in the batch processing,
     * it will throw a BulkImportBatchInsertException with a map of userid to Exception, based on the position of the
     * erroneous item in the batch.
     * This means, that the underlying map implementation must be one that preserves iteration order (LinkedHashMap
     * is a good choice) and this is the responsibility of the caller to ensure that the passed map is such.
     */
    @Override
    public void updateMultipleIsEmailVerified_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                          Map<String, String> emailToUserId, boolean isEmailVerified)
            throws StorageQueryException, TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            EmailVerificationQueries.updateMultipleUsersIsEmailVerified_Transaction(this, sqlCon, appIdentifier,
                    emailToUserId, isEmailVerified);
        } catch (SQLException e) {
            if (e instanceof BatchUpdateException batchUpdateException) {
                SQLException nextException = batchUpdateException.getNextException();
                Map<String, Exception> errorByPosition = new HashMap<>();
                    while (nextException != null) {

                        if (nextException instanceof PSQLException) {
                            PostgreSQLConfig config = Config.getConfig(this);
                            ServerErrorMessage serverMessage = ((PSQLException) nextException).getServerErrorMessage();

                            int position = getErroneousEntryPosition(batchUpdateException);
                            String userid = ((Map.Entry<String, String>) emailToUserId.entrySet().toArray()[position]).getKey();
                            if (isNullConstraintError(serverMessage, config.getEmailVerificationTable(), "email")) {
                                errorByPosition.put(userid, new NullPointerException("email is null"));
                            } else if (isPrimaryKeyError(serverMessage, config.getEmailVerificationTable())) {
                                errorByPosition.put(userid,
                                        new DuplicateEmailException());
                            }
                            if (isForeignKeyConstraintError(serverMessage, config.getEmailVerificationTable(),
                                    "app_id")) {
                                throw new TenantOrAppNotFoundException(appIdentifier);
                            }
                        }

                        nextException = nextException.getNextException();
                    }
                    throw new StorageQueryException(
                            new BulkImportBatchInsertException("emailverification errors", errorByPosition));
                }
                throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteEmailVerificationUserInfo_Transaction(TransactionConnection con, AppIdentifier appIdentifier,
                                                            String userId)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            EmailVerificationQueries.deleteUserInfo_Transaction(sqlCon, this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean deleteEmailVerificationUserInfo(TenantIdentifier tenantIdentifier, String userId)
            throws StorageQueryException {
        try {
            return EmailVerificationQueries.deleteUserInfo(this, tenantIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void addEmailVerificationToken(TenantIdentifier tenantIdentifier,
                                          EmailVerificationTokenInfo emailVerificationInfo)
            throws StorageQueryException, DuplicateEmailVerificationTokenException, TenantOrAppNotFoundException {
        try {
            EmailVerificationQueries.addEmailVerificationToken(this, tenantIdentifier, emailVerificationInfo.userId,
                    emailVerificationInfo.token, emailVerificationInfo.tokenExpiry, emailVerificationInfo.email);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isPrimaryKeyError(serverMessage, config.getEmailVerificationTokensTable())) {
                    throw new DuplicateEmailVerificationTokenException();
                }

                if (isForeignKeyConstraintError(serverMessage, config.getEmailVerificationTokensTable(),
                        "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);
                }
            }

            throw new StorageQueryException(e);
        }
    }

    @Override
    public EmailVerificationTokenInfo getEmailVerificationTokenInfo(TenantIdentifier tenantIdentifier, String token)
            throws StorageQueryException {
        try {
            return EmailVerificationQueries.getEmailVerificationTokenInfo(this, tenantIdentifier, token);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void revokeAllTokens(TenantIdentifier tenantIdentifier, String userId, String email) throws
            StorageQueryException {
        try {
            EmailVerificationQueries.revokeAllTokens(this, tenantIdentifier, userId, email);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void unverifyEmail(AppIdentifier appIdentifier, String userId, String email) throws StorageQueryException {
        try {
            EmailVerificationQueries.unverifyEmail(this, appIdentifier, userId, email);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public EmailVerificationTokenInfo[] getAllEmailVerificationTokenInfoForUser(TenantIdentifier
                                                                                        tenantIdentifier,
                                                                                String userId, String email)
            throws StorageQueryException {
        try {
            return EmailVerificationQueries.getAllEmailVerificationTokenInfoForUser(this, tenantIdentifier, userId,
                    email);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean isEmailVerified(AppIdentifier appIdentifier, String userId, String email)
            throws StorageQueryException {
        try {
            return EmailVerificationQueries.isEmailVerified(this, appIdentifier, userId, email);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateIsEmailVerifiedToExternalUserId(AppIdentifier appIdentifier, String supertokensUserId,
                                                      String externalUserId) throws StorageQueryException {
        EmailVerificationQueries.updateIsEmailVerifiedToExternalUserId(this, appIdentifier, supertokensUserId,
                externalUserId);
    }

    @Override
    public void updateMultipleIsEmailVerifiedToExternalUserIds(AppIdentifier appIdentifier,
                                                               Map<String, String> supertokensUserIdToExternalUserId)
            throws StorageQueryException {
        EmailVerificationQueries.updateMultipleIsEmailVerifiedToExternalUserIds(this, appIdentifier, supertokensUserIdToExternalUserId);
    }

    @Override
    public void deleteExpiredPasswordResetTokens() throws StorageQueryException {
        try {
            EmailPasswordQueries.deleteExpiredPasswordResetTokens(this);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateUserEmail_Transaction(AppIdentifier appIdentifier, TransactionConnection con, String userId,
                                            String thirdPartyId, String thirdPartyUserId,
                                            String newEmail)
            throws StorageQueryException, EmailChangeNotAllowedException, DuplicateEmailException,
            UnknownUserIdException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            MigrationMode mode = Config.getConfig(this).getMigrationMode();
            // Acquire lock to get LockedUser for the new API
            LockedUser lockedUser = UserLockingQueries.lockUser(this, sqlCon, appIdentifier, userId);
            if (mode.writesToNewTables()) {
                AccountInfoQueries.updateAccountInfo_Transaction(this, sqlCon, appIdentifier, lockedUser,
                        ACCOUNT_INFO_TYPE.EMAIL, newEmail);
            } else {
                // In legacy mode, AccountInfoQueries is not used, so we need to check for
                // email conflicts with other primary users manually (app-scoped to handle cross-tenant linking)
                AuthRecipeUserInfo user = GeneralQueries.getPrimaryUserInfoForUserId_Transaction(this, sqlCon,
                        appIdentifier, userId);
                if (user != null && user.isPrimaryUser) {
                    lockLegacyAccountInfoKeys_Transaction(sqlCon, appIdentifier,
                            List.of("email~" + newEmail));
                    AuthRecipeUserInfo[] existingUsers = GeneralQueries.listPrimaryUsersByEmail_legacy_forApp_Transaction(
                            this, sqlCon, appIdentifier, newEmail);
                    for (AuthRecipeUserInfo existingUser : existingUsers) {
                        if (existingUser.isPrimaryUser
                                && !existingUser.getSupertokensUserId().equals(user.getSupertokensUserId())) {
                            // Check if they share any tenant
                            for (String tenantId : user.tenantIds) {
                                if (existingUser.tenantIds.contains(tenantId)) {
                                    throw new EmailChangeNotAllowedException();
                                }
                            }
                        }
                    }
                }
            }
            int updatedRows = ThirdPartyQueries.updateUserEmail_Transaction(this, sqlCon, appIdentifier, userId,
                    thirdPartyId, thirdPartyUserId, newEmail);
            if (updatedRows != 1) {
                // userId does not hold this third party login method; nothing must be changed.
                throw new UnknownUserIdException();
            }
        } catch (PhoneNumberChangeNotAllowedException | DuplicatePhoneNumberException | DuplicateThirdPartyUserException e) {
            throw new IllegalStateException("should never happen");
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        } catch (UserNotFoundForLockingException e) {
            throw new UnknownUserIdException();
        }
    }

    @Override
    public AuthRecipeUserInfo signUp(
            TenantIdentifier tenantIdentifier, String id, String email,
            LoginMethod.ThirdParty thirdParty, long timeJoined)
            throws StorageQueryException, io.supertokens.pluginInterface.thirdparty.exception.DuplicateUserIdException,
            DuplicateThirdPartyUserException, TenantOrAppNotFoundException {
        try {
            return ThirdPartyQueries.signUp(this, tenantIdentifier, id, email, thirdParty, timeJoined);
        } catch (StorageTransactionLogicException eTemp) {
            Exception e = eTemp.actualException;
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isUniqueConstraintError(serverMessage, config.getThirdPartyUserToTenantTable(),
                        "third_party_user_id")) {
                    throw new DuplicateThirdPartyUserException();

                } else if (isPrimaryKeyError(serverMessage, config.getRecipeUserTenantsTable())) {
                    throw new DuplicateThirdPartyUserException();

                } else if (isPrimaryKeyError(serverMessage, config.getThirdPartyUsersTable())
                        || isPrimaryKeyError(serverMessage, config.getUsersTable())
                        || isPrimaryKeyError(serverMessage, config.getThirdPartyUserToTenantTable())
                        || isPrimaryKeyError(serverMessage, config.getAppIdToUserIdTable())) {
                    throw new io.supertokens.pluginInterface.thirdparty.exception.DuplicateUserIdException();

                } else if (isForeignKeyConstraintError(serverMessage, config.getThirdPartyUsersTable(), "user_id")) {
                    // This should never happen because we add the user to app_id_to_user_id table first
                    throw new IllegalStateException("should never come here");

                } else if (isForeignKeyConstraintError(serverMessage, config.getAppIdToUserIdTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier.toAppIdentifier());

                } else if (isForeignKeyConstraintError(serverMessage, config.getUsersTable(), "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);

                }


            }

            throw new StorageQueryException(eTemp.actualException);
        }
    }

    @Override
    public AuthRecipeUserInfo signUp_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                                 String id, String email, LoginMethod.ThirdParty thirdParty,
                                                 long timeJoined)
            throws StorageQueryException, io.supertokens.pluginInterface.thirdparty.exception.DuplicateUserIdException,
            DuplicateThirdPartyUserException, TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return ThirdPartyQueries.signUp_Transaction(this, sqlCon, tenantIdentifier, id, email, thirdParty,
                    timeJoined);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isUniqueConstraintError(serverMessage, config.getThirdPartyUserToTenantTable(),
                        "third_party_user_id")) {
                    throw new DuplicateThirdPartyUserException();

                } else if (isPrimaryKeyError(serverMessage, config.getRecipeUserTenantsTable())) {
                    throw new DuplicateThirdPartyUserException();

                } else if (isPrimaryKeyError(serverMessage, config.getThirdPartyUsersTable())
                        || isPrimaryKeyError(serverMessage, config.getUsersTable())
                        || isPrimaryKeyError(serverMessage, config.getThirdPartyUserToTenantTable())
                        || isPrimaryKeyError(serverMessage, config.getAppIdToUserIdTable())) {
                    throw new io.supertokens.pluginInterface.thirdparty.exception.DuplicateUserIdException();

                } else if (isForeignKeyConstraintError(serverMessage, config.getThirdPartyUsersTable(), "user_id")) {
                    // This should never happen because we add the user to app_id_to_user_id table first
                    throw new IllegalStateException("should never come here");

                } else if (isForeignKeyConstraintError(serverMessage, config.getAppIdToUserIdTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier.toAppIdentifier());

                } else if (isForeignKeyConstraintError(serverMessage, config.getUsersTable(), "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);

                }
            }

            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteThirdPartyUser_Transaction(TransactionConnection con, AppIdentifier appIdentifier, String userId,
                                                 boolean deleteUserIdMappingToo)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            ThirdPartyQueries.deleteUser_Transaction(sqlCon, this, appIdentifier, userId, deleteUserIdMappingToo);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void importThirdPartyUsers_Transaction(TransactionConnection con,
                                                  List<ThirdPartyImportUser> users)
            throws StorageQueryException, StorageTransactionLogicException, TenantOrAppNotFoundException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            ThirdPartyQueries.importUser_Transaction(this, sqlCon, users);
        } catch (SQLException e) {
                if (e instanceof BatchUpdateException batchUpdateException) {
                    Map<String, Exception> errorByPosition = new HashMap<>();
                    SQLException nextException = batchUpdateException.getNextException();
                    while (nextException != null) {

                        if (nextException instanceof PSQLException) {
                            PostgreSQLConfig config = Config.getConfig(this);
                            ServerErrorMessage serverMessage = ((PSQLException) nextException).getServerErrorMessage();

                            int position = getErroneousEntryPosition(batchUpdateException);
                            if (isUniqueConstraintError(serverMessage, config.getThirdPartyUserToTenantTable(),
                                    "third_party_user_id")) {

                                errorByPosition.put(users.get(position).userId, new DuplicateThirdPartyUserException());

                            } else if (isPrimaryKeyError(serverMessage, config.getRecipeUserTenantsTable())) {
                                errorByPosition.put(users.get(position / 2).userId, new DuplicateThirdPartyUserException());

                            } else if (isPrimaryKeyError(serverMessage, config.getRecipeUserAccountInfosTable())) {
                                errorByPosition.put(users.get(position).userId,
                                        new IllegalStateException("should never happen"));

                            } else if (isPrimaryKeyError(serverMessage, config.getThirdPartyUsersTable())
                                    || isPrimaryKeyError(serverMessage, config.getUsersTable())
                                    || isPrimaryKeyError(serverMessage, config.getThirdPartyUserToTenantTable())
                                    || isPrimaryKeyError(serverMessage, config.getAppIdToUserIdTable())) {
                                errorByPosition.put(users.get(position).userId,
                                        new io.supertokens.pluginInterface.thirdparty.exception.DuplicateUserIdException());
                            } else if (isForeignKeyConstraintError(serverMessage, config.getAppIdToUserIdTable(), "app_id")) {
                                errorByPosition.put(users.get(position).userId, new TenantOrAppNotFoundException(users.get(position).appIdentifier));

                            } else if (isForeignKeyConstraintError(serverMessage, config.getUsersTable(), "tenant_id")) {
                                ThirdPartyImportUser user = null;
                                for (var u : users) {
                                    if (position < u.recipeUserTenantIds.size() * 2) { // multiplying by 2 since we add 2 account infos - one for email and one for thirdparty info
                                        user = u;
                                        break;
                                    }
                                    position -= u.recipeUserTenantIds.size();
                                }
                                assert user != null;
                                errorByPosition.put(user.userId, new TenantOrAppNotFoundException(new TenantIdentifier(user.appIdentifier.getConnectionUriDomain(), user.appIdentifier.getAppId(), user.recipeUserTenantIds.get(position % user.recipeUserTenantIds.size()))));
                            }
                        }
                        nextException = nextException.getNextException();
                    }
                    throw new StorageTransactionLogicException(new BulkImportBatchInsertException("thirdparty errors", errorByPosition));
                }
                throw new StorageQueryException(e);
        }
    }

    @Override
    public long getUsersCount(TenantIdentifier tenantIdentifier, RECIPE_ID[] includeRecipeIds)
            throws StorageQueryException {
        try {
            return GeneralQueries.getUsersCount(this, tenantIdentifier, includeRecipeIds);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public long getUsersCount(AppIdentifier appIdentifier, RECIPE_ID[] includeRecipeIds)
            throws StorageQueryException {
        try {
            return GeneralQueries.getUsersCount(this, appIdentifier, includeRecipeIds);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public UsersCountSnapshot getOrComputeAppUsersCount(AppIdentifier appIdentifier, RECIPE_ID[] includeRecipeIds,
                                                        long maxAgeMs) throws StorageQueryException {
        return UsersCountCacheQueries.getOrCompute(this,
                UsersCountCacheQueries.Scope.app(appIdentifier, includeRecipeIds), maxAgeMs);
    }

    @Override
    public UsersCountSnapshot getOrComputeTenantUsersCount(TenantIdentifier tenantIdentifier,
                                                           RECIPE_ID[] includeRecipeIds, long maxAgeMs)
            throws StorageQueryException {
        return UsersCountCacheQueries.getOrCompute(this,
                UsersCountCacheQueries.Scope.tenant(tenantIdentifier, includeRecipeIds), maxAgeMs);
    }

    @Override
    public UsersCountSnapshot getStoredAppUsersCount(AppIdentifier appIdentifier, RECIPE_ID[] includeRecipeIds)
            throws StorageQueryException {
        return UsersCountCacheQueries.getStored(this, UsersCountCacheQueries.Scope.app(appIdentifier, includeRecipeIds));
    }

    @Override
    public UsersCountSnapshot getStoredTenantUsersCount(TenantIdentifier tenantIdentifier,
                                                        RECIPE_ID[] includeRecipeIds) throws StorageQueryException {
        return UsersCountCacheQueries.getStored(this,
                UsersCountCacheQueries.Scope.tenant(tenantIdentifier, includeRecipeIds));
    }

    @Override
    public AuthRecipeUserInfo[] getUsers(TenantIdentifier tenantIdentifier, @NotNull Integer limit,
                                         @NotNull String timeJoinedOrder,
                                         @Nullable RECIPE_ID[] includeRecipeIds, @Nullable String userId,
                                         @Nullable Long timeJoined, @Nullable DashboardSearchTags dashboardSearchTags)
            throws StorageQueryException {
        try {
            return GeneralQueries.getUsers(this, tenantIdentifier, limit, timeJoinedOrder, includeRecipeIds, userId,
                    timeJoined, dashboardSearchTags);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean doesUserIdExist(AppIdentifier appIdentifier, String userId) throws StorageQueryException {
        try {
            return GeneralQueries.doesUserIdExist(this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateLastActive(AppIdentifier appIdentifier, String userId) throws StorageQueryException {
        try {
            ActiveUsersQueries.updateUserLastActive(this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @TestOnly
    public void updateLastActive(AppIdentifier appIdentifier, String userId, long timestamp) throws StorageQueryException {
        try {
            ActiveUsersQueries.updateUserLastActive(this, appIdentifier, userId, timestamp);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int countUsersActiveSince(AppIdentifier appIdentifier, long time) throws StorageQueryException {
        try {
            return ActiveUsersQueries.countUsersActiveSince(this, appIdentifier, time);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public Map<Integer, Integer> countUsersActiveSinceGroupedByDay(AppIdentifier appIdentifier, long sinceTime,
                                                                   long now) throws StorageQueryException {
        try {
            return ActiveUsersQueries.countUsersActiveSinceGroupedByDay(this, appIdentifier, sinceTime, now);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteUserActive_Transaction(TransactionConnection con, AppIdentifier appIdentifier, String userId)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            ActiveUsersQueries.deleteUserActive_Transaction(sqlCon, this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean doesUserIdExist(TenantIdentifier tenantIdentifier, String userId)
            throws StorageQueryException {
        try {
            return GeneralQueries.doesUserIdExist(this, tenantIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public List<String> findExistingUserIds(AppIdentifier appIdentifier, List<String> userIds)
            throws StorageQueryException {
        try {
            return GeneralQueries.findUserIdsThatExist(this, appIdentifier, userIds);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo getPrimaryUserById(AppIdentifier appIdentifier, String userId)
            throws StorageQueryException {
        try {
            return GeneralQueries.getPrimaryUserInfoForUserId(this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public String getPrimaryUserIdStrForUserId(AppIdentifier appIdentifier, String userId)
            throws StorageQueryException {
        try {
            return GeneralQueries.getPrimaryUserIdStrForUserId(this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo[] listPrimaryUsersByEmail(TenantIdentifier tenantIdentifier, String email)
            throws StorageQueryException {
        try {
            return GeneralQueries.listPrimaryUsersByEmail(this, tenantIdentifier, email);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo[] listPrimaryUsersByPhoneNumber(TenantIdentifier tenantIdentifier, String phoneNumber)
            throws StorageQueryException {
        try {
            return GeneralQueries.listPrimaryUsersByPhoneNumber(this, tenantIdentifier, phoneNumber);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo[] listPrimaryUsersByEmail_Transaction(TenantIdentifier tenantIdentifier,
                                                                    TransactionConnection con, String email)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            return GeneralQueries.listPrimaryUsersByEmail_Transaction(this, sqlCon, tenantIdentifier, email);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo[] listPrimaryUsersByPhoneNumber_Transaction(TenantIdentifier tenantIdentifier,
                                                                          TransactionConnection con, String phoneNumber)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            return GeneralQueries.listPrimaryUsersByPhoneNumber_Transaction(this, sqlCon, tenantIdentifier, phoneNumber);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo getPrimaryUserByWebauthNCredentialId(TenantIdentifier tenantIdentifier,
                                                                   String webauthNCredentialId)
            throws StorageQueryException {
        try {
            return GeneralQueries.getPrimaryUserByWebauthNCredentialId(this, tenantIdentifier, webauthNCredentialId);
        } catch (SQLException | StorageTransactionLogicException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo getPrimaryUserByWebauthNCredentialId_Transaction(TenantIdentifier tenantIdentifier,
                                                                               TransactionConnection con,
                                                                               String credentialId)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            return GeneralQueries.getPrimaryUserByWebauthNCredentialId_Transaction(this, sqlCon, tenantIdentifier, credentialId);
        } catch (SQLException | StorageTransactionLogicException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo getPrimaryUserByThirdPartyInfo(TenantIdentifier tenantIdentifier, String thirdPartyId,
                                                             String thirdPartyUserId) throws StorageQueryException {
        try {
            return GeneralQueries.getPrimaryUserByThirdPartyInfo(this, tenantIdentifier, thirdPartyId,
                    thirdPartyUserId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public List<JWTSigningKeyInfo> getJWTSigningKeys_Transaction(AppIdentifier
                                                                         appIdentifier, TransactionConnection con)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return JWTSigningQueries.getJWTSigningKeys_Transaction(this, sqlCon, appIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void setJWTSigningKey_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                             JWTSigningKeyInfo info)
            throws StorageQueryException, DuplicateKeyIdException, TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            JWTSigningQueries.setJWTSigningKeyInfo_Transaction(this, sqlCon, appIdentifier, info);
        } catch (SQLException e) {

            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isPrimaryKeyError(serverMessage, config.getJWTSigningKeysTable())) {
                    throw new DuplicateKeyIdException();
                }

                if (isForeignKeyConstraintError(serverMessage, config.getJWTSigningKeysTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(appIdentifier);
                }
            }

            throw new StorageQueryException(e);
        }
    }

    private boolean isUniqueConstraintError(ServerErrorMessage serverMessage, String tableName, String
            columnName) {
        String[] tableNameParts = tableName.split("\\.");
        tableName = tableNameParts[tableNameParts.length - 1];

        return serverMessage.getSQLState().equals("23505") && serverMessage.getConstraint() != null
                && serverMessage.getConstraint().equals(tableName + "_" + columnName + "_key");
    }

    private boolean isForeignKeyConstraintError(ServerErrorMessage serverMessage, String tableName, String
            columnName) {
        String[] tableNameParts = tableName.split("\\.");
        tableName = tableNameParts[tableNameParts.length - 1];
        return serverMessage.getSQLState().equals("23503") && serverMessage.getConstraint() != null
                && serverMessage.getConstraint().equals(tableName + "_" + columnName + "_fkey");
    }

    private boolean isNullConstraintError(ServerErrorMessage serverMessage, String tableName, String columnName) {
        String[] tableNameParts = tableName.split("\\.");
        tableName = tableNameParts[tableNameParts.length - 1];
        return serverMessage.getSQLState().equals("23502")
                && serverMessage.getMessage().contains("null value in column \"" + columnName + "\" of relation \"" + tableName + "\" violates not-null constraint");
    }

    private boolean isPrimaryKeyError(ServerErrorMessage serverMessage, String tableName) {
        String[] tableNameParts = tableName.split("\\.");
        tableName = tableNameParts[tableNameParts.length - 1];
        return serverMessage.getSQLState().equals("23505") && serverMessage.getConstraint() != null
                && serverMessage.getConstraint().equals(tableName + "_pkey");
    }

    @Override
    public PasswordlessDevice getDevice_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection
            con,
                                                    String deviceIdHash)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return PasswordlessQueries.getDevice_Transaction(this, sqlCon, tenantIdentifier, deviceIdHash);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void incrementDeviceFailedAttemptCount_Transaction(TenantIdentifier tenantIdentifier,
                                                              TransactionConnection con, String deviceIdHash)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            PasswordlessQueries.incrementDeviceFailedAttemptCount_Transaction(this, sqlCon, tenantIdentifier,
                    deviceIdHash);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }

    }

    @Override
    public PasswordlessCode[] getCodesOfDevice_Transaction(TenantIdentifier
                                                                   tenantIdentifier, TransactionConnection con,
                                                           String deviceIdHash)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return PasswordlessQueries.getCodesOfDevice_Transaction(this, sqlCon, tenantIdentifier, deviceIdHash);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteDevice_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                         String deviceIdHash) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            PasswordlessQueries.deleteDevice_Transaction(this, sqlCon, tenantIdentifier, deviceIdHash);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }

    }

    @Override
    public void deleteDevicesByPhoneNumber_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection
            con,
                                                       @Nonnull String phoneNumber)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            PasswordlessQueries.deleteDevicesByPhoneNumber_Transaction(this, sqlCon, tenantIdentifier, phoneNumber);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteDevicesByEmail_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                                 @Nonnull String email)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            PasswordlessQueries.deleteDevicesByEmail_Transaction(this, sqlCon, tenantIdentifier, email);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteDevicesByPhoneNumber_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                       String phoneNumber, String userId) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            PasswordlessQueries.deleteDevicesByPhoneNumber_Transaction(this, sqlCon, appIdentifier, phoneNumber,
                    userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteDevicesByEmail_Transaction(AppIdentifier appIdentifier, TransactionConnection con, String
            email,
                                                 String userId) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            PasswordlessQueries.deleteDevicesByEmail_Transaction(this, sqlCon, appIdentifier, email, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public PasswordlessCode getCodeByLinkCodeHash_Transaction(TenantIdentifier tenantIdentifier,
                                                              TransactionConnection con, String linkCodeHash)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return PasswordlessQueries.getCodeByLinkCodeHash_Transaction(this, sqlCon, tenantIdentifier,
                    linkCodeHash);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteCode_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                       String deviceIdHash) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            PasswordlessQueries.deleteCode_Transaction(this, sqlCon, tenantIdentifier, deviceIdHash);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void createDeviceWithCode(TenantIdentifier tenantIdentifier, @Nullable String email,
                                     @Nullable String phoneNumber, @NotNull String linkCodeSalt,
                                     PasswordlessCode code)
            throws StorageQueryException, DuplicateDeviceIdHashException,
            DuplicateCodeIdException, DuplicateLinkCodeHashException, TenantOrAppNotFoundException {
        if (email == null && phoneNumber == null) {
            throw new IllegalArgumentException("Both email and phoneNumber can't be null");
        }
        try {
            PasswordlessQueries.createDeviceWithCode(this, tenantIdentifier, email, phoneNumber, linkCodeSalt,
                    code);
        } catch (StorageTransactionLogicException e) {
            Exception actualException = e.actualException;

            if (actualException instanceof PSQLException) {
                if (isPrimaryKeyError(((PSQLException) actualException).getServerErrorMessage(),
                        Config.getConfig(this).getPasswordlessDevicesTable())) {
                    throw new DuplicateDeviceIdHashException();
                }
                if (isPrimaryKeyError(((PSQLException) actualException).getServerErrorMessage(),
                        Config.getConfig(this).getPasswordlessCodesTable())) {
                    throw new DuplicateCodeIdException();
                }
                if (isUniqueConstraintError(((PSQLException) actualException).getServerErrorMessage(),
                        Config.getConfig(this).getPasswordlessCodesTable(), "link_code_hash")) {
                    throw new DuplicateLinkCodeHashException();
                }
                if (isForeignKeyConstraintError(((PSQLException) actualException).getServerErrorMessage(),
                        Config.getConfig(this).getPasswordlessDevicesTable(), "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);
                }
            }

            throw new StorageQueryException(e);
        }
    }

    @Override
    public void createCode(TenantIdentifier tenantIdentifier, PasswordlessCode code)
            throws StorageQueryException, UnknownDeviceIdHash,
            DuplicateCodeIdException, DuplicateLinkCodeHashException {
        try {
            PasswordlessQueries.createCode(this, tenantIdentifier, code);
        } catch (StorageTransactionLogicException e) {

            Exception actualException = e.actualException;

            if (actualException instanceof PSQLException) {
                if (isForeignKeyConstraintError(((PSQLException) actualException).getServerErrorMessage(),
                        Config.getConfig(this).getPasswordlessCodesTable(), "device_id_hash")) {
                    throw new UnknownDeviceIdHash();
                }
                if (isPrimaryKeyError(((PSQLException) actualException).getServerErrorMessage(),
                        Config.getConfig(this).getPasswordlessCodesTable())) {
                    throw new DuplicateCodeIdException();
                }
                if (isUniqueConstraintError(((PSQLException) actualException).getServerErrorMessage(),
                        Config.getConfig(this).getPasswordlessCodesTable(), "link_code_hash")) {
                    throw new DuplicateLinkCodeHashException();
                }
            }
            throw new StorageQueryException(e.actualException);
        }
    }

    @Override
    public AuthRecipeUserInfo createUser(TenantIdentifier tenantIdentifier,
                                         String id,
                                         @javax.annotation.Nullable String email,
                                         @javax.annotation.Nullable
                                         String phoneNumber, long timeJoined)
            throws StorageQueryException,
            DuplicateEmailException, DuplicatePhoneNumberException, DuplicateUserIdException,
            TenantOrAppNotFoundException {
        if (email == null && phoneNumber == null) {
            throw new IllegalArgumentException("Both email and phoneNumber cannot be null");
        }

        try {
            return PasswordlessQueries.createUser(this, tenantIdentifier, id, email, phoneNumber, timeJoined);
        } catch (StorageTransactionLogicException e) {

            Exception actualException = e.actualException;

            if (actualException instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) actualException).getServerErrorMessage();

                if (isPrimaryKeyError(serverMessage, config.getRecipeUserTenantsTable())) {
                    // For passwordless, recipe_user_tenants primary key error means duplicate email or phone number
                    // Determine which one based on what was provided
                    if (email != null) {
                        throw new DuplicateEmailException();
                    } else {
                        throw new DuplicatePhoneNumberException();
                    }
                }

                if (isPrimaryKeyError(serverMessage, config.getPasswordlessUsersTable())
                        || isPrimaryKeyError(serverMessage, config.getUsersTable())
                        || isPrimaryKeyError(serverMessage, config.getPasswordlessUserToTenantTable())
                        || isPrimaryKeyError(serverMessage, config.getAppIdToUserIdTable())) {
                    throw new DuplicateUserIdException();
                }

                if (isUniqueConstraintError(((PSQLException) actualException).getServerErrorMessage(),
                        Config.getConfig(this).getPasswordlessUserToTenantTable(), "email")) {
                    throw new DuplicateEmailException();
                }

                if (isUniqueConstraintError(((PSQLException) actualException).getServerErrorMessage(),
                        Config.getConfig(this).getPasswordlessUserToTenantTable(), "phone_number")) {
                    throw new DuplicatePhoneNumberException();
                }

                if (isForeignKeyConstraintError(serverMessage, config.getPasswordlessUsersTable(), "user_id")) {
                    // This should never happen because we add the user to app_id_to_user_id table first
                    throw new IllegalStateException("should never come here");
                }

                if (isForeignKeyConstraintError(serverMessage, config.getAppIdToUserIdTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier.toAppIdentifier());
                }

                if (isForeignKeyConstraintError(serverMessage, config.getUsersTable(), "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);
                }

            }
            throw new StorageQueryException(e.actualException);
        }
    }

    @Override
    public AuthRecipeUserInfo createUser_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                                     String id, @javax.annotation.Nullable String email,
                                                     @javax.annotation.Nullable String phoneNumber, long timeJoined)
            throws StorageQueryException, DuplicateEmailException, DuplicatePhoneNumberException,
            DuplicateUserIdException, TenantOrAppNotFoundException {
        if (email == null && phoneNumber == null) {
            throw new IllegalArgumentException("Both email and phoneNumber cannot be null");
        }

        Connection sqlCon = (Connection) con.getConnection();
        try {
            return PasswordlessQueries.createUser_Transaction(this, sqlCon, tenantIdentifier, id, email, phoneNumber,
                    timeJoined);
        } catch (SQLException actualException) {
            if (actualException instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) actualException).getServerErrorMessage();

                if (isPrimaryKeyError(serverMessage, config.getRecipeUserTenantsTable())) {
                    // For passwordless, recipe_user_tenants primary key error means duplicate email or phone number
                    // Determine which one based on what was provided
                    if (email != null) {
                        throw new DuplicateEmailException();
                    } else {
                        throw new DuplicatePhoneNumberException();
                    }
                }

                if (isPrimaryKeyError(serverMessage, config.getPasswordlessUsersTable())
                        || isPrimaryKeyError(serverMessage, config.getUsersTable())
                        || isPrimaryKeyError(serverMessage, config.getPasswordlessUserToTenantTable())
                        || isPrimaryKeyError(serverMessage, config.getAppIdToUserIdTable())) {
                    throw new DuplicateUserIdException();
                }

                if (isUniqueConstraintError(((PSQLException) actualException).getServerErrorMessage(),
                        Config.getConfig(this).getPasswordlessUserToTenantTable(), "email")) {
                    throw new DuplicateEmailException();
                }

                if (isUniqueConstraintError(((PSQLException) actualException).getServerErrorMessage(),
                        Config.getConfig(this).getPasswordlessUserToTenantTable(), "phone_number")) {
                    throw new DuplicatePhoneNumberException();
                }

                if (isForeignKeyConstraintError(serverMessage, config.getPasswordlessUsersTable(), "user_id")) {
                    // This should never happen because we add the user to app_id_to_user_id table first
                    throw new IllegalStateException("should never come here");
                }

                if (isForeignKeyConstraintError(serverMessage, config.getAppIdToUserIdTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier.toAppIdentifier());
                }

                if (isForeignKeyConstraintError(serverMessage, config.getUsersTable(), "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);
                }

            }
            throw new StorageQueryException(actualException);
        }
    }

    @Override
    public void deletePasswordlessUser_Transaction(TransactionConnection con, AppIdentifier appIdentifier,
                                                   String userId, boolean deleteUserIdMappingToo) throws
            StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            PasswordlessQueries.deleteUser_Transaction(sqlCon, this, appIdentifier, userId, deleteUserIdMappingToo);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void importPasswordlessUsers_Transaction(TransactionConnection con,
                                                    List<PasswordlessImportUser> users)
            throws StorageQueryException, TenantOrAppNotFoundException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            PasswordlessQueries.importUsers_Transaction(sqlCon, this, users);
        } catch (SQLException e) {
            if (e instanceof BatchUpdateException batchUpdateException) {
                Map<String, Exception> errorByPosition = new HashMap<>();
                SQLException nextException = batchUpdateException.getNextException();
                while (nextException != null) {

                    if (nextException instanceof PSQLException) {
                        PostgreSQLConfig config = Config.getConfig(this);
                        ServerErrorMessage serverMessage = ((PSQLException) nextException).getServerErrorMessage();

                        int position = getErroneousEntryPosition(batchUpdateException);

                        if (isPrimaryKeyError(serverMessage, config.getPasswordlessUsersTable())
                                || isPrimaryKeyError(serverMessage, config.getUsersTable())
                                || isPrimaryKeyError(serverMessage, config.getPasswordlessUserToTenantTable())
                                || isPrimaryKeyError(serverMessage, config.getAppIdToUserIdTable())) {
                            errorByPosition.put(users.get(position).userId, new DuplicateUserIdException());
                        } else if (isUniqueConstraintError(serverMessage, config.getPasswordlessUserToTenantTable(),
                                "email")) {
                            errorByPosition.put(users.get(position).userId, new DuplicateEmailException());

                        } else if (isUniqueConstraintError(serverMessage, config.getPasswordlessUserToTenantTable(),
                                "phone_number")) {
                            errorByPosition.put(users.get(position).userId, new DuplicatePhoneNumberException());

                        } else if (isPrimaryKeyError(serverMessage, config.getRecipeUserAccountInfosTable())) {
                            errorByPosition.put(users.get(position).userId,
                                    new IllegalStateException("should never happen"));

                        } else if (isPrimaryKeyError(serverMessage, config.getRecipeUserTenantsTable())) {
                            PasswordlessImportUser user = null;
                            for (var u : users) {
                                int acCount = (u.email == null ? 0 : 1) + (u.phoneNumber == null ? 0 : 1);
                                int tCount = u.recipeUserTenantIds.size();
                                if (position < acCount * tCount) {
                                    user = u;
                                    break;
                                }
                                position -= u.recipeUserTenantIds.size();
                            }
                            assert user != null;
                            if (user.email != null) {
                                errorByPosition.put(user.userId, new DuplicateEmailException());
                            } else {
                                errorByPosition.put(user.userId, new DuplicatePhoneNumberException());
                            }

                        } else if (isForeignKeyConstraintError(serverMessage, config.getAppIdToUserIdTable(),
                                "app_id")) {
                            errorByPosition.put(users.get(position).userId, new TenantOrAppNotFoundException(users.get(position).appIdentifier));

                        } else if (isForeignKeyConstraintError(serverMessage, config.getUsersTable(),
                                "tenant_id")) {
                            PasswordlessImportUser user = null;
                            for (var u : users) {
                                int acCount = (u.email == null ? 0 : 1) + (u.phoneNumber == null ? 0 : 1);
                                int tCount = u.recipeUserTenantIds.size();
                                if (position < acCount * tCount) {
                                    user = u;
                                    break;
                                }
                                position -= u.recipeUserTenantIds.size();
                            }
                            assert user != null;
                            if (user.email != null) {
                                errorByPosition.put(user.userId, new DuplicateEmailException());
                            } else {
                                errorByPosition.put(user.userId, new DuplicatePhoneNumberException());
                            }
                            errorByPosition.put(user.userId, new TenantOrAppNotFoundException(new TenantIdentifier(user.appIdentifier.getConnectionUriDomain(), user.appIdentifier.getAppId(), user.recipeUserTenantIds.get(position))));
                        }
                    }
                    nextException = nextException.getNextException();
                }
                throw new StorageQueryException(
                        new BulkImportBatchInsertException("passwordless errors", errorByPosition));
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateUserEmailAndPhone_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                    String userId, String email, boolean shouldUpdateEmail,
                                                    String phoneNumber, boolean shouldUpdatePhoneNumber)
            throws StorageQueryException, UnknownUserIdException, DuplicateEmailException,
            EmailChangeNotAllowedException, DuplicatePhoneNumberException, PhoneNumberChangeNotAllowedException {

        try {
            Connection sqlCon = (Connection) con.getConnection();

            MigrationMode mode = Config.getConfig(this).getMigrationMode();
            // Acquire lock once to get LockedUser for all calls
            LockedUser lockedUser = UserLockingQueries.lockUser(this, sqlCon, appIdentifier, userId);

            // Update non-nulls first
            if (email != null) {
                if (mode.writesToNewTables()) {
                    AccountInfoQueries.updateAccountInfo_Transaction(this, sqlCon, appIdentifier, lockedUser, ACCOUNT_INFO_TYPE.EMAIL, email);
                } else {
                    // Legacy email conflict check
                    checkLegacyEmailConflict(sqlCon, appIdentifier, userId, email);
                }
                int updated_rows = PasswordlessQueries.updateUserEmail_Transaction(this, sqlCon, appIdentifier, userId,
                        email);
                if (updated_rows != 1) {
                    throw new UnknownUserIdException();
                }
            }
            if (phoneNumber != null) {
                if (mode.writesToNewTables()) {
                    AccountInfoQueries.updateAccountInfo_Transaction(this, sqlCon, appIdentifier, lockedUser, ACCOUNT_INFO_TYPE.PHONE_NUMBER, phoneNumber);
                } else {
                    // Legacy phone conflict check
                    checkLegacyPhoneConflict(sqlCon, appIdentifier, userId, phoneNumber);
                }
                int updated_rows = PasswordlessQueries.updateUserPhoneNumber_Transaction(this, sqlCon, appIdentifier, userId,
                        phoneNumber);
                if (updated_rows != 1) {
                    throw new UnknownUserIdException();
                }
            }

            // now update the nulls
            if (email == null && shouldUpdateEmail) {
                if (mode.writesToNewTables()) {
                    AccountInfoQueries.updateAccountInfo_Transaction(this, sqlCon, appIdentifier, lockedUser, ACCOUNT_INFO_TYPE.EMAIL, email);
                }
                int updated_rows = PasswordlessQueries.updateUserEmail_Transaction(this, sqlCon, appIdentifier, userId,
                        email);
                if (updated_rows != 1) {
                    throw new UnknownUserIdException();
                }
            }
            if (phoneNumber == null && shouldUpdatePhoneNumber) {
                if (mode.writesToNewTables()) {
                    AccountInfoQueries.updateAccountInfo_Transaction(this, sqlCon, appIdentifier, lockedUser, ACCOUNT_INFO_TYPE.PHONE_NUMBER, phoneNumber);
                }
                int updated_rows = PasswordlessQueries.updateUserPhoneNumber_Transaction(this, sqlCon, appIdentifier, userId,
                        phoneNumber);
                if (updated_rows != 1) {
                    throw new UnknownUserIdException();
                }
            }

        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                if (isUniqueConstraintError(((PSQLException) e).getServerErrorMessage(),
                        Config.getConfig(this).getPasswordlessUserToTenantTable(), "email")) {
                    throw new DuplicateEmailException();

                }
                if (isUniqueConstraintError(((PSQLException) e).getServerErrorMessage(),
                        Config.getConfig(this).getPasswordlessUserToTenantTable(), "phone_number")) {
                    throw new DuplicatePhoneNumberException();
                }
            }
            throw new StorageQueryException(e);

        } catch (DuplicateThirdPartyUserException e) {
            throw new IllegalStateException("should never happen", e);
        } catch (UserNotFoundForLockingException e) {
            throw new UnknownUserIdException();
        }
    }

    @Override
    public PasswordlessDevice getDevice(TenantIdentifier tenantIdentifier, String deviceIdHash)
            throws StorageQueryException {
        try {
            return PasswordlessQueries.getDevice(this, tenantIdentifier, deviceIdHash);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public PasswordlessDevice[] getDevicesByEmail(TenantIdentifier tenantIdentifier, String email)
            throws StorageQueryException {
        try {
            return PasswordlessQueries.getDevicesByEmail(this, tenantIdentifier, email);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public PasswordlessDevice[] getDevicesByPhoneNumber(TenantIdentifier tenantIdentifier, String
            phoneNumber)
            throws StorageQueryException {
        try {
            return PasswordlessQueries.getDevicesByPhoneNumber(this, tenantIdentifier, phoneNumber);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public PasswordlessCode[] getCodesOfDevice(TenantIdentifier tenantIdentifier, String deviceIdHash)
            throws StorageQueryException {
        try {
            return PasswordlessQueries.getCodesOfDevice(this, tenantIdentifier, deviceIdHash);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public PasswordlessCode[] getCodesBefore(TenantIdentifier tenantIdentifier, long time)
            throws StorageQueryException {
        try {
            return PasswordlessQueries.getCodesBefore(this, tenantIdentifier, time);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public PasswordlessCode getCode(TenantIdentifier tenantIdentifier, String codeId) throws
            StorageQueryException {
        try {
            return PasswordlessQueries.getCode(this, tenantIdentifier, codeId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public PasswordlessCode getCodeByLinkCodeHash(TenantIdentifier tenantIdentifier, String linkCodeHash)
            throws StorageQueryException {
        try {
            return PasswordlessQueries.getCodeByLinkCodeHash(this, tenantIdentifier, linkCodeHash);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public JsonObject getUserMetadata(AppIdentifier appIdentifier, String userId) throws StorageQueryException {
        try {
            return UserMetadataQueries.getUserMetadata(this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public JsonObject getUserMetadata_Transaction(AppIdentifier appIdentifier, TransactionConnection
            con, String userId)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return UserMetadataQueries.getUserMetadata_Transaction(this, sqlCon, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public Map<String, JsonObject> getMultipleUsersMetadatas_Transaction(AppIdentifier appIdentifier, TransactionConnection
            con, List<String> userIds)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return UserMetadataQueries.getMultipleUsersMetadatas_Transaction(this, sqlCon, appIdentifier, userIds);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int setUserMetadata_Transaction(AppIdentifier appIdentifier, TransactionConnection con, String userId,
                                           JsonObject metadata)
            throws StorageQueryException, TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return UserMetadataQueries.setUserMetadata_Transaction(this, sqlCon, appIdentifier, userId,
                    metadata);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isForeignKeyConstraintError(serverMessage, config.getUserMetadataTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(appIdentifier);
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void setMultipleUsersMetadatas_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                      Map<String, JsonObject> metadataByUserId)
            throws StorageQueryException, TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            UserMetadataQueries.setMultipleUsersMetadatas_Transaction(this, sqlCon, appIdentifier, metadataByUserId);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isForeignKeyConstraintError(serverMessage, config.getUserMetadataTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(appIdentifier);
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int deleteUserMetadata_Transaction(TransactionConnection con, AppIdentifier appIdentifier, String userId)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            return UserMetadataQueries.deleteUserMetadata_Transaction(sqlCon, this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int deleteUserMetadata(AppIdentifier appIdentifier, String userId) throws StorageQueryException {
        try {
            return UserMetadataQueries.deleteUserMetadata(this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void addRoleToUser(TenantIdentifier tenantIdentifier, String userId, String role)
            throws StorageQueryException, DuplicateUserRoleMappingException,
            TenantOrAppNotFoundException {
        try {
            UserRolesQueries.addRoleToUser(this, tenantIdentifier, userId, role);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverErrorMessage = ((PSQLException) e).getServerErrorMessage();
                if (isPrimaryKeyError(serverErrorMessage, config.getUserRolesTable())) {
                    throw new DuplicateUserRoleMappingException();
                }
                if (isForeignKeyConstraintError(serverErrorMessage, config.getUserRolesTable(),
                        "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void addRolesToUsers_Transaction(TransactionConnection connection,
                                            Map<TenantIdentifier, Map<String, List<String>>> rolesToUserByTenants)
            throws StorageQueryException {
        try {
            UserRolesQueries.addRolesToUsers_Transaction(this, (Connection) connection.getConnection(), rolesToUserByTenants);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }

    }

    @Override
    public String[] getRolesForUser(TenantIdentifier tenantIdentifier, String userId) throws
            StorageQueryException {
        try {
            return UserRolesQueries.getRolesForUser(this, tenantIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public String[] getUsersForRole(TenantIdentifier tenantIdentifier, String role) throws
            StorageQueryException {
        try {
            return UserRolesQueries.getUsersForRole(this, tenantIdentifier, role);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public String[] getPermissionsForRole(AppIdentifier appIdentifier, String role) throws
            StorageQueryException {
        try {
            return UserRolesQueries.getPermissionsForRole(this, appIdentifier, role);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public String[] getRolesThatHavePermission(AppIdentifier appIdentifier, String permission)
            throws StorageQueryException {
        try {
            return UserRolesQueries.getRolesThatHavePermission(this, appIdentifier, permission);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean deleteRole(AppIdentifier appIdentifier, String role) throws StorageQueryException {
        try {
            return UserRolesQueries.deleteRole(this, appIdentifier, role);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean deleteAllUserRoleAssociationsForRole(AppIdentifier appIdentifier, String role)
            throws StorageQueryException {
        try {
            return UserRolesQueries.deleteAllUserRoleAssociationsForRole(this, appIdentifier, role);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public String[] getRoles(AppIdentifier appIdentifier) throws StorageQueryException {
        try {
            return UserRolesQueries.getRoles(this, appIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean doesRoleExist(AppIdentifier appIdentifier, String role) throws StorageQueryException {
        try {
            return UserRolesQueries.doesRoleExist(this, appIdentifier, role);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int deleteAllRolesForUser(TenantIdentifier tenantIdentifier, String userId) throws
            StorageQueryException {
        try {
            return UserRolesQueries.deleteAllRolesForUser(this, tenantIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteAllRolesForUser_Transaction(TransactionConnection con, AppIdentifier appIdentifier, String userId)
            throws
            StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            UserRolesQueries.deleteAllRolesForUser_Transaction(sqlCon, this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean deleteRoleForUser_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                                 String userId, String role)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();

        try {
            return UserRolesQueries.deleteRoleForUser_Transaction(this, sqlCon, tenantIdentifier, userId,
                    role);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean createNewRoleOrDoNothingIfExists_Transaction(AppIdentifier appIdentifier,
                                                                TransactionConnection con, String role)
            throws StorageQueryException, TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();

        try {
            return UserRolesQueries.createNewRoleOrDoNothingIfExists_Transaction(
                    this, sqlCon, appIdentifier, role);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isForeignKeyConstraintError(serverMessage, config.getRolesTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(appIdentifier);
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void addPermissionToRoleOrDoNothingIfExists_Transaction(AppIdentifier appIdentifier,
                                                                   TransactionConnection con, String role,
                                                                   String permission)
            throws StorageQueryException, UnknownRoleException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            UserRolesQueries.addPermissionToRoleOrDoNothingIfExists_Transaction(this, sqlCon, appIdentifier,
                    role, permission);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverErrorMessage = ((PSQLException) e).getServerErrorMessage();
                if (isForeignKeyConstraintError(serverErrorMessage, config.getUserRolesPermissionsTable(),
                        "role")) {
                    throw new UnknownRoleException();
                }
            }

            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean deletePermissionForRole_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                       String role, String permission)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return UserRolesQueries.deletePermissionForRole_Transaction(this, sqlCon, appIdentifier, role,
                    permission);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int deleteAllPermissionsForRole_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                       String role)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return UserRolesQueries.deleteAllPermissionsForRole_Transaction(this, sqlCon, appIdentifier,
                    role);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean doesRoleExist_Transaction(AppIdentifier appIdentifier, TransactionConnection con, String role)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return UserRolesQueries.doesRoleExist_transaction(this, sqlCon, appIdentifier, role);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public List<String> doesMultipleRoleExist_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                           List<String> roles) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return UserRolesQueries.doesMultipleRoleExist_transaction(this, sqlCon, appIdentifier, roles);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void createUserIdMapping(AppIdentifier appIdentifier, String superTokensUserId, String externalUserId,
                                    @org.jetbrains.annotations.Nullable String externalUserIdInfo)
            throws StorageQueryException, UnknownSuperTokensUserIdException, UserIdMappingAlreadyExistsException {
        try {
            UserIdMappingQueries.createUserIdMapping(this, appIdentifier, superTokensUserId, externalUserId,
                    externalUserIdInfo);
        } catch (SQLException e) {
            throw toCreateUserIdMappingException(e);
        }

    }

    // Translates a failed user id mapping insert into the exception the interface declares for it.
    private StorageQueryException toCreateUserIdMappingException(SQLException e)
            throws UnknownSuperTokensUserIdException, UserIdMappingAlreadyExistsException {
        if (e instanceof PSQLException) {
            PostgreSQLConfig config = Config.getConfig(this);
            ServerErrorMessage serverErrorMessage = ((PSQLException) e).getServerErrorMessage();
            if (isForeignKeyConstraintError(serverErrorMessage, config.getUserIdMappingTable(),
                    "supertokens_user_id")) {
                throw new UnknownSuperTokensUserIdException();
            }

            if (isPrimaryKeyError(serverErrorMessage, config.getUserIdMappingTable())) {
                throw new UserIdMappingAlreadyExistsException(true, true);
            }

            if (isUniqueConstraintError(serverErrorMessage, config.getUserIdMappingTable(),
                    "supertokens_user_id")) {
                throw new UserIdMappingAlreadyExistsException(true, false);
            }

            if (isUniqueConstraintError(serverErrorMessage, config.getUserIdMappingTable(),
                    "external_user_id")) {
                throw new UserIdMappingAlreadyExistsException(false, true);
            }
        }
        return new StorageQueryException(e);
    }

    @Override
    public void createBulkUserIdMapping(AppIdentifier appIdentifier,
                                        Map<String, String> superTokensUserIdToExternalUserId)
            throws StorageQueryException {
        try {

            UserIdMappingQueries.createBulkUserIdMapping(this, appIdentifier, superTokensUserIdToExternalUserId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }

    }

    @Override
    public boolean deleteUserIdMapping(AppIdentifier appIdentifier, String userId, boolean isSuperTokensUserId)
            throws StorageQueryException {
        try {
            if (isSuperTokensUserId) {
                return UserIdMappingQueries.deleteUserIdMappingWithSuperTokensUserId(this, appIdentifier,
                        userId);
            }

            return UserIdMappingQueries.deleteUserIdMappingWithExternalUserId(this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public UserIdMapping getUserIdMapping(AppIdentifier appIdentifier, String userId, boolean isSuperTokensUserId)
            throws StorageQueryException {
        try {
            if (isSuperTokensUserId) {
                return UserIdMappingQueries.getuseraIdMappingWithSuperTokensUserId(this, appIdentifier,
                        userId);
            }

            return UserIdMappingQueries.getUserIdMappingWithExternalUserId(this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public UserIdMapping[] getUserIdMapping(AppIdentifier appIdentifier, String userId)
            throws StorageQueryException {
        try {
            return UserIdMappingQueries.getUserIdMappingWithEitherSuperTokensUserIdOrExternalUserId(this,
                    appIdentifier,
                    userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean updateOrDeleteExternalUserIdInfo(AppIdentifier appIdentifier, String userId,
                                                    boolean isSuperTokensUserId,
                                                    @Nullable String externalUserIdInfo) throws StorageQueryException {

        try {
            if (isSuperTokensUserId) {
                return UserIdMappingQueries.updateOrDeleteExternalUserIdInfoWithSuperTokensUserId(this,
                        appIdentifier, userId, externalUserIdInfo);
            }

            return UserIdMappingQueries.updateOrDeleteExternalUserIdInfoWithExternalUserId(this,
                    appIdentifier, userId, externalUserIdInfo);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public HashMap<String, String> getUserIdMappingForSuperTokensIds(AppIdentifier appIdentifier,
                                                                     ArrayList<String> userIds)
            throws StorageQueryException {
        try {
            return UserIdMappingQueries.getUserIdMappingWithUserIds(this, appIdentifier, userIds);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean hasUserIdMappings(AppIdentifier appIdentifier) throws StorageQueryException {
        try {
            return UserIdMappingQueries.hasUserIdMappings(this, appIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    // Apps with disable_user_id_mapping on, and those of them with disable_user_id_mapping_force on, as core last
    // told this storage. The queries that read userid_mapping on their own (user hydration, session lookup) skip
    // that read for these apps; for forced apps, refresh still resolves a session created under an external id
    // before force. One immutable value, so a reader never sees one set updated without the other.
    private record UserIdMappingOptOut(Set<AppIdentifier> disabled, Set<AppIdentifier> forced) {
    }

    private volatile UserIdMappingOptOut userIdMappingOptOut = new UserIdMappingOptOut(Set.of(), Set.of());

    @Override
    public void setAppsWithUserIdMappingDisabled(Set<AppIdentifier> appIdentifiers,
                                                 Set<AppIdentifier> forcedAppIdentifiers) {
        this.userIdMappingOptOut = new UserIdMappingOptOut(Set.copyOf(appIdentifiers),
                Set.copyOf(forcedAppIdentifiers));
    }

    public boolean isUserIdMappingDisabled(AppIdentifier appIdentifier) {
        return userIdMappingOptOut.disabled().contains(appIdentifier);
    }

    // The app's opt-out as one value, read from a single snapshot, for a decision that needs both sets.
    public enum UserIdMappingReads { ALL, NONE, NONE_EXCEPT_PRE_FORCE_SESSIONS }

    public UserIdMappingReads getUserIdMappingReads(AppIdentifier appIdentifier) {
        UserIdMappingOptOut optOut = this.userIdMappingOptOut;
        if (!optOut.disabled().contains(appIdentifier)) {
            return UserIdMappingReads.ALL;
        }
        return optOut.forced().contains(appIdentifier) ? UserIdMappingReads.NONE_EXCEPT_PRE_FORCE_SESSIONS
                : UserIdMappingReads.NONE;
    }

    @Override
    public void createTenant(TenantConfig tenantConfig)
            throws DuplicateTenantException, StorageQueryException, DuplicateThirdPartyIdException,
            DuplicateClientTypeException {
        try {
            MultitenancyQueries.createTenantConfig(this, tenantConfig);
        } catch (StorageTransactionLogicException e) {
            throw toCreateTenantException(e.actualException);
        }
    }

    @Override
    public void createTenant_Transaction(TransactionConnection con, TenantConfig tenantConfig)
            throws DuplicateTenantException, StorageQueryException, DuplicateThirdPartyIdException,
            DuplicateClientTypeException {
        try {
            MultitenancyQueries.createTenantConfig_Transaction(this, (Connection) con.getConnection(), tenantConfig);
        } catch (SQLException e) {
            throw toCreateTenantException(e);
        }
    }

    // Translates a failed tenant config insert into the exception the interface declares for it.
    private StorageQueryException toCreateTenantException(Exception e)
            throws DuplicateTenantException, DuplicateThirdPartyIdException, DuplicateClientTypeException {
        if (e instanceof PSQLException) {
            PostgreSQLConfig config = Config.getConfig(this);
            ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();
            if (isPrimaryKeyError(serverMessage, config.getTenantConfigsTable())) {
                throw new DuplicateTenantException();
            }
            if (isPrimaryKeyError(serverMessage, config.getTenantThirdPartyProvidersTable())) {
                throw new DuplicateThirdPartyIdException();
            }
            if (isPrimaryKeyError(serverMessage, config.getTenantThirdPartyProviderClientsTable())) {
                throw new DuplicateClientTypeException();
            }
        }
        return new StorageQueryException(e);
    }

    @Override
    public void addTenantIdInTargetStorage(TenantIdentifier tenantIdentifier)
            throws DuplicateTenantException, StorageQueryException {
        try {
            MultitenancyQueries.addTenantIdInTargetStorage(this, tenantIdentifier);
        } catch (StorageTransactionLogicException e) {
            if (e.actualException instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                if (isPrimaryKeyError(((PSQLException) e.actualException).getServerErrorMessage(),
                        config.getTenantsTable())) {
                    throw new DuplicateTenantException();
                }
            }
            throw new StorageQueryException(e.actualException);
        }
    }

    public void addTenantIdInTargetStorage_Transaction(Connection con, TenantIdentifier tenantIdentifier)
            throws DuplicateTenantException, StorageQueryException {
        try {
            MultitenancyQueries.addTenantIdInTargetStorage_Transaction(this, con, tenantIdentifier);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                if (isPrimaryKeyError(((PSQLException) e).getServerErrorMessage(),
                        config.getTenantsTable())) {
                    throw new DuplicateTenantException();
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void overwriteTenantConfig(TenantConfig tenantConfig)
            throws TenantOrAppNotFoundException, StorageQueryException, DuplicateThirdPartyIdException,
            DuplicateClientTypeException {
        try {
            MultitenancyQueries.overwriteTenantConfig(this, tenantConfig);
        } catch (StorageTransactionLogicException e) {
            if (e.actualException instanceof TenantOrAppNotFoundException) {
                throw (TenantOrAppNotFoundException) e.actualException;
            }
            throw toOverwriteTenantConfigException(e.actualException);
        }
    }

    @Override
    public void overwriteTenantConfig_Transaction(TransactionConnection con, TenantConfig tenantConfig)
            throws TenantOrAppNotFoundException, StorageQueryException, DuplicateThirdPartyIdException,
            DuplicateClientTypeException {
        try {
            MultitenancyQueries.overwriteTenantConfig_Transaction(this, (Connection) con.getConnection(),
                    tenantConfig);
        } catch (SQLException e) {
            throw toOverwriteTenantConfigException(e);
        }
    }

    // Translates a failed tenant config write into the exception the interface declares for it.
    private StorageQueryException toOverwriteTenantConfigException(Exception e)
            throws DuplicateThirdPartyIdException, DuplicateClientTypeException {
        if (e instanceof PSQLException) {
            PostgreSQLConfig config = Config.getConfig(this);
            if (isPrimaryKeyError(((PSQLException) e).getServerErrorMessage(),
                    config.getTenantThirdPartyProvidersTable())) {
                throw new DuplicateThirdPartyIdException();
            }
            if (isPrimaryKeyError(((PSQLException) e).getServerErrorMessage(),
                    config.getTenantThirdPartyProviderClientsTable())) {
                throw new DuplicateClientTypeException();
            }
        }
        return new StorageQueryException(e);
    }

    @Override
    public Map<TenantIdentifier, JsonObject> getTenantCoreConfigs_Transaction(
            TransactionConnection con, Collection<TenantIdentifier> tenantIdentifiers, boolean lockAgainstConfigWrites)
            throws StorageQueryException {
        try {
            return MultitenancyQueries.getTenantCoreConfigs_Transaction(this, (Connection) con.getConnection(),
                    tenantIdentifiers, lockAgainstConfigWrites);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteTenantIdInTargetStorage(TenantIdentifier tenantIdentifier) throws StorageQueryException {
        MultitenancyQueries.deleteTenantIdInTargetStorage(this, tenantIdentifier);
    }

    @Override
    public boolean deleteTenantInfoInBaseStorage(TenantIdentifier tenantIdentifier) throws StorageQueryException {
        return MultitenancyQueries.deleteTenantConfig(this, tenantIdentifier);
    }

    @Override
    public boolean deleteAppInfoInBaseStorage(AppIdentifier appIdentifier) throws StorageQueryException {
        return deleteTenantInfoInBaseStorage(appIdentifier.getAsPublicTenantIdentifier());
    }

    @Override
    public boolean deleteConnectionUriDomainInfoInBaseStorage(String connectionUriDomain) throws StorageQueryException {
        return deleteTenantInfoInBaseStorage(new TenantIdentifier(connectionUriDomain, null, null));
    }

    @Override
    public boolean deleteTenantInfoInBaseStorage_Transaction(TransactionConnection con,
                                                             TenantIdentifier tenantIdentifier)
            throws StorageQueryException {
        try {
            return MultitenancyQueries.deleteTenantConfig_Transaction(this, (Connection) con.getConnection(),
                    tenantIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean deleteAppInfoInBaseStorage_Transaction(TransactionConnection con, AppIdentifier appIdentifier)
            throws StorageQueryException {
        return deleteTenantInfoInBaseStorage_Transaction(con, appIdentifier.getAsPublicTenantIdentifier());
    }

    @Override
    public boolean deleteConnectionUriDomainInfoInBaseStorage_Transaction(TransactionConnection con,
                                                                          String connectionUriDomain)
            throws StorageQueryException {
        return deleteTenantInfoInBaseStorage_Transaction(con, new TenantIdentifier(connectionUriDomain, null, null));
    }

    @Override
    public TenantConfig[] getAllTenants() throws StorageQueryException {
        return MultitenancyQueries.getAllTenants(this);
    }

    @Override
    public boolean addUserIdToTenant_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                                 String userId)
            throws TenantOrAppNotFoundException, UnknownUserIdException, StorageQueryException,
            DuplicateEmailException, DuplicateThirdPartyUserException, DuplicatePhoneNumberException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            // First acquire lock on the user - throws UserNotFoundForLockingException if user doesn't exist
            LockedUser lockedUser = UserLockingQueries.lockUser(this, sqlCon, tenantIdentifier.toAppIdentifier(), userId);

            // Get recipe ID from LockedUser (fetched from app_id_to_user_id during lock acquisition)
            String recipeId = GeneralQueries.getRecipeIdForUser_Transaction(lockedUser);

            MigrationMode mode = Config.getConfig(Start.this).getMigrationMode();

            // In MIGRATED mode, check whether the user is already associated with this
            // tenant BEFORE we call addTenantIdToRecipeUser_Transaction (which does an
            // upsert). This lets us return the right "added" value to the caller.
            boolean alreadyAssociatedInNew = false;
            if (mode.writesToNewTables() && !mode.writesToOldTables()) {
                String existsQuery = "SELECT 1 FROM " + Config.getConfig(this).getRecipeUserTenantsTable()
                        + " WHERE app_id = ? AND tenant_id = ? AND recipe_user_id = ? LIMIT 1";
                alreadyAssociatedInNew = io.supertokens.storage.postgresql.QueryExecutorTemplate.execute(
                        sqlCon, existsQuery, pst -> {
                            pst.setString(1, tenantIdentifier.getAppId());
                            pst.setString(2, tenantIdentifier.getTenantId());
                            pst.setString(3, userId);
                        }, rs -> rs.next());
            }

            if (mode.writesToNewTables()) {
                AccountInfoQueries.addTenantIdToRecipeUser_Transaction(this, sqlCon, tenantIdentifier, lockedUser);
            }

            boolean added;
            if (recipeId.equals("emailpassword")) {
                added = EmailPasswordQueries.addUserIdToTenant_Transaction(this, sqlCon, tenantIdentifier,
                        userId);
            } else if (recipeId.equals("thirdparty")) {
                added = ThirdPartyQueries.addUserIdToTenant_Transaction(this, sqlCon, tenantIdentifier, userId);
            } else if (recipeId.equals("passwordless")) {
                added = PasswordlessQueries.addUserIdToTenant_Transaction(this, sqlCon, tenantIdentifier,
                        userId);
            } else {
                throw new IllegalStateException("Should never come here!");
            }

            // In MIGRATED mode we compute `added` from pre-check: if no row existed
            // before, this call inserted at least one via addTenantIdToRecipeUser_Transaction.
            if (mode.writesToNewTables() && !mode.writesToOldTables()) {
                added = !alreadyAssociatedInNew;
            }

            sqlCon.commit();
            return added;
        } catch (SQLException throwables) {
            PostgreSQLConfig config = Config.getConfig(this);
            ServerErrorMessage serverErrorMessage = ((PSQLException) throwables).getServerErrorMessage();

            if (isForeignKeyConstraintError(serverErrorMessage, config.getUsersTable(), "tenant_id")) {
                throw new TenantOrAppNotFoundException(tenantIdentifier);
            }
            if (isUniqueConstraintError(serverErrorMessage, config.getEmailPasswordUserToTenantTable(), "email")) {
                throw new DuplicateEmailException();
            }
            if (isUniqueConstraintError(serverErrorMessage, config.getThirdPartyUserToTenantTable(),
                    "third_party_user_id")) {
                throw new DuplicateThirdPartyUserException();
            }
            if (isUniqueConstraintError(serverErrorMessage,
                    Config.getConfig(this).getPasswordlessUserToTenantTable(), "phone_number")) {
                throw new DuplicatePhoneNumberException();
            }
            if (isUniqueConstraintError(serverErrorMessage,
                    Config.getConfig(this).getPasswordlessUserToTenantTable(), "email")) {
                throw new DuplicateEmailException();
            }

            throw new StorageQueryException(throwables);
        } catch (UserNotFoundForLockingException e) {
            throw new UnknownUserIdException();
        }
    }

    @Override
    public boolean removeUserIdFromTenant(TenantIdentifier tenantIdentifier, String userId)
            throws StorageQueryException {
        try {
            return this.startTransaction(con -> {
                Connection sqlCon = (Connection) con.getConnection();
                try {
                    boolean removed = removeUserIdFromTenant_Transaction(tenantIdentifier, con, userId);
                    sqlCon.commit();
                    return removed;
                } catch (StorageQueryException throwables) {
                    throw new StorageTransactionLogicException(throwables);
                } catch (SQLException throwables) {
                    throw new StorageTransactionLogicException(throwables);
                }
            });
        } catch (StorageTransactionLogicException e) {
            if (e.actualException instanceof SQLException) {
                throw new StorageQueryException(e.actualException);
            } else if (e.actualException instanceof StorageQueryException) {
                throw (StorageQueryException) e.actualException;
            }
            throw new StorageQueryException(e.actualException);
        }
    }

    @Override
    public boolean removeUserIdFromTenant_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                                      String userId) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            // First acquire lock on the user - if user doesn't exist, return false
            LockedUser lockedUser;
            try {
                lockedUser = UserLockingQueries.lockUser(this, sqlCon, tenantIdentifier.toAppIdentifier(), userId);
            } catch (UserNotFoundForLockingException e) {
                return false; // No auth user to remove; nothing was written
            }

            // Get recipe ID from LockedUser (fetched from app_id_to_user_id during lock acquisition)
            String recipeId = GeneralQueries.getRecipeIdForUser_Transaction(lockedUser);

            boolean removed;
            if (recipeId.equals("emailpassword")) {
                removed = EmailPasswordQueries.removeUserIdFromTenant_Transaction(this, sqlCon,
                        tenantIdentifier, userId);
            } else if (recipeId.equals("thirdparty")) {
                removed = ThirdPartyQueries.removeUserIdFromTenant_Transaction(this, sqlCon, tenantIdentifier,
                        userId);
            } else if (recipeId.equals("passwordless")) {
                removed = PasswordlessQueries.removeUserIdFromTenant_Transaction(this, sqlCon, tenantIdentifier,
                        userId);
            } else {
                throw new IllegalStateException("Should never come here!");
            }
            MigrationMode mode = Config.getConfig(Start.this).getMigrationMode();
            if (mode.writesToNewTables()) {
                AccountInfoQueries.removeAccountInfoReservationForPrimaryUserWhileRemovingTenant_Transaction(this, sqlCon, tenantIdentifier, lockedUser);
                AccountInfoQueries.removeAccountInfoForRecipeUserWhileRemovingTenant_Transaction(this, sqlCon, tenantIdentifier, lockedUser);
            }

            return removed;
        } catch (SQLException throwables) {
            throw new StorageQueryException(throwables);
        }
    }

    @Override
    public boolean deleteDashboardUserWithUserId(AppIdentifier appIdentifier, String userId)
            throws StorageQueryException {
        try {
            return DashboardQueries.deleteDashboardUserWithUserId(this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void createNewDashboardUserSession(AppIdentifier appIdentifier, String userId, String sessionId,
                                              long timeCreated, long expiry)
            throws StorageQueryException, UserIdNotFoundException {
        try {
            DashboardQueries.createDashboardSession(this, appIdentifier, userId, sessionId, timeCreated,
                    expiry);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                ServerErrorMessage serverMessage =
                        ((PSQLException) e).getServerErrorMessage();

                if (isForeignKeyConstraintError(serverMessage,
                        Config.getConfig(this).getDashboardSessionsTable(), "user_id")) {
                    throw new UserIdNotFoundException();
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public DashboardSessionInfo[] getAllSessionsForUserId(AppIdentifier appIdentifier, String userId) throws
            StorageQueryException {
        try {
            return DashboardQueries.getAllSessionsForUserId(this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public DashboardSessionInfo getSessionInfoWithSessionId(AppIdentifier appIdentifier, String sessionId) throws
            StorageQueryException {
        try {
            return DashboardQueries.getSessionInfoWithSessionId(this, appIdentifier, sessionId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean revokeSessionWithSessionId(AppIdentifier appIdentifier, String sessionId)
            throws StorageQueryException {
        try {
            return DashboardQueries.deleteDashboardUserSessionWithSessionId(this, appIdentifier,
                    sessionId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateDashboardUsersEmailWithUserId_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                                String userId,
                                                                String newEmail) throws StorageQueryException,
            io.supertokens.pluginInterface.dashboard.exceptions.DuplicateEmailException, UserIdNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            if (!DashboardQueries.updateDashboardUsersEmailWithUserId_Transaction(this,
                    sqlCon, appIdentifier, userId, newEmail)) {
                throw new UserIdNotFoundException();
            }
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverErrorMessage = ((PSQLException) e).getServerErrorMessage();

                if (isUniqueConstraintError(serverErrorMessage,
                        config.getDashboardUsersTable(),
                        "email")) {
                    throw new io.supertokens.pluginInterface.dashboard.exceptions.DuplicateEmailException();
                }
            }
            throw new StorageQueryException(e);
        }

    }

    @Override
    public void updateDashboardUsersPasswordWithUserId_Transaction(AppIdentifier appIdentifier,
                                                                   TransactionConnection con, String userId,
                                                                   String newPassword)
            throws StorageQueryException, UserIdNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            if (!DashboardQueries.updateDashboardUsersPasswordWithUserId_Transaction(this,
                    sqlCon, appIdentifier, userId, newPassword)) {
                throw new UserIdNotFoundException();
            }
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public DashboardUser[] getAllDashboardUsers(AppIdentifier appIdentifier) throws StorageQueryException {
        try {
            return DashboardQueries.getAllDashBoardUsers(this, appIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public DashboardUser getDashboardUserByUserId(AppIdentifier appIdentifier, String userId)
            throws StorageQueryException {
        try {
            return DashboardQueries.getDashboardUserByUserId(this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void createNewDashboardUser(AppIdentifier appIdentifier, DashboardUser userInfo)
            throws StorageQueryException, io.supertokens.pluginInterface.dashboard.exceptions.DuplicateUserIdException,
            io.supertokens.pluginInterface.dashboard.exceptions.DuplicateEmailException, TenantOrAppNotFoundException {
        try {
            DashboardQueries.createDashboardUser(this, appIdentifier, userInfo.userId, userInfo.email,
                    userInfo.passwordHash,
                    userInfo.timeJoined);
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverErrorMessage = ((PSQLException) e).getServerErrorMessage();

                if (isPrimaryKeyError(serverErrorMessage, config.getDashboardUsersTable())) {
                    throw new io.supertokens.pluginInterface.dashboard.exceptions.DuplicateUserIdException();
                }
                if (isUniqueConstraintError(serverErrorMessage, config.getDashboardUsersTable(),
                        "email")) {
                    throw new io.supertokens.pluginInterface.dashboard.exceptions.DuplicateEmailException();
                }
                if (isForeignKeyConstraintError(serverErrorMessage, config.getDashboardUsersTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(appIdentifier);
                }

            }
            throw new StorageQueryException(e);
        }

    }

    @Override
    public DashboardUser getDashboardUserByEmail(AppIdentifier appIdentifier, String email)
            throws StorageQueryException {
        try {
            return DashboardQueries.getDashboardUserByEmail(this, appIdentifier, email);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void revokeExpiredSessions() throws StorageQueryException {
        try {
            DashboardQueries.deleteExpiredSessions(this);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }

    }

    // TOTP recipe:
    @TestOnly
    @Override
    public void createDevice(AppIdentifier appIdentifier, TOTPDevice device)
            throws DeviceAlreadyExistsException, TenantOrAppNotFoundException, StorageQueryException {
        try {
            startTransaction(con -> {
                try {
                    createDevice_Transaction(con, appIdentifier, device);
                } catch (DeviceAlreadyExistsException | TenantOrAppNotFoundException e) {
                    throw new StorageTransactionLogicException(e);
                }
                return null;
            });
        } catch (StorageTransactionLogicException e) {
            if (e.actualException instanceof DeviceAlreadyExistsException) {
                throw (DeviceAlreadyExistsException) e.actualException;
            } else if (e.actualException instanceof TenantOrAppNotFoundException) {
                throw (TenantOrAppNotFoundException) e.actualException;
            } else if (e.actualException instanceof StorageQueryException) {
                throw (StorageQueryException) e.actualException;
            }
        }
    }

    @Override
    public TOTPDevice createDevice_Transaction(TransactionConnection con, AppIdentifier appIdentifier,
                                               TOTPDevice device)
            throws StorageQueryException, DeviceAlreadyExistsException, TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            TOTPQueries.createDevice_Transaction(this, sqlCon, appIdentifier, device);
            return device;
        } catch (SQLException e) {
            Exception actualException = e;

            if (actualException instanceof PSQLException) {
                ServerErrorMessage errMsg = ((PSQLException) actualException).getServerErrorMessage();

                if (isPrimaryKeyError(errMsg, Config.getConfig(this).getTotpUserDevicesTable())) {
                    throw new DeviceAlreadyExistsException();
                } else if (isForeignKeyConstraintError(errMsg, Config.getConfig(this).getTotpUsersTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(appIdentifier);
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void createDevices_Transaction(TransactionConnection con, AppIdentifier appIdentifier,
                                          List<TOTPDevice> devices)
            throws StorageQueryException, TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            TOTPQueries.createDevices_Transaction(this, sqlCon, appIdentifier, devices);
        } catch (SQLException e) {
            Exception actualException = e;

            if (actualException instanceof PSQLException) {
                ServerErrorMessage errMsg = ((PSQLException) actualException).getServerErrorMessage();
                if (isForeignKeyConstraintError(errMsg, Config.getConfig(this).getTotpUsersTable(), "app_id")) {
                    throw new TenantOrAppNotFoundException(appIdentifier);
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public TOTPDevice getDeviceByName_Transaction(TransactionConnection con, AppIdentifier appIdentifier, String userId,
                                                  String deviceName) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return TOTPQueries.getDeviceByName_Transaction(this, sqlCon, appIdentifier, userId, deviceName);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void markDeviceAsVerified(AppIdentifier appIdentifier, String userId, String deviceName)
            throws StorageQueryException, UnknownDeviceException {
        try {
            int matchedCount = TOTPQueries.markDeviceAsVerified(this, appIdentifier, userId, deviceName);
            if (matchedCount == 0) {
                // Note matchedCount != updatedCount
                throw new UnknownDeviceException();
            }
            return; // Device was marked as verified
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int deleteDevice_Transaction(TransactionConnection con, AppIdentifier appIdentifier, String userId,
                                        String deviceName)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return TOTPQueries.deleteDevice_Transaction(this, sqlCon, appIdentifier, userId, deviceName);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void removeUser_Transaction(TransactionConnection con, AppIdentifier appIdentifier, String userId)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            TOTPQueries.removeUser_Transaction(this, sqlCon, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean removeUser(TenantIdentifier tenantIdentifier, String userId)
            throws StorageQueryException {
        try {
            return TOTPQueries.removeUser(this, tenantIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateDeviceName(AppIdentifier appIdentifier, String userId, String oldDeviceName, String newDeviceName)
            throws StorageQueryException,
            UnknownDeviceException, DeviceAlreadyExistsException {
        try {
            int updatedCount = TOTPQueries.updateDeviceName(this, appIdentifier, userId, oldDeviceName, newDeviceName);
            if (updatedCount == 0) {
                throw new UnknownDeviceException();
            }
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                ServerErrorMessage errMsg = ((PSQLException) e).getServerErrorMessage();
                if (isPrimaryKeyError(errMsg, Config.getConfig(this).getTotpUserDevicesTable())) {
                    throw new DeviceAlreadyExistsException();
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public TOTPDevice[] getDevices(AppIdentifier appIdentifier, String userId)
            throws StorageQueryException {
        try {
            return TOTPQueries.getDevices(this, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public TOTPDevice[] getDevices_Transaction(TransactionConnection con, AppIdentifier appIdentifier, String userId)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return TOTPQueries.getDevices_Transaction(this, sqlCon, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public Map<String, TOTPDevice[]> getDevicesForMultipleUsers(AppIdentifier appIdentifier, List<String> userIds)
            throws StorageQueryException {
        if (userIds == null || userIds.isEmpty()) {
            return new HashMap<>();
        }
        try {
            Map<String, List<TOTPDevice>> devicesMap = TOTPQueries.getDevicesForMultipleUsers(this, appIdentifier, userIds);
            // Convert Map<String, List<TOTPDevice>> to Map<String, TOTPDevice[]>
            Map<String, TOTPDevice[]> result = new HashMap<>();
            for (Map.Entry<String, List<TOTPDevice>> entry : devicesMap.entrySet()) {
                result.put(entry.getKey(), entry.getValue().toArray(new TOTPDevice[0]));
            }
            return result;
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void insertUsedCode_Transaction(TransactionConnection con, TenantIdentifier tenantIdentifier,
                                           TOTPUsedCode usedCodeObj)
            throws StorageQueryException, UnknownTotpUserIdException, UsedCodeAlreadyExistsException,
            TenantOrAppNotFoundException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            TOTPQueries.insertUsedCode_Transaction(this, sqlCon, tenantIdentifier, usedCodeObj);
        } catch (SQLException e) {
            ServerErrorMessage err = ((PSQLException) e).getServerErrorMessage();

            if (isPrimaryKeyError(err, Config.getConfig(this).getTotpUsedCodesTable())) {
                throw new UsedCodeAlreadyExistsException();
            } else if (isForeignKeyConstraintError(err, Config.getConfig(this).getTotpUsedCodesTable(),
                    "user_id")) {
                throw new UnknownTotpUserIdException();
            } else if (isForeignKeyConstraintError(err, Config.getConfig(this).getTotpUsedCodesTable(), "tenant_id")) {
                throw new TenantOrAppNotFoundException(tenantIdentifier);
            }

            throw new StorageQueryException(e);
        }
    }

    @Override
    public TOTPUsedCode[] getAllUsedCodesDescOrder_Transaction(TransactionConnection con,
                                                               TenantIdentifier tenantIdentifier, String userId)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return TOTPQueries.getAllUsedCodesDescOrder_Transaction(this, sqlCon, tenantIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public TOTPUsedCode[] getAllUsedCodesDescOrder_Transaction(TransactionConnection con,
                                                               AppIdentifier appIdentifier, String userId)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return TOTPQueries.getAllUsedCodesDescOrder_Transaction(this, sqlCon, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int removeExpiredCodes(TenantIdentifier tenantIdentifier, long expiredBefore)
            throws StorageQueryException {
        try {
            return TOTPQueries.removeExpiredCodes(this, tenantIdentifier, expiredBefore);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public Set<String> getValidFieldsInConfig() {
        return PostgreSQLConfig.getValidFields();
    }

    @Override
    public List<ConfigFieldInfo> getPluginConfigFieldsInfo() {
        return PostgreSQLConfig.getConfigFieldsInfoForDashboard(this);
    }

    @Override
    public void setLogLevels(Set<LOG_LEVEL> logLevels) {
        Config.setLogLevels(this, logLevels);
    }

    @TestOnly
    @Override
    public String[] getAllTablesInTheDatabase() throws StorageQueryException {
        if (!isTesting) {
            throw new UnsupportedOperationException();
        }
        try {
            return GeneralQueries.getAllTablesInTheDatabase(this);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @TestOnly
    @Override
    public String[] getAllTablesInTheDatabaseThatHasDataForAppId(String appId) throws StorageQueryException {
        if (!isTesting) {
            throw new UnsupportedOperationException();
        }
        try {
            return GeneralQueries.getAllTablesInTheDatabaseThatHasDataForAppId(this, appId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo getPrimaryUserById_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                             String userId)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            return GeneralQueries.getPrimaryUserInfoForUserId_Transaction(this, sqlCon, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo[] listPrimaryUsersByThirdPartyInfo(AppIdentifier appIdentifier,
                                                                 String thirdPartyId,
                                                                 String thirdPartyUserId)
            throws StorageQueryException {
        try {
            return GeneralQueries.listPrimaryUsersByThirdPartyInfo(this, appIdentifier,
                    thirdPartyId, thirdPartyUserId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo[] listPrimaryUsersByThirdPartyInfo_Transaction(AppIdentifier appIdentifier,
                                                                             TransactionConnection con,
                                                                             String thirdPartyId,
                                                                             String thirdPartyUserId)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            return GeneralQueries.listPrimaryUsersByThirdPartyInfo_Transaction(this, sqlCon, appIdentifier,
                    thirdPartyId, thirdPartyUserId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean makePrimaryUser_Transaction(AppIdentifier appIdentifier, TransactionConnection con, String userId)
            throws StorageQueryException, AccountInfoAlreadyAssociatedWithAnotherPrimaryUserIdException,
            CannotBecomePrimarySinceRecipeUserIdAlreadyLinkedWithPrimaryUserIdException, UnknownUserIdException {
        try {
            Connection sqlCon = (Connection) con.getConnection();

            // Acquire lock on the user to prevent race conditions
            LockedUser lockedUser;
            try {
                lockedUser = UserLockingQueries.lockUser(this, sqlCon, appIdentifier, userId);
            } catch (UserNotFoundForLockingException e) {
                throw new UnknownUserIdException();
            }

            MigrationMode mode = Config.getConfig(this).getMigrationMode();
            // Use the LockedUser version of addPrimaryUserAccountInfo_Transaction
            boolean didBecomePrimary;
            if (mode.writesToNewTables()) {
                didBecomePrimary = AccountInfoQueries.addPrimaryUserAccountInfo_Transaction(
                        this, sqlCon, appIdentifier, lockedUser);
            } else {
                // In LEGACY mode, check if user is already primary
                AuthRecipeUserInfo existingUser = GeneralQueries.getPrimaryUserInfoForUserId_Transaction(
                        this, sqlCon, appIdentifier, userId);
                if (existingUser == null) {
                    throw new UnknownUserIdException();
                }
                if (existingUser.isPrimaryUser && existingUser.getSupertokensUserId().equals(userId)) {
                    didBecomePrimary = false; // already primary
                } else if (existingUser.isPrimaryUser) {
                    throw new CannotBecomePrimarySinceRecipeUserIdAlreadyLinkedWithPrimaryUserIdException(
                            existingUser.getSupertokensUserId(),
                            "This user ID is already linked to another user ID");
                } else {
                    // Check for conflicting account info
                    CanBecomePrimaryResult checkResult = checkIfLoginMethodCanBecomePrimary_legacy(sqlCon, appIdentifier, userId, true);
                    if (checkResult.status == CanBecomePrimaryResult.RESULT.CONFLICTING_ACCOUNT_INFO) {
                        throw new AccountInfoAlreadyAssociatedWithAnotherPrimaryUserIdException(
                                checkResult.conflictingPrimaryUserId, checkResult.message);
                    }
                    didBecomePrimary = true;
                }
            }
            if (didBecomePrimary) {
                GeneralQueries.makePrimaryUser_Transaction(this, sqlCon, appIdentifier, userId);
            }
            return didBecomePrimary;
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean linkAccounts_Transaction(AppIdentifier appIdentifier, TransactionConnection con, String recipeUserId,
                                         String primaryUserId)
            throws StorageQueryException, CannotLinkSinceRecipeUserIdAlreadyLinkedWithAnotherPrimaryUserIdException,
            AccountInfoAlreadyAssociatedWithAnotherPrimaryUserIdException, InputUserIdIsNotAPrimaryUserException,
            UnknownUserIdException {
        try {
            Connection sqlCon = (Connection) con.getConnection();

            // Acquire locks on both users to prevent race conditions
            LockedUserPair lockedUsers;
            try {
                lockedUsers = UserLockingQueries.lockUsersForLinking(this, sqlCon, appIdentifier, recipeUserId, primaryUserId);
            } catch (UserNotFoundForLockingException e) {
                throw new UnknownUserIdException();
            }

            LockedUser recipeUser = lockedUsers.getRecipeUser();
            LockedUser primaryUser = lockedUsers.getPrimaryUser();

            if (recipeUser.isLinked() && recipeUser.getPrimaryUserId().equals(primaryUser.getPrimaryUserId())){
                return false;
            }

            MigrationMode mode = Config.getConfig(this).getMigrationMode();
            // Use the LockedUser version of reserveAccountInfoForLinking_Transaction
            boolean didLinkAccounts;
            if (mode.writesToNewTables()) {
                didLinkAccounts = AccountInfoQueries.reserveAccountInfoForLinking_Transaction(
                        this, sqlCon, appIdentifier, recipeUser, primaryUser);
            } else {
                // In LEGACY mode, check for conflicts using legacy tables
                io.supertokens.pluginInterface.authRecipe.CanLinkAccountsResult checkResult =
                        checkIfLoginMethodsCanBeLinked_legacy(sqlCon, appIdentifier, primaryUserId, recipeUserId, true);
                switch (checkResult.status) {
                    case OK:
                        didLinkAccounts = true;
                        break;
                    case WAS_ALREADY_LINKED_TO_PRIMARY_USER:
                        didLinkAccounts = false;
                        break;
                    case INPUT_USER_IS_NOT_PRIMARY_USER:
                        throw new InputUserIdIsNotAPrimaryUserException(primaryUserId);
                    case RECIPE_USER_LINKED_TO_ANOTHER_PRIMARY_USER:
                        // Need to get the recipe user info for the exception
                        AuthRecipeUserInfo recipeUserInfo = GeneralQueries.getPrimaryUserInfoForUserId_Transaction(
                                this, sqlCon, appIdentifier, recipeUserId);
                        throw new CannotLinkSinceRecipeUserIdAlreadyLinkedWithAnotherPrimaryUserIdException(
                                recipeUserInfo);
                    case ACCOUNT_INFO_ASSOCIATED_WITH_ANOTHER_PRIMARY_USER:
                        throw new AccountInfoAlreadyAssociatedWithAnotherPrimaryUserIdException(
                                checkResult.conflictingPrimaryUserId, checkResult.message);
                    default:
                        throw new IllegalStateException("should never happen");
                }
            }
            if (didLinkAccounts) {
                // Use the resolved primary user ID from LockedUserPair, not the raw parameter
                // (the raw parameter might be a recipe user ID of an already-linked user)
                String resolvedPrimaryUserId = primaryUser.getPrimaryUserId() != null
                        ? primaryUser.getPrimaryUserId() : primaryUserId;
                GeneralQueries.linkAccounts_Transaction(this, sqlCon, appIdentifier, recipeUserId, resolvedPrimaryUserId);
            }
            return didLinkAccounts;
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void unlinkAccounts_Transaction(AppIdentifier appIdentifier, TransactionConnection con, String primaryUserId,
                                           String recipeUserId)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            MigrationMode mode = Config.getConfig(this).getMigrationMode();
            // we do not bother returning if a row was updated here or not, cause it's happening
            // in a transaction anyway.
            GeneralQueries.unlinkAccounts_Transaction(this, sqlCon, appIdentifier, primaryUserId, recipeUserId);
            if (mode.writesToNewTables()) {
                AccountInfoQueries.doRemoveAccountInfoReservationForUnlinking(this, sqlCon, appIdentifier, recipeUserId);
            }
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateTimeJoinedForPrimaryUsers_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                            List<String> primaryUserIds) throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            // The internal query batch-normalizes primary_or_recipe_user_time_joined to the group MIN across
            // every table carrying the column, respecting the storage's migration-mode branching.
            GeneralQueries.updateTimeJoinedForPrimaryUsers_Transaction(this, sqlCon, appIdentifier, primaryUserIds);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public long countTenantUsersJoinedSince(TenantIdentifier tenantIdentifier, long sinceMs)
            throws StorageQueryException {
        try {
            return GeneralQueries.countTenantUsersJoinedSince(this, tenantIdentifier, sinceMs);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public long computeTenantUserCountAnchor(TenantIdentifier tenantIdentifier, long sinceMs)
            throws StorageQueryException {
        try {
            return GeneralQueries.computeTenantUserCountAnchor(this, tenantIdentifier, sinceMs);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean doesUserIdExist_Transaction(TransactionConnection con, AppIdentifier appIdentifier,
                                               String externalUserId) throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            return GeneralQueries.doesUserIdExist_Transaction(this, sqlCon, appIdentifier, externalUserId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public CanBecomePrimaryResult checkIfLoginMethodCanBecomePrimary(AppIdentifier appIdentifier, String recipeUserId)
            throws StorageQueryException, UnknownUserIdException {
        if (Config.getConfig(this).getMigrationMode().readsFromNewTables()) {
            return AccountInfoQueries.checkIfLoginMethodCanBecomePrimary(this, appIdentifier, recipeUserId);
        }
        try (Connection sqlCon = ConnectionPool.getConnection(this)) {
            return checkIfLoginMethodCanBecomePrimary_legacy(sqlCon, appIdentifier, recipeUserId, false);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    private void checkLegacyEmailConflict(Connection sqlCon, AppIdentifier appIdentifier, String userId, String newEmail)
            throws StorageQueryException, EmailChangeNotAllowedException {
        try {
            AuthRecipeUserInfo user = GeneralQueries.getPrimaryUserInfoForUserId_Transaction(this, sqlCon,
                    appIdentifier, userId);
            if (user != null && user.isPrimaryUser) {
                lockLegacyAccountInfoKeys_Transaction(sqlCon, appIdentifier,
                        List.of("email~" + newEmail));
                AuthRecipeUserInfo[] existingUsers = GeneralQueries.listPrimaryUsersByEmail_legacy_forApp_Transaction(
                        this, sqlCon, appIdentifier, newEmail);
                for (AuthRecipeUserInfo existingUser : existingUsers) {
                    if (existingUser.isPrimaryUser
                            && !existingUser.getSupertokensUserId().equals(user.getSupertokensUserId())) {
                        for (String tenantId : user.tenantIds) {
                            if (existingUser.tenantIds.contains(tenantId)) {
                                throw new EmailChangeNotAllowedException();
                            }
                        }
                    }
                }
            }
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    private void checkLegacyPhoneConflict(Connection sqlCon, AppIdentifier appIdentifier, String userId, String newPhone)
            throws StorageQueryException, PhoneNumberChangeNotAllowedException {
        try {
            AuthRecipeUserInfo user = GeneralQueries.getPrimaryUserInfoForUserId_Transaction(this, sqlCon,
                    appIdentifier, userId);
            if (user != null && user.isPrimaryUser) {
                lockLegacyAccountInfoKeys_Transaction(sqlCon, appIdentifier,
                        List.of("phone~" + newPhone));
                AuthRecipeUserInfo[] existingUsers = GeneralQueries.listPrimaryUsersByPhoneNumber_legacy_forApp_Transaction(
                        this, sqlCon, appIdentifier, newPhone);
                for (AuthRecipeUserInfo existingUser : existingUsers) {
                    if (existingUser.isPrimaryUser
                            && !existingUser.getSupertokensUserId().equals(user.getSupertokensUserId())) {
                        for (String tenantId : user.tenantIds) {
                            if (existingUser.tenantIds.contains(tenantId)) {
                                throw new PhoneNumberChangeNotAllowedException();
                            }
                        }
                    }
                }
            }
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    /*
     * LEGACY migration mode only. There the "one primary user per email / phone number / third-party identity per
     * tenant" checks are plain reads of the old tables, and no reservation-table constraint backs them. Under
     * READ_COMMITTED two transactions can each pass the check before the other commits, and both commit. Every
     * transaction that checks or claims an account info for a primary user therefore takes a transaction-scoped
     * advisory lock on that account info (app-wide, like the checks) before running the check. A waiting
     * transaction then runs its checks only after the holder committed, and sees its changes. The keys of one
     * call are locked in sorted order; a deadlock that still occurs (e.g. together with user row locks) is
     * detected by PostgreSQL (SQLState 40P01), rolled back and retried by startTransaction.
     */
    private static void addLegacyAccountInfoLockKeys(Set<String> keys, LoginMethod lm) {
        if (lm.email != null) {
            keys.add("email~" + lm.email);
        }
        if (lm.phoneNumber != null) {
            keys.add("phone~" + lm.phoneNumber);
        }
        if (lm.thirdParty != null) {
            keys.add("thirdparty~" + lm.thirdParty.id + "~" + lm.thirdParty.userId);
        }
    }

    private void lockLegacyAccountInfoKeys_Transaction(Connection sqlCon, AppIdentifier appIdentifier,
                                                       Collection<String> keys)
            throws SQLException, StorageQueryException {
        for (String key : new TreeSet<>(keys)) {
            io.supertokens.storage.postgresql.queries.Utils.takeAdvisoryLockBlocking(sqlCon,
                    "legacy_account_info~" + appIdentifier.getAppId() + "~" + key);
        }
    }

    private void lockLegacyAccountInfos_Transaction(Connection sqlCon, AppIdentifier appIdentifier,
                                                    Collection<LoginMethod> loginMethods)
            throws SQLException, StorageQueryException {
        Set<String> keys = new HashSet<>();
        for (LoginMethod lm : loginMethods) {
            addLegacyAccountInfoLockKeys(keys, lm);
        }
        lockLegacyAccountInfoKeys_Transaction(sqlCon, appIdentifier, keys);
    }

    private CanBecomePrimaryResult checkIfLoginMethodCanBecomePrimary_legacy(Connection sqlCon,
                                                                             AppIdentifier appIdentifier,
                                                                             String recipeUserId,
                                                                             boolean lockAccountInfos)
            throws StorageQueryException, UnknownUserIdException {
        try {
            AuthRecipeUserInfo user = GeneralQueries.getPrimaryUserInfoForUserId_Transaction(this, sqlCon,
                    appIdentifier, recipeUserId);
            if (user == null) {
                throw new UnknownUserIdException();
            }

            if (user.isPrimaryUser) {
                if (user.getSupertokensUserId().equals(recipeUserId)) {
                    return CanBecomePrimaryResult.wasAlreadyAPrimaryUserResult();
                } else {
                    return CanBecomePrimaryResult.linkedWithAnotherPrimaryUserResult(user.getSupertokensUserId());
                }
            }

            if (lockAccountInfos) {
                List<LoginMethod> ownLoginMethods = new ArrayList<>();
                for (LoginMethod lm : user.loginMethods) {
                    if (lm.getSupertokensUserId().equals(recipeUserId)) {
                        ownLoginMethods.add(lm);
                    }
                }
                lockLegacyAccountInfos_Transaction(sqlCon, appIdentifier, ownLoginMethods);
            }

            // Check for conflicting account info with other primary users
            for (LoginMethod lm : user.loginMethods) {
                if (!lm.getSupertokensUserId().equals(recipeUserId)) continue;

                if (lm.email != null) {
                    AuthRecipeUserInfo[] usersWithEmail = GeneralQueries.listPrimaryUsersByEmail_legacy_forApp_Transaction(
                            this, sqlCon, appIdentifier, lm.email);
                    for (AuthRecipeUserInfo u : usersWithEmail) {
                        if (u.isPrimaryUser) {
                            for (String tenantId : user.tenantIds) {
                                if (u.tenantIds.contains(tenantId)) {
                                    return CanBecomePrimaryResult.conflictingAccountInfoResult(
                                            u.getSupertokensUserId(),
                                            "This user's email is already associated with another user ID");
                                }
                            }
                        }
                    }
                }

                if (lm.phoneNumber != null) {
                    AuthRecipeUserInfo[] usersWithPhone = GeneralQueries.listPrimaryUsersByPhoneNumber_legacy_forApp_Transaction(
                            this, sqlCon, appIdentifier, lm.phoneNumber);
                    for (AuthRecipeUserInfo u : usersWithPhone) {
                        if (u.isPrimaryUser) {
                            for (String tenantId : user.tenantIds) {
                                if (u.tenantIds.contains(tenantId)) {
                                    return CanBecomePrimaryResult.conflictingAccountInfoResult(
                                            u.getSupertokensUserId(),
                                            "This user's phone number is already associated with another user ID");
                                }
                            }
                        }
                    }
                }

                if (lm.thirdParty != null) {
                    List<String> tpUserIds = ThirdPartyQueries.listPrimaryUserIdsByThirdPartyInfo_legacy_Transaction(
                            this, sqlCon, appIdentifier, lm.thirdParty.id, lm.thirdParty.userId);
                    for (String tpUserId : tpUserIds) {
                        if (!tpUserId.equals(recipeUserId)) {
                            // Check tenant overlap before declaring conflict
                            AuthRecipeUserInfo tpUser = GeneralQueries.getPrimaryUserInfoForUserId_Transaction(
                                    this, sqlCon, appIdentifier, tpUserId);
                            if (tpUser != null && tpUser.isPrimaryUser) {
                                for (String tenantId : user.tenantIds) {
                                    if (tpUser.tenantIds.contains(tenantId)) {
                                        return CanBecomePrimaryResult.conflictingAccountInfoResult(tpUserId,
                                                "This user's third party login is already associated with another user ID");
                                    }
                                }
                            }
                        }
                    }
                }
            }

            return CanBecomePrimaryResult.okResult();
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public io.supertokens.pluginInterface.authRecipe.CanLinkAccountsResult checkIfLoginMethodsCanBeLinked(
            AppIdentifier appIdentifier,
            String primaryUserId, String recipeUserId) throws StorageQueryException, UnknownUserIdException {
        if (Config.getConfig(this).getMigrationMode().readsFromNewTables()) {
            return AccountInfoQueries.checkIfLoginMethodsCanBeLinked(this, appIdentifier,
                    primaryUserId, recipeUserId);
        }
        try (Connection sqlCon = ConnectionPool.getConnection(this)) {
            return checkIfLoginMethodsCanBeLinked_legacy(sqlCon, appIdentifier, primaryUserId, recipeUserId, false);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    private io.supertokens.pluginInterface.authRecipe.CanLinkAccountsResult checkIfLoginMethodsCanBeLinked_legacy(
            Connection sqlCon, AppIdentifier appIdentifier, String inputPrimaryUserId, String recipeUserId,
            boolean lockAccountInfos)
            throws StorageQueryException, UnknownUserIdException {
        try {
            AuthRecipeUserInfo primaryUser = GeneralQueries.getPrimaryUserInfoForUserId_Transaction(this, sqlCon,
                    appIdentifier, inputPrimaryUserId);
            if (primaryUser == null) {
                throw new UnknownUserIdException();
            }
            if (!primaryUser.isPrimaryUser) {
                return io.supertokens.pluginInterface.authRecipe.CanLinkAccountsResult.inputUserIsNotPrimaryUserResult();
            }

            AuthRecipeUserInfo recipeUser = GeneralQueries.getPrimaryUserInfoForUserId_Transaction(this, sqlCon,
                    appIdentifier, recipeUserId);
            if (recipeUser == null) {
                throw new UnknownUserIdException();
            }

            if (recipeUser.isPrimaryUser) {
                if (recipeUser.getSupertokensUserId().equals(primaryUser.getSupertokensUserId())) {
                    return io.supertokens.pluginInterface.authRecipe.CanLinkAccountsResult
                            .wasAlreadyLinkedToPrimaryUserResult();
                } else {
                    return io.supertokens.pluginInterface.authRecipe.CanLinkAccountsResult
                            .recipeUserLinkedToAnotherPrimaryUserResult(recipeUser.getSupertokensUserId());
                }
            }

            // Check for conflicting account info — union of tenant IDs from both users
            Set<String> allTenantIds = new java.util.HashSet<>();
            for (String t : primaryUser.tenantIds) allTenantIds.add(t);
            for (String t : recipeUser.tenantIds) allTenantIds.add(t);

            // Check all login methods of both users for conflicts
            List<LoginMethod> allLoginMethods = new java.util.ArrayList<>();
            allLoginMethods.addAll(java.util.Arrays.asList(primaryUser.loginMethods));
            allLoginMethods.addAll(java.util.Arrays.asList(recipeUser.loginMethods));

            if (lockAccountInfos) {
                lockLegacyAccountInfos_Transaction(sqlCon, appIdentifier, allLoginMethods);
            }

            for (LoginMethod lm : allLoginMethods) {
                if (lm.email != null) {
                    AuthRecipeUserInfo[] usersWithEmail = GeneralQueries.listPrimaryUsersByEmail_legacy_forApp_Transaction(
                            this, sqlCon, appIdentifier, lm.email);
                    for (AuthRecipeUserInfo u : usersWithEmail) {
                        if (u.isPrimaryUser && !u.getSupertokensUserId().equals(primaryUser.getSupertokensUserId())) {
                            for (String tenantId : allTenantIds) {
                                if (u.tenantIds.contains(tenantId)) {
                                    return io.supertokens.pluginInterface.authRecipe.CanLinkAccountsResult
                                            .notOkResult(u.getSupertokensUserId(),
                                                    "This user's email is already associated with another user ID");
                                }
                            }
                        }
                    }
                }

                if (lm.phoneNumber != null) {
                    AuthRecipeUserInfo[] usersWithPhone = GeneralQueries.listPrimaryUsersByPhoneNumber_legacy_forApp_Transaction(
                            this, sqlCon, appIdentifier, lm.phoneNumber);
                    for (AuthRecipeUserInfo u : usersWithPhone) {
                        if (u.isPrimaryUser && !u.getSupertokensUserId().equals(primaryUser.getSupertokensUserId())) {
                            for (String tenantId : allTenantIds) {
                                if (u.tenantIds.contains(tenantId)) {
                                    return io.supertokens.pluginInterface.authRecipe.CanLinkAccountsResult
                                            .notOkResult(u.getSupertokensUserId(),
                                                    "This user's phone number is already associated with another user ID");
                                }
                            }
                        }
                    }
                }

                if (lm.thirdParty != null) {
                    List<String> tpUserIds = ThirdPartyQueries.listPrimaryUserIdsByThirdPartyInfo_legacy_Transaction(
                            this, sqlCon, appIdentifier, lm.thirdParty.id, lm.thirdParty.userId);
                    for (String tpUserId : tpUserIds) {
                        // Exclude the primary user we're linking to AND the recipe user being linked
                        if (!tpUserId.equals(primaryUser.getSupertokensUserId())
                                && !tpUserId.equals(recipeUserId)) {
                            // Also check tenant overlap
                            AuthRecipeUserInfo tpUser = GeneralQueries.getPrimaryUserInfoForUserId_Transaction(
                                    this, sqlCon, appIdentifier, tpUserId);
                            if (tpUser != null && tpUser.isPrimaryUser) {
                                for (String tenantId : allTenantIds) {
                                    if (tpUser.tenantIds.contains(tenantId)) {
                                        return io.supertokens.pluginInterface.authRecipe.CanLinkAccountsResult
                                                .notOkResult(tpUserId,
                                                        "This user's third party login is already associated with another user ID");
                                    }
                                }
                            }
                        }
                    }
                }
            }

            return io.supertokens.pluginInterface.authRecipe.CanLinkAccountsResult.okResult();
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void addTenantIdToPrimaryUser_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                                     LockedUser primaryUser)
            throws AnotherPrimaryUserWithPhoneNumberAlreadyExistsException,
            AnotherPrimaryUserWithEmailAlreadyExistsException,
            AnotherPrimaryUserWithThirdPartyInfoAlreadyExistsException,
            StorageQueryException {
        MigrationMode mode = Config.getConfig(this).getMigrationMode();
        if (mode.writesToNewTables()) {
            AccountInfoQueries.addTenantIdToPrimaryUser_Transaction(this, con, tenantIdentifier, primaryUser);
        } else {
            // In LEGACY mode, check for email/phone/thirdparty conflicts with other primary users on this tenant
            try {
                Connection sqlCon = (Connection) con.getConnection();
                AppIdentifier appIdentifier = tenantIdentifier.toAppIdentifier();
                String primaryUserId = primaryUser.getPrimaryUserId() != null ? primaryUser.getPrimaryUserId() : primaryUser.getRecipeUserId();
                AuthRecipeUserInfo user = GeneralQueries.getPrimaryUserInfoForUserId_Transaction(this, sqlCon,
                        appIdentifier, primaryUserId);
                if (user != null && user.isPrimaryUser) {
                    lockLegacyAccountInfos_Transaction(sqlCon, appIdentifier, Arrays.asList(user.loginMethods));
                    for (LoginMethod lm : user.loginMethods) {
                        if (lm.email != null) {
                            AuthRecipeUserInfo[] usersWithEmail = GeneralQueries.listPrimaryUsersByEmail_legacy_forApp_Transaction(
                                    this, sqlCon, appIdentifier, lm.email);
                            for (AuthRecipeUserInfo u : usersWithEmail) {
                                if (u.isPrimaryUser && !u.getSupertokensUserId().equals(primaryUserId)
                                        && u.tenantIds.contains(tenantIdentifier.getTenantId())) {
                                    throw new AnotherPrimaryUserWithEmailAlreadyExistsException(u.getSupertokensUserId());
                                }
                            }
                        }
                        if (lm.phoneNumber != null) {
                            AuthRecipeUserInfo[] usersWithPhone = GeneralQueries.listPrimaryUsersByPhoneNumber_legacy_forApp_Transaction(
                                    this, sqlCon, appIdentifier, lm.phoneNumber);
                            for (AuthRecipeUserInfo u : usersWithPhone) {
                                if (u.isPrimaryUser && !u.getSupertokensUserId().equals(primaryUserId)
                                        && u.tenantIds.contains(tenantIdentifier.getTenantId())) {
                                    throw new AnotherPrimaryUserWithPhoneNumberAlreadyExistsException(u.getSupertokensUserId());
                                }
                            }
                        }
                        if (lm.thirdParty != null) {
                            List<String> tpUserIds = ThirdPartyQueries.listPrimaryUserIdsByThirdPartyInfo_legacy_Transaction(
                                    this, sqlCon, appIdentifier, lm.thirdParty.id, lm.thirdParty.userId);
                            for (String tpUserId : tpUserIds) {
                                if (!tpUserId.equals(primaryUserId)) {
                                    throw new AnotherPrimaryUserWithThirdPartyInfoAlreadyExistsException(tpUserId);
                                }
                            }
                        }
                    }
                }
            } catch (SQLException e) {
                throw new StorageQueryException(e);
            }
        }
    }

    @Override
    public void deleteAccountInfoReservations_Transaction(TransactionConnection con, AppIdentifier appIdentifier,
                                                          String userId) throws StorageQueryException {
        MigrationMode mode = Config.getConfig(this).getMigrationMode();
        if (mode.writesToNewTables()) {
            AccountInfoQueries.removeAccountInfoReservationsForDeletingUser_Transaction(this, con, appIdentifier, userId);
        }
    }

    @Override
    public void reservePrimaryUserAccountInfos_Transaction(TransactionConnection con, List<PrimaryUser> primaryUsers)
            throws StorageQueryException, StorageTransactionLogicException {
        MigrationMode mode = Config.getConfig(this).getMigrationMode();
        if (!mode.writesToNewTables()) {
            // In LEGACY mode, check for conflicts using old tables
            // First, check for intra-batch conflicts (two PrimaryUsers in the same batch
            // with the same account info on overlapping tenants)
            Map<String, Exception> intraBatchErrors = new HashMap<>();
            for (int i = 0; i < primaryUsers.size(); i++) {
                PrimaryUser pu1 = primaryUsers.get(i);
                for (int j = i + 1; j < primaryUsers.size(); j++) {
                    PrimaryUser pu2 = primaryUsers.get(j);
                    if (pu1.primaryUserId.equals(pu2.primaryUserId)) {
                        continue;
                    }
                    // Check if they share any tenant
                    boolean sharesTenant = false;
                    for (String t : pu1.tenantIds) {
                        if (pu2.tenantIds.contains(t)) {
                            sharesTenant = true;
                            break;
                        }
                    }
                    if (!sharesTenant) {
                        continue;
                    }
                    // Check if they share any account info
                    for (PrimaryUser.AccountInfo ai1 : pu1.accountInfos) {
                        for (PrimaryUser.AccountInfo ai2 : pu2.accountInfos) {
                            if (ai1.type == ai2.type && ai1.value.equals(ai2.value)) {
                                // pu2 conflicts with pu1 — mark pu2 as error
                                intraBatchErrors.put(pu2.primaryUserId,
                                        new AccountInfoAlreadyAssociatedWithAnotherPrimaryUserIdException(
                                                pu1.primaryUserId,
                                                "E027: there is a conflicting account info"));
                            }
                        }
                    }
                }
            }
            if (!intraBatchErrors.isEmpty()) {
                throw new StorageTransactionLogicException(
                        new BulkImportBatchInsertException("conflict", intraBatchErrors));
            }

            try {
                Connection sqlCon = (Connection) con.getConnection();
                for (PrimaryUser pu : primaryUsers) {
                    for (PrimaryUser.AccountInfo ai : pu.accountInfos) {
                        for (String tenantId : pu.tenantIds) {
                            if (ai.type == ACCOUNT_INFO_TYPE.EMAIL) {
                                AuthRecipeUserInfo[] users = GeneralQueries.listPrimaryUsersByEmail_legacy_forApp_Transaction(
                                        this, sqlCon, pu.appIdentifier, ai.value);
                                for (AuthRecipeUserInfo u : users) {
                                    if (u.isPrimaryUser && !u.getSupertokensUserId().equals(pu.primaryUserId)
                                            && u.tenantIds.contains(tenantId)) {
                                        throw new StorageTransactionLogicException(
                                                new BulkImportBatchInsertException("conflict",
                                                java.util.Map.of(pu.primaryUserId,
                                                    new AccountInfoAlreadyAssociatedWithAnotherPrimaryUserIdException(
                                                        u.getSupertokensUserId(),
                                                        "E027: there is a conflicting account info"))));
                                    }
                                }
                            } else if (ai.type == ACCOUNT_INFO_TYPE.PHONE_NUMBER) {
                                AuthRecipeUserInfo[] users = GeneralQueries.listPrimaryUsersByPhoneNumber_legacy_forApp_Transaction(
                                        this, sqlCon, pu.appIdentifier, ai.value);
                                for (AuthRecipeUserInfo u : users) {
                                    if (u.isPrimaryUser && !u.getSupertokensUserId().equals(pu.primaryUserId)
                                            && u.tenantIds.contains(tenantId)) {
                                        throw new StorageTransactionLogicException(
                                                new BulkImportBatchInsertException("conflict",
                                                java.util.Map.of(pu.primaryUserId,
                                                    new AccountInfoAlreadyAssociatedWithAnotherPrimaryUserIdException(
                                                        u.getSupertokensUserId(),
                                                        "E027: there is a conflicting account info"))));
                                    }
                                }
                            } else if (ai.type == ACCOUNT_INFO_TYPE.THIRD_PARTY) {
                                // Third party account info value is "thirdPartyId::thirdPartyUserId"
                                String[] parts = ai.value.split("::", 2);
                                if (parts.length == 2) {
                                    List<String> tpUserIds = ThirdPartyQueries.listPrimaryUserIdsByThirdPartyInfo_legacy_Transaction(
                                            this, sqlCon, pu.appIdentifier, parts[0], parts[1]);
                                    for (String tpUserId : tpUserIds) {
                                        if (!tpUserId.equals(pu.primaryUserId)) {
                                            AuthRecipeUserInfo tpUser = GeneralQueries.getPrimaryUserInfoForUserId_Transaction(
                                                    this, sqlCon, pu.appIdentifier, tpUserId);
                                            if (tpUser != null && tpUser.isPrimaryUser && tpUser.tenantIds.contains(tenantId)) {
                                                throw new StorageTransactionLogicException(
                                                        new BulkImportBatchInsertException("conflict",
                                                        java.util.Map.of(pu.primaryUserId,
                                                            new AccountInfoAlreadyAssociatedWithAnotherPrimaryUserIdException(
                                                                tpUserId,
                                                                "E027: there is a conflicting account info"))));
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            } catch (SQLException e) {
                throw new StorageQueryException(e);
            }
            return;
        }
        try {
            AccountInfoQueries.reservePrimaryUserAccountInfos_Transaction(this, con, primaryUsers);
        } catch (SQLException e) {
            if (e instanceof BatchUpdateException batchUpdateException) {
                Map<String, Exception> errorByPosition = new HashMap<>();
                SQLException nextException = batchUpdateException.getNextException();
                while (nextException != null) {
                    if (nextException instanceof PSQLException) {
                        PostgreSQLConfig config = Config.getConfig(this);
                        ServerErrorMessage serverMessage = ((PSQLException) nextException).getServerErrorMessage();

                        int position = getErroneousEntryPosition(batchUpdateException);
                        if (isPrimaryKeyError(serverMessage, config.getPrimaryUserTenantsTable())) {
                            // The batch operation flattens all primary users into a single batch where each
                            // PrimaryUser contributes (accountInfos.size() * tenantIds.size()) entries.
                            // When an error occurs, we need to map the flat batch position back to the specific
                            // PrimaryUser that caused the error. We do this by iterating through primaryUsers and
                            // subtracting each one's entry count from the position until we find the one where
                            // the position falls within its range (position < entries for that PrimaryUser).
                            PrimaryUser primaryUser = null;
                            for (var pu : primaryUsers) {
                                if (position < pu.accountInfos.size() * pu.tenantIds.size()) {
                                    primaryUser = pu;
                                    break;
                                }

                                position -= pu.accountInfos.size() * pu.tenantIds.size();
                            }
                            assert primaryUser != null;
                            errorByPosition.put(primaryUser.primaryUserId, new AccountInfoAlreadyAssociatedWithAnotherPrimaryUserIdException(primaryUser.primaryUserId, "E027: there is a conflicting account info"));
                        }
                    }
                    nextException = nextException.getNextException();
                }
                throw new StorageTransactionLogicException(new BulkImportBatchInsertException("account linking errors", errorByPosition));
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean checkIfUsesAccountLinking(AppIdentifier appIdentifier) throws StorageQueryException {
        try {
            return GeneralQueries.checkIfUsesAccountLinking(this, appIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int countUsersThatHaveMoreThanOneLoginMethodAndActiveSince(AppIdentifier appIdentifier, long sinceTime)
            throws StorageQueryException {
        try {
            return ActiveUsersQueries.countUsersActiveSinceAndHasMoreThanOneLoginMethod(this, appIdentifier, sinceTime);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int getUsersCountWithMoreThanOneLoginMethod(AppIdentifier appIdentifier) throws StorageQueryException {
        try {
            return GeneralQueries.getUsersCountWithMoreThanOneLoginMethod(this, appIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @TestOnly
    public Thread getMainThread() {
        return mainThread;
    }

    @Override
    public UserIdMapping getUserIdMapping_Transaction(TransactionConnection con, AppIdentifier appIdentifier,
                                                      String userId, boolean isSuperTokensUserId)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            if (isSuperTokensUserId) {
                return UserIdMappingQueries.getuseraIdMappingWithSuperTokensUserId_Transaction(this, sqlCon,
                        appIdentifier,
                        userId);
            }

            return UserIdMappingQueries.getUserIdMappingWithExternalUserId_Transaction(this, sqlCon, appIdentifier,
                    userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public UserIdMapping[] getUserIdMapping_Transaction(TransactionConnection con, AppIdentifier appIdentifier,
                                                        String userId) throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            return UserIdMappingQueries.getUserIdMappingWithEitherSuperTokensUserIdOrExternalUserId_Transaction(this,
                    sqlCon,
                    appIdentifier,
                    userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public List<UserIdMapping> getMultipleUserIdMapping_Transaction(TransactionConnection connection,
                                                            AppIdentifier appIdentifier, List<String> userIds,
                                                            boolean isSupertokensIds)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) connection.getConnection();
            List<UserIdMapping> result;
            if(isSupertokensIds){
                result = UserIdMappingQueries.getMultipleUserIdMappingWithSupertokensUserId_Transaction(this,
                        sqlCon, appIdentifier, userIds);
            } else {
                result = UserIdMappingQueries.getMultipleUserIdMappingWithExternalUserId_Transaction(this,
                        sqlCon, appIdentifier, userIds);
            }
            return result;
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void lockAppForUserIdMappingCreation_Transaction(TransactionConnection con, AppIdentifier appIdentifier)
            throws StorageQueryException {
        try {
            io.supertokens.storage.postgresql.queries.Utils.takeSharedAdvisoryLockBlocking(
                    (Connection) con.getConnection(),
                    UserIdMappingQueries.getUserIdMappingCreationLockKey(appIdentifier));
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void lockAppForDisablingUserIdMapping_Transaction(TransactionConnection con, AppIdentifier appIdentifier)
            throws StorageQueryException {
        try {
            io.supertokens.storage.postgresql.queries.Utils.takeAdvisoryLockBlocking(
                    (Connection) con.getConnection(),
                    UserIdMappingQueries.getUserIdMappingCreationLockKey(appIdentifier));
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean hasUserIdMappings_Transaction(TransactionConnection con, AppIdentifier appIdentifier)
            throws StorageQueryException {
        try {
            return UserIdMappingQueries.hasUserIdMappings_Transaction(this, (Connection) con.getConnection(),
                    appIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void createUserIdMapping_Transaction(TransactionConnection con, AppIdentifier appIdentifier,
                                                String superTokensUserId, String externalUserId,
                                                @org.jetbrains.annotations.Nullable String externalUserIdInfo)
            throws StorageQueryException, UnknownSuperTokensUserIdException, UserIdMappingAlreadyExistsException {
        try {
            UserIdMappingQueries.createUserIdMapping_Transaction(this, (Connection) con.getConnection(),
                    appIdentifier, superTokensUserId, externalUserId, externalUserIdInfo);
        } catch (SQLException e) {
            throw toCreateUserIdMappingException(e);
        }
    }

    @Override
    public void createBulkUserIdMapping_Transaction(TransactionConnection con, AppIdentifier appIdentifier,
                                                    Map<String, String> superTokensUserIdToExternalUserId)
            throws StorageQueryException {
        try {
            UserIdMappingQueries.createBulkUserIdMapping_Transaction(this, (Connection) con.getConnection(),
                    appIdentifier, superTokensUserIdToExternalUserId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int getUsersCountWithMoreThanOneLoginMethodOrTOTPEnabled(AppIdentifier appIdentifier)
            throws StorageQueryException {
        try {
            return GeneralQueries.getUsersCountWithMoreThanOneLoginMethodOrTOTPEnabled(this, appIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int countUsersThatHaveMoreThanOneLoginMethodOrTOTPEnabledAndActiveSince(AppIdentifier appIdentifier,
                                                                                   long sinceTime)
            throws StorageQueryException {
        try {
            return ActiveUsersQueries.countUsersThatHaveMoreThanOneLoginMethodOrTOTPEnabledAndActiveSince(this,
                    appIdentifier, sinceTime);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }


    @Override
    public boolean deleteOAuthClient(AppIdentifier appIdentifier, String clientId) throws StorageQueryException {
        try {
            return OAuthQueries.deleteOAuthClient(this, clientId, appIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }



    /**
     * Connections to {@code dbname}, except the cache invalidation LISTEN connections, which are not part of any
     * pool. See {@link #getDbCacheInvalidationListenerCount(String)} for those.
     */
    @TestOnly
    public int getDbActivityCount(String dbname) throws SQLException, StorageQueryException {
        String QUERY = "SELECT COUNT(*) as c FROM pg_stat_activity WHERE datname = ? AND application_name <> ?;";
        return execute(this, QUERY, pst -> {
            pst.setString(1, dbname);
            pst.setString(2, CacheInvalidationNotifications.LISTEN_APPLICATION_NAME);
        }, result -> {
            if (result.next()) {
                return result.getInt("c");
            }
            return -1;
        });
    }

    /** Cache invalidation LISTEN connections to {@code dbname}. */
    @TestOnly
    public int getDbCacheInvalidationListenerCount(String dbname) throws SQLException, StorageQueryException {
        String QUERY = "SELECT COUNT(*) as c FROM pg_stat_activity WHERE datname = ? AND application_name = ?;";
        return execute(this, QUERY, pst -> {
            pst.setString(1, dbname);
            pst.setString(2, CacheInvalidationNotifications.LISTEN_APPLICATION_NAME);
        }, result -> {
            if (result.next()) {
                return result.getInt("c");
            }
            return -1;
        });
    }

    @Override
    public void addBulkImportUsers(AppIdentifier appIdentifier, List<BulkImportUser> users)
            throws StorageQueryException,
            TenantOrAppNotFoundException {
        try {
            this.startTransaction(con -> {
                try {
                    BulkImportQueries.insertBulkImportUsers_Transaction(this, (Connection) con.getConnection(), appIdentifier, users);
                } catch (SQLException e) {
                    if (e instanceof BatchUpdateException batchUpdateException) {
                        SQLException nextException = batchUpdateException.getNextException();
                        if(nextException instanceof PSQLException){
                            ServerErrorMessage serverErrorMessage = ((PSQLException) nextException).getServerErrorMessage();
                            if (isPrimaryKeyError(serverErrorMessage, Config.getConfig(this).getBulkImportUsersTable())) {
                                throw new StorageTransactionLogicException(new io.supertokens.pluginInterface.bulkimport.exceptions.DuplicateUserIdException());
                            }
                            if (isForeignKeyConstraintError(serverErrorMessage, Config.getConfig(this).getBulkImportUsersTable(),
                                    "app_id")) {
                                throw new TenantOrAppNotFoundException(appIdentifier);
                            }
                        }

                    }
                }
                return null;
            });
        } catch (StorageTransactionLogicException e) {
            if(e.actualException instanceof StorageQueryException) {
                throw (StorageQueryException) e.actualException;
            } else {
                throw new StorageQueryException(e.actualException);
            }
        }

    }

    @Override
    public OAuthClient getOAuthClientById(AppIdentifier appIdentifier, String clientId)
            throws StorageQueryException, OAuthClientNotFoundException {
        try {
            OAuthClient client =  OAuthQueries.getOAuthClientById(this, clientId, appIdentifier);
            if (client == null) {
                throw new OAuthClientNotFoundException();
            }
            return client;
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void addOrUpdateOauthClient(AppIdentifier appIdentifier, String clientId, String clientSecret, boolean isClientCredentialsOnly, boolean enableRefreshTokenRotation)
            throws StorageQueryException, TenantOrAppNotFoundException {
        try {
            OAuthQueries.addOrUpdateOauthClient(this, appIdentifier, clientId, clientSecret, isClientCredentialsOnly, enableRefreshTokenRotation);
        } catch (SQLException e) {
            ServerErrorMessage errorMessage = ((PSQLException) e).getServerErrorMessage();
            PostgreSQLConfig config = Config.getConfig(this);

            if (isForeignKeyConstraintError(
                    errorMessage,
                    config.getOAuthClientsTable(),
                    "app_id")) {
                throw new TenantOrAppNotFoundException(appIdentifier);
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public List<BulkImportUser> getBulkImportUsers(AppIdentifier appIdentifier, @Nonnull Integer limit, @Nullable BULK_IMPORT_USER_STATUS status,
            @Nullable String bulkImportUserId, @Nullable Long createdAt) throws StorageQueryException {
        try {
            return BulkImportQueries.getBulkImportUsers(this, appIdentifier, limit, status, bulkImportUserId, createdAt);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public List<OAuthClient> getOAuthClients(AppIdentifier appIdentifier, List<String> clientIds) throws StorageQueryException {
        try {
            return OAuthQueries.getOAuthClients(this, appIdentifier, clientIds);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateBulkImportUserStatus_Transaction(AppIdentifier appIdentifier, TransactionConnection con, @Nonnull String bulkImportUserId, @Nonnull BULK_IMPORT_USER_STATUS status, @Nullable String errorMessage)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            BulkImportQueries.updateBulkImportUserStatus_Transaction(this, sqlCon, appIdentifier, bulkImportUserId, status, errorMessage);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateMultipleBulkImportUsersStatusToError_Transaction(AppIdentifier appIdentifier,
                                                                       TransactionConnection con,
                                                                       @NotNull Map<String, String> bulkImportUserIdToErrorMessage)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            BulkImportQueries.updateMultipleBulkImportUsersStatusToError_Transaction(this, sqlCon, appIdentifier,
                    bulkImportUserIdToErrorMessage);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean revokeOAuthTokenByGID(AppIdentifier appIdentifier, String gid) throws StorageQueryException {
        try {
            return OAuthQueries.deleteOAuthSessionByGID(this, appIdentifier, gid);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean revokeOAuthTokenByClientId(AppIdentifier appIdentifier, String clientId)
            throws StorageQueryException {
        try {
            return OAuthQueries.deleteOAuthSessionByClientId(this, appIdentifier, clientId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public List<String> deleteBulkImportUsers(AppIdentifier appIdentifier, @Nonnull String[] bulkImportUserIds) throws StorageQueryException {
        try {
            return BulkImportQueries.deleteBulkImportUsers(this, appIdentifier, bulkImportUserIds);
        } catch (SQLException e) {
            Logging.error(this, "Error deleting bulk import users", true, e);
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean revokeOAuthTokenByJTI(AppIdentifier appIdentifier, String gid, String jti)
            throws StorageQueryException {
        try {
            return OAuthQueries.deleteJTIFromOAuthSession(this, appIdentifier, gid, jti);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public List<BulkImportUser> getBulkImportUsersAndChangeStatusToProcessing_Transaction(
            AppIdentifier appIdentifier, @Nonnull Integer limit, TransactionConnection con)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return BulkImportQueries.getBulkImportUsersAndChangeStatusToProcessing(this, sqlCon, appIdentifier, limit);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteBulkImportUsers_Transaction(AppIdentifier appIdentifier, @Nonnull String[] bulkImportUserIds,
                                                  TransactionConnection con) throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            BulkImportQueries.deleteBulkImportUsers(this, sqlCon, appIdentifier, bulkImportUserIds);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }
    

    @Override
    public boolean revokeOAuthTokenBySessionHandle(AppIdentifier appIdentifier, String sessionHandle)
            throws StorageQueryException {
        try {
            return OAuthQueries.deleteOAuthSessionBySessionHandle(this, appIdentifier, sessionHandle);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public long getBulkImportUsersCount(AppIdentifier appIdentifier, @Nullable BULK_IMPORT_USER_STATUS status) throws StorageQueryException {
        try {
            return BulkImportQueries.getBulkImportUsersCount(this, appIdentifier, status);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void addOAuthM2MTokenForStats(AppIdentifier appIdentifier, String clientId, long iat, long exp)
            throws StorageQueryException, OAuthClientNotFoundException {
        // The rollup stats table carries no client_id foreign key (client_id is not part of either
        // stat), so there is no longer an OAuthClientNotFoundException to translate here. The throws
        // clause is retained to keep the OAuthStorage signature unchanged.
        try {
            OAuthQueries.addOAuthM2MTokenForStats(this, appIdentifier, clientId, iat, exp);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteExpiredOAuthM2MTokens(long exp) throws StorageQueryException {
        try {
            OAuthQueries.deleteExpiredOAuthM2MTokens(this, exp);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void addOAuthLogoutChallenge(AppIdentifier appIdentifier, String challenge, String clientId,
                                        String postLogoutRedirectionUri, String sessionHandle, String state, long timeCreated)
            throws StorageQueryException, DuplicateOAuthLogoutChallengeException, OAuthClientNotFoundException {
        try {
            OAuthQueries.addOAuthLogoutChallenge(this, appIdentifier, challenge, clientId, postLogoutRedirectionUri, sessionHandle, state, timeCreated);
        } catch (SQLException e) {
            ServerErrorMessage errorMessage = ((PSQLException) e).getServerErrorMessage();
            PostgreSQLConfig config = Config.getConfig(this);

            if (isPrimaryKeyError(errorMessage, config.getOAuthLogoutChallengesTable())) {
                throw new DuplicateOAuthLogoutChallengeException();
            } else if (isForeignKeyConstraintError(
                    errorMessage,
                    config.getOAuthLogoutChallengesTable(),
                    "client_id")) {
                throw new OAuthClientNotFoundException();
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public OAuthLogoutChallenge getOAuthLogoutChallenge(AppIdentifier appIdentifier, String challenge) throws StorageQueryException {
        try {
            return OAuthQueries.getOAuthLogoutChallenge(this, appIdentifier, challenge);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteOAuthLogoutChallenge(AppIdentifier appIdentifier, String challenge) throws StorageQueryException {
        try {
            OAuthQueries.deleteOAuthLogoutChallenge(this, appIdentifier, challenge);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteOAuthLogoutChallengesBefore(long time) throws StorageQueryException {
        try {
            OAuthQueries.deleteOAuthLogoutChallengesBefore(this, time);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void createOrUpdateOAuthSession(AppIdentifier appIdentifier, String gid, String clientId,
                                           String externalRefreshToken, String internalRefreshToken,
                                           String sessionHandle, String jti, long exp)
            throws StorageQueryException, OAuthClientNotFoundException {
        try {
            OAuthQueries.createOrUpdateOAuthSession(this, appIdentifier, gid, clientId, externalRefreshToken,
                    internalRefreshToken, sessionHandle, jti, exp);
        } catch (SQLException e) {
            ServerErrorMessage errorMessage = ((PSQLException) e).getServerErrorMessage();
            PostgreSQLConfig config = Config.getConfig(this);

            if (isForeignKeyConstraintError(
                    errorMessage,
                    config.getOAuthSessionsTable(),
                    "client_id")) {
                throw new OAuthClientNotFoundException();
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public String getRefreshTokenMapping(AppIdentifier appIdentifier, String externalRefreshToken)
            throws StorageQueryException {
        try {
            return OAuthQueries.getRefreshTokenMapping(this, appIdentifier, externalRefreshToken);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public String getRefreshTokenMappingForUpdate_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                              String externalRefreshToken)
            throws StorageQueryException {
        try {
            return OAuthQueries.getRefreshTokenMappingForUpdate(this, (Connection) con.getConnection(),
                    appIdentifier, externalRefreshToken);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void createOrUpdateOAuthSession_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                       String gid, String clientId, String externalRefreshToken,
                                                       String internalRefreshToken, String sessionHandle,
                                                       String jti, long exp)
            throws StorageQueryException, OAuthClientNotFoundException {
        try {
            OAuthQueries.createOrUpdateOAuthSession(this, (Connection) con.getConnection(), appIdentifier, gid,
                    clientId, externalRefreshToken, internalRefreshToken, sessionHandle, jti, exp);
        } catch (SQLException e) {
            ServerErrorMessage errorMessage = ((PSQLException) e).getServerErrorMessage();
            PostgreSQLConfig config = Config.getConfig(this);

            if (isForeignKeyConstraintError(
                    errorMessage,
                    config.getOAuthSessionsTable(),
                    "client_id")) {
                throw new OAuthClientNotFoundException();
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void addOAuthM2MTokenForStats_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                     String clientId, long iat, long exp)
            throws StorageQueryException, OAuthClientNotFoundException {
        // As in addOAuthM2MTokenForStats: the stats table has no client_id foreign key, so this never throws
        // OAuthClientNotFoundException.
        try {
            OAuthQueries.addOAuthM2MTokenForStats(this, (Connection) con.getConnection(), appIdentifier, clientId,
                    iat, exp);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateOAuthSessionInternal_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                       String gid, String newInternalRefreshToken,
                                                       String sessionHandle, String jti, long exp)
            throws StorageQueryException {
        try {
            OAuthQueries.updateOAuthSessionInternal(this, (Connection) con.getConnection(),
                    appIdentifier, gid, newInternalRefreshToken, sessionHandle, jti, exp);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteExpiredOAuthSessions(long exp) throws StorageQueryException {
        try {
            OAuthQueries.deleteExpiredOAuthSessions(this, exp);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int countTotalNumberOfOAuthClients(AppIdentifier appIdentifier) throws StorageQueryException {
        try {
            return OAuthQueries.countTotalNumberOfClients(this, appIdentifier, false);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int countTotalNumberOfClientCredentialsOnlyOAuthClients(AppIdentifier appIdentifier)
            throws StorageQueryException {
        try {
            return OAuthQueries.countTotalNumberOfClients(this, appIdentifier, true);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int countTotalNumberOfOAuthM2MTokensCreatedSince(AppIdentifier appIdentifier, long since)
            throws StorageQueryException {
        try {
            return OAuthQueries.countTotalNumberOfOAuthM2MTokensCreatedSince(this, appIdentifier, since);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int countTotalNumberOfOAuthM2MTokensAlive(AppIdentifier appIdentifier) throws StorageQueryException {
        try {
            return OAuthQueries.countTotalNumberOfOAuthM2MTokensAlive(this, appIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean isOAuthTokenRevokedByGID(AppIdentifier appIdentifier, String gid) throws StorageQueryException {
        try {
            return !OAuthQueries.isOAuthSessionExistsByGID(this, appIdentifier, gid);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public OAuthClient getOAuthClientById_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                      String clientId)
            throws StorageQueryException, OAuthClientNotFoundException {
        try {
            OAuthClient client = OAuthQueries.getOAuthClientById(this, (Connection) con.getConnection(), clientId,
                    appIdentifier);
            if (client == null) {
                throw new OAuthClientNotFoundException();
            }
            return client;
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean isOAuthTokenRevokedByGID_Transaction(AppIdentifier appIdentifier, TransactionConnection con,
                                                        String gid) throws StorageQueryException {
        try {
            return !OAuthQueries.isOAuthSessionExistsByGID(this, (Connection) con.getConnection(), appIdentifier, gid);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean isOAuthTokenRevokedByJTI(AppIdentifier appIdentifier, String gid, String jti)
            throws StorageQueryException {
        try {
            return !OAuthQueries.isOAuthSessionExistsByJTI(this, appIdentifier, gid, jti);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public WebAuthNStoredCredential saveCredentials(TenantIdentifier tenantIdentifier, WebAuthNStoredCredential credential)
            throws StorageQueryException,
            io.supertokens.pluginInterface.webauthn.exceptions.DuplicateCredentialException,
            TenantOrAppNotFoundException, UnknownUserIdException {
        try {
            return WebAuthNQueries.saveCredential(this, tenantIdentifier, credential);
        } catch (SQLException e) {
            ServerErrorMessage errorMessage = ((PSQLException) e).getServerErrorMessage();
            PostgreSQLConfig config = Config.getConfig(this);

            if (isPrimaryKeyError(errorMessage, config.getWebAuthNCredentialsTable())) {
                throw new io.supertokens.pluginInterface.webauthn.exceptions.DuplicateCredentialException();
            } else if (isForeignKeyConstraintError(
                    errorMessage,
                    config.getWebAuthNCredentialsTable(),
                    "user_id")) {
                throw new UnknownUserIdException();
            } else if (isForeignKeyConstraintError(
                    errorMessage,
                    config.getAppsTable(),
                    "app_id")) {
                throw new TenantOrAppNotFoundException(tenantIdentifier.toAppIdentifier());
            } else if (isForeignKeyConstraintError(
                    errorMessage,
                    config.getTenantsTable(),
                    "tenant_id")) {
                throw new TenantOrAppNotFoundException(tenantIdentifier);
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public WebAuthNOptions saveGeneratedOptions(TenantIdentifier tenantIdentifier, WebAuthNOptions optionsToSave)
            throws StorageQueryException, DuplicateOptionsIdException, TenantOrAppNotFoundException {
        try {
            return WebAuthNQueries.saveOptions(this, tenantIdentifier, optionsToSave);
        } catch (SQLException e) {
            ServerErrorMessage errorMessage = ((PSQLException) e).getServerErrorMessage();
            PostgreSQLConfig config = Config.getConfig(this);

            if (isPrimaryKeyError(errorMessage, config.getWebAuthNGeneratedOptionsTable())) {
                throw new DuplicateOptionsIdException();
            } else if (isForeignKeyConstraintError(
                    errorMessage,
                    config.getAppsTable(),
                    "app_id")) {
                throw new TenantOrAppNotFoundException(tenantIdentifier.toAppIdentifier());
            } else if (isForeignKeyConstraintError(
                    errorMessage,
                    config.getTenantsTable(),
                    "tenant_id")) {
                throw new TenantOrAppNotFoundException(tenantIdentifier);
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public WebAuthNOptions loadOptionsById(TenantIdentifier tenantIdentifier, String optionsId)
            throws StorageQueryException {
        try {
            return WebAuthNQueries.loadOptionsById(this, tenantIdentifier, optionsId);
        } catch (SQLException e){
            throw new StorageQueryException(e);
        }
    }

    @Override
    public WebAuthNStoredCredential loadCredentialByIdForUser(TenantIdentifier tenantIdentifier, String credentialId, String recipeUserId)
            throws StorageQueryException {
        try {
            return WebAuthNQueries.loadCredentialByIdForUser(this, tenantIdentifier, credentialId, recipeUserId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }


    @Override
    public WebAuthNOptions loadOptionsById_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                                       String optionsId) throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            return WebAuthNQueries.loadOptionsById_Transaction(this, sqlCon, tenantIdentifier, optionsId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public WebAuthNStoredCredential loadCredentialById_Transaction(TenantIdentifier tenantIdentifier,
                                                                   TransactionConnection con, String rpId, String credentialId)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            return WebAuthNQueries.loadCredentialById_Transaction(this, sqlCon, tenantIdentifier, rpId, credentialId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public WebAuthNStoredCredential loadCredentialByIdInApp_Transaction(TenantIdentifier tenantIdentifier,
                                                                        TransactionConnection con, String credentialId)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            return WebAuthNQueries.loadCredentialByIdInApp_Transaction(this, sqlCon, tenantIdentifier, credentialId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo signUpWithCredentialsRegister_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                                                        String userId, String email, String relyingPartyId, WebAuthNStoredCredential credential)
            throws StorageQueryException, io.supertokens.pluginInterface.webauthn.exceptions.DuplicateUserIdException, TenantOrAppNotFoundException,
            DuplicateEmailException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return WebAuthNQueries.signUpWithCredentialRegister_Transaction(this, sqlCon, tenantIdentifier, userId, email, relyingPartyId, credential);
        } catch (StorageTransactionLogicException stle) {
            if (stle.actualException instanceof SQLException) {
                ServerErrorMessage errorMessage = ((PSQLException) stle.actualException).getServerErrorMessage();
                PostgreSQLConfig config = Config.getConfig(this);

                if (isUniqueConstraintError(errorMessage, config.getWebAuthNUserToTenantTable(),"email")) {
                    Logging.error(this, errorMessage.getMessage(), true);
                    Logging.error(this, email, true);
                    throw new DuplicateEmailException();
                } else if (isPrimaryKeyError(errorMessage, config.getRecipeUserTenantsTable())) {
                    throw new DuplicateEmailException();
                } else if (isPrimaryKeyError(errorMessage, config.getWebAuthNUsersTable())
                        || isPrimaryKeyError(errorMessage, config.getUsersTable())
                        || isPrimaryKeyError(errorMessage, config.getWebAuthNUserToTenantTable())
                        || isPrimaryKeyError(errorMessage, config.getAppIdToUserIdTable())) {
                    throw new io.supertokens.pluginInterface.webauthn.exceptions.DuplicateUserIdException();
                } else if (isForeignKeyConstraintError(
                        errorMessage,
                        config.getAppsTable(),
                        "app_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier.toAppIdentifier());
                } else if (isForeignKeyConstraintError(
                        errorMessage,
                        config.getTenantsTable(),
                        "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);
                }
            }

            throw new StorageQueryException(stle.actualException);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo signUp_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                                 String userId, String email, String relyingPartyId)
            throws StorageQueryException, TenantOrAppNotFoundException, DuplicateEmailException,
            io.supertokens.pluginInterface.webauthn.exceptions.DuplicateUserIdException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return WebAuthNQueries.signUp_Transaction(this, sqlCon, tenantIdentifier, userId, email, relyingPartyId);
        } catch (StorageTransactionLogicException stle) {
            if (stle.actualException instanceof SQLException) {
                ServerErrorMessage errorMessage = ((PSQLException) stle.actualException).getServerErrorMessage();
                PostgreSQLConfig config = Config.getConfig(this);

                if (isUniqueConstraintError(errorMessage, config.getWebAuthNUserToTenantTable(),"email")) {
                    throw new DuplicateEmailException();
                } else if (isPrimaryKeyError(errorMessage, config.getRecipeUserTenantsTable())) {
                    throw new DuplicateEmailException();
                } else if (isPrimaryKeyError(errorMessage, config.getWebAuthNUsersTable())
                        || isPrimaryKeyError(errorMessage, config.getUsersTable())
                        || isPrimaryKeyError(errorMessage, config.getWebAuthNUserToTenantTable())
                        || isPrimaryKeyError(errorMessage, config.getAppIdToUserIdTable())) {
                    throw new io.supertokens.pluginInterface.webauthn.exceptions.DuplicateUserIdException();
                } else if (isForeignKeyConstraintError(
                        errorMessage,
                        config.getAppsTable(),
                        "app_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier.toAppIdentifier());
                } else if (isForeignKeyConstraintError(
                        errorMessage,
                        config.getTenantsTable(),
                        "tenant_id")) {
                    throw new TenantOrAppNotFoundException(tenantIdentifier);
                }
            }

            throw new StorageQueryException(stle.actualException);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AuthRecipeUserInfo getUserInfoByCredentialId_Transaction(TenantIdentifier tenantIdentifier,
                                                                    TransactionConnection con, String credentialId)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            return WebAuthNQueries.getUserInfoByCredentialId_Transaction(this, sqlCon, tenantIdentifier, credentialId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateCounter_Transaction(TenantIdentifier tenantIdentifier,
                                          TransactionConnection con, String rpId, String credentialId,
                                          long counter) throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            WebAuthNQueries.updateCounter_Transaction(this, sqlCon, tenantIdentifier, rpId, credentialId, counter);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void removeOptions_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con,
                                          String optionsId) throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            WebAuthNQueries.removeOptions_Transaction(this, sqlCon, tenantIdentifier, optionsId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void addRecoverAccountToken(TenantIdentifier tenantIdentifier, AccountRecoveryTokenInfo accountRecoveryTokenInfo)
            throws DuplicateRecoverAccountTokenException, StorageQueryException {
        try {
            WebAuthNQueries.addRecoverAccountToken(this, tenantIdentifier, accountRecoveryTokenInfo);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void removeCredential(TenantIdentifier tenantIdentifier, String userId, String credentialId)
            throws StorageQueryException, WebauthNCredentialNotExistsException {
        try {
            int rowsUpdated = WebAuthNQueries.removeCredential(this, tenantIdentifier, userId, credentialId);
            if(rowsUpdated < 1) {
                throw new WebauthNCredentialNotExistsException();
            }
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void removeOptions(TenantIdentifier tenantIdentifier, String optionsId)
            throws StorageQueryException, WebauthNOptionsNotExistsException {
        try {
            int rowsUpdated = WebAuthNQueries.removeOptions(this, tenantIdentifier, optionsId);
            if(rowsUpdated < 1) {
                throw new WebauthNOptionsNotExistsException();
            }
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public List<WebAuthNStoredCredential> listCredentialsForUser(TenantIdentifier tenantIdentifier, String userId)
            throws StorageQueryException {
        try {
            return WebAuthNQueries.listCredentials(this, tenantIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateUserEmail(TenantIdentifier tenantIdentifier, String userId, String newEmail)
            throws StorageQueryException, UnknownUserIdException,
            DuplicateEmailException {
        try {
            WebAuthNQueries.updateUserEmail(this, tenantIdentifier, userId, newEmail);
        } catch (StorageQueryException e) {
            if (e.getCause() instanceof SQLException){
                ServerErrorMessage errorMessage = ((PSQLException) e.getCause()).getServerErrorMessage();
                PostgreSQLConfig config = Config.getConfig(this);

                if (isUniqueConstraintError(errorMessage, config.getWebAuthNUserToTenantTable(),
                        "email")) {
                    throw new DuplicateEmailException();
                } else if (isForeignKeyConstraintError(errorMessage,config.getWebAuthNUserToTenantTable(),"user_id")) {
                    throw new UnknownUserIdException();
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void updateUserEmail_Transaction(TenantIdentifier tenantIdentifier, TransactionConnection con, String userId,
                                            String newEmail)
            throws StorageQueryException, UnknownUserIdException,
            DuplicateEmailException, EmailChangeNotAllowedException, UnknownUserIdException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            MigrationMode mode = Config.getConfig(this).getMigrationMode();
            // Acquire lock to get LockedUser for the new API
            LockedUser lockedUser = UserLockingQueries.lockUser(this, sqlCon, tenantIdentifier.toAppIdentifier(), userId);
            if (mode.writesToNewTables()) {
                AccountInfoQueries.updateAccountInfo_Transaction(this, sqlCon, tenantIdentifier.toAppIdentifier(), lockedUser, ACCOUNT_INFO_TYPE.EMAIL, newEmail);
            } else {
                // Legacy email conflict check
                checkLegacyEmailConflict(sqlCon, tenantIdentifier.toAppIdentifier(), userId, newEmail);
            }
            WebAuthNQueries.updateUserEmail_Transaction(this, sqlCon, tenantIdentifier, userId, newEmail);
        } catch (StorageQueryException e) {
            if (e.getCause() instanceof SQLException){
                ServerErrorMessage errorMessage = ((PSQLException) e.getCause()).getServerErrorMessage();
                PostgreSQLConfig config = Config.getConfig(this);

                if (isUniqueConstraintError(errorMessage, config.getWebAuthNUserToTenantTable(),
                        "email")) {
                    throw new DuplicateEmailException();
                } else if (isForeignKeyConstraintError(errorMessage,config.getWebAuthNUserToTenantTable(),"user_id")) {
                    throw new UnknownUserIdException();
                }
            }
            throw new StorageQueryException(e);
        } catch (PhoneNumberChangeNotAllowedException | DuplicatePhoneNumberException | DuplicateThirdPartyUserException e) {
            throw new IllegalStateException("should never happen");
        } catch (UserNotFoundForLockingException e) {
            throw new UnknownUserIdException();
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public AccountRecoveryTokenInfo getAccountRecoveryTokenInfoByToken_Transaction(TenantIdentifier tenantIdentifier,
                                                                                   TransactionConnection con,
                                                                                   String token)
            throws StorageQueryException {

        Connection sqlCon = (Connection) con.getConnection();
        try {
            return WebAuthNQueries.getAccountRecoveryTokenInfoByToken_Transaction(this, tenantIdentifier, sqlCon, token);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteAccountRecoveryTokenByEmail_Transaction(TenantIdentifier tenantIdentifier,
                                                              TransactionConnection con, String email)
            throws StorageQueryException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            WebAuthNQueries.deleteAccountRecoveryTokenByEmail_Transaction(this, sqlCon, tenantIdentifier, email);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteExpiredAccountRecoveryTokens() throws StorageQueryException {
        try {
            WebAuthNQueries.deleteExpiredAccountRecoveryTokens(this);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void deleteExpiredGeneratedOptions() throws StorageQueryException {
        try {
            WebAuthNQueries.deleteExpiredGeneratedOptions(this);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public SAMLClient createOrUpdateSAMLClient(TenantIdentifier tenantIdentifier, SAMLClient samlClient)
            throws StorageQueryException, io.supertokens.pluginInterface.saml.exception.DuplicateEntityIdException {
        try {
            return SAMLQueries.createOrUpdateSAMLClient(this, tenantIdentifier, samlClient.clientId, samlClient.clientSecret,
                    samlClient.ssoLoginURL, samlClient.redirectURIs.toString(), samlClient.defaultRedirectURI,
                    samlClient.idpEntityId, samlClient.idpSigningCertificate,
                    samlClient.allowIDPInitiatedLogin, samlClient.enableRequestSigning,
                    samlClient.acsURLs == null ? null : samlClient.acsURLs.toString(),
                    samlClient.attributeMapping == null ? null : samlClient.attributeMapping.toString());
        } catch (SQLException e) {
            if (e instanceof PSQLException) {
                PostgreSQLConfig config = Config.getConfig(this);
                ServerErrorMessage serverMessage = ((PSQLException) e).getServerErrorMessage();

                if (isUniqueConstraintError(serverMessage, config.getSAMLClientsTable(), "idp_entity_id")) {
                    throw new io.supertokens.pluginInterface.saml.exception.DuplicateEntityIdException();
                }
            }
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean removeSAMLClient(TenantIdentifier tenantIdentifier, String clientId) throws StorageQueryException {
        try {
            return SAMLQueries.removeSAMLClient(this, tenantIdentifier, clientId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public SAMLClient getSAMLClient(TenantIdentifier tenantIdentifier, String clientId) throws StorageQueryException {
        try {
            return SAMLQueries.getSAMLClient(this, tenantIdentifier, clientId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public SAMLClient getSAMLClientByIDPEntityId(TenantIdentifier tenantIdentifier, String idpEntityId) throws StorageQueryException {
        try {
            return SAMLQueries.getSAMLClientByIDPEntityId(this, tenantIdentifier, idpEntityId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public List<SAMLClient> getSAMLClients(TenantIdentifier tenantIdentifier) throws StorageQueryException {
        try {
            return SAMLQueries.getSAMLClients(this, tenantIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void saveRelayStateInfo(TenantIdentifier tenantIdentifier, SAMLRelayStateInfo relayStateInfo, long relayStateValidity) throws StorageQueryException {
        try {
            SAMLQueries.saveRelayStateInfo(this, tenantIdentifier, relayStateInfo.relayState, relayStateInfo.clientId, relayStateInfo.state, relayStateInfo.redirectURI, relayStateInfo.inResponseTo, relayStateInfo.acsURL, relayStateValidity);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public SAMLRelayStateInfo getRelayStateInfoAndRemove(TenantIdentifier tenantIdentifier, String relayState) throws StorageQueryException {
        try {
            return SAMLQueries.getRelayStateInfoAndRemove(this, tenantIdentifier, relayState);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean markSAMLAssertionConsumed(TenantIdentifier tenantIdentifier, String assertionId, long expiresAt) throws StorageQueryException {
        try {
            return SAMLQueries.markSAMLAssertionConsumed(this, tenantIdentifier, assertionId, expiresAt);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void saveSAMLClaims(TenantIdentifier tenantIdentifier, String clientId, String code, JsonObject claims, long claimsValidity) throws StorageQueryException {
        try {
            SAMLQueries.saveSAMLClaims(this, tenantIdentifier, clientId, code, claims.toString(), claimsValidity);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public SAMLClaimsInfo getSAMLClaimsAndRemoveCode(TenantIdentifier tenantIdentifier, String code) throws StorageQueryException {
        try {
            return SAMLQueries.getSAMLClaimsAndRemoveCode(this, tenantIdentifier, code);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void removeExpiredSAMLCodesAndRelayStates() throws StorageQueryException {
        try {
            SAMLQueries.removeExpiredSAMLCodesAndRelayStates(this);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int countSAMLClients(TenantIdentifier tenantIdentifier) throws StorageQueryException {
        try {
            return SAMLQueries.countSAMLClients(this, tenantIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    // UserLockingStorage implementation

    @Override
    @Nonnull
    public LockedUser lockUser(AppIdentifier appIdentifier, TransactionConnection con, String userId)
            throws StorageQueryException, UserNotFoundForLockingException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return UserLockingQueries.lockUser(this, sqlCon, appIdentifier, userId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    @Nonnull
    public List<LockedUser> lockUsers(AppIdentifier appIdentifier, TransactionConnection con, List<String> userIds)
            throws StorageQueryException, UserNotFoundForLockingException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return UserLockingQueries.lockUsers(this, sqlCon, appIdentifier, userIds);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    @Nonnull
    public LockedUserPair lockUsersForLinking(AppIdentifier appIdentifier, TransactionConnection con,
                                               String recipeUserId, String primaryUserId)
            throws StorageQueryException, UserNotFoundForLockingException {
        Connection sqlCon = (Connection) con.getConnection();
        try {
            return UserLockingQueries.lockUsersForLinking(this, sqlCon, appIdentifier, recipeUserId, primaryUserId);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    // AccountInfoStorage implementation

    @Override
    public boolean reserveAccountInfoForLinking_Transaction(
            AppIdentifier appIdentifier,
            TransactionConnection con,
            LockedUser recipeUser,
            LockedUser primaryUser)
            throws StorageQueryException, UnknownUserIdException,
            InputUserIdIsNotAPrimaryUserException,
            CannotLinkSinceRecipeUserIdAlreadyLinkedWithAnotherPrimaryUserIdException,
            AccountInfoAlreadyAssociatedWithAnotherPrimaryUserIdException {
        MigrationMode mode = Config.getConfig(this).getMigrationMode();
        if (!mode.writesToNewTables()) {
            return true;
        }
        Connection sqlCon = (Connection) con.getConnection();
        return AccountInfoQueries.reserveAccountInfoForLinking_Transaction(
                this, sqlCon, appIdentifier, recipeUser, primaryUser);
    }

    @Override
    public void updateAccountInfo_Transaction(
            AppIdentifier appIdentifier,
            TransactionConnection con,
            LockedUser user,
            ACCOUNT_INFO_TYPE accountInfoType,
            String newAccountInfoValue)
            throws StorageQueryException, UnknownUserIdException,
            EmailChangeNotAllowedException, PhoneNumberChangeNotAllowedException,
            DuplicateEmailException, DuplicatePhoneNumberException, DuplicateThirdPartyUserException {
        MigrationMode mode = Config.getConfig(this).getMigrationMode();
        if (!mode.writesToNewTables()) {
            return;
        }
        Connection sqlCon = (Connection) con.getConnection();
        AccountInfoQueries.updateAccountInfo_Transaction(
                this, sqlCon, appIdentifier, user, accountInfoType, newAccountInfoValue);
    }

    @Override
    public boolean addPrimaryUserAccountInfo_Transaction(
            AppIdentifier appIdentifier,
            TransactionConnection con,
            LockedUser primaryUser)
            throws StorageQueryException, UnknownUserIdException,
            AccountInfoAlreadyAssociatedWithAnotherPrimaryUserIdException,
            CannotBecomePrimarySinceRecipeUserIdAlreadyLinkedWithPrimaryUserIdException {
        MigrationMode mode = Config.getConfig(this).getMigrationMode();
        if (!mode.writesToNewTables()) {
            return true;
        }
        Connection sqlCon = (Connection) con.getConnection();
        return AccountInfoQueries.addPrimaryUserAccountInfo_Transaction(
                this, sqlCon, appIdentifier, primaryUser);
    }

    @Override
    public void removeAccountInfoReservationForPrimaryUserForUnlinking_Transaction(
            AppIdentifier appIdentifier,
            TransactionConnection con,
            LockedUser recipeUser)
            throws StorageQueryException {
        MigrationMode mode = Config.getConfig(this).getMigrationMode();
        if (!mode.writesToNewTables()) {
            return;
        }
        Connection sqlCon = (Connection) con.getConnection();
        AccountInfoQueries.removeAccountInfoReservationForPrimaryUserForUnlinking_Transaction(
                this, sqlCon, appIdentifier, recipeUser);
    }

    @Override
    public boolean addTenantIdToRecipeUser_Transaction(
            TenantIdentifier tenantIdentifier,
            TransactionConnection con,
            LockedUser user)
            throws StorageQueryException, DuplicateEmailException,
            DuplicateThirdPartyUserException, DuplicatePhoneNumberException {
        MigrationMode mode = Config.getConfig(this).getMigrationMode();
        if (!mode.writesToNewTables()) {
            return false;
        }
        Connection sqlCon = (Connection) con.getConnection();
        return AccountInfoQueries.addTenantIdToRecipeUser_Transaction(
                this, sqlCon, tenantIdentifier, user);
    }

    // MigrationBackfillStorage implementation

    @Override
    public MigrationMode getMigrationMode() {
        return Config.getConfig(this).getMigrationMode();
    }

    @Override
    public int getBackfillPendingUsersCount(AppIdentifier appIdentifier) throws StorageQueryException {
        try {
            return MigrationBackfillQueries.getBackfillPendingUsersCount(this, appIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public int backfillUsersBatch(AppIdentifier appIdentifier, int batchSize) throws StorageQueryException {
        try {
            return this.startTransaction(con -> {
                Connection sqlCon = (Connection) con.getConnection();
                try {
                    return MigrationBackfillQueries.backfillUsersBatch(this, sqlCon, appIdentifier, batchSize);
                } catch (SQLException e) {
                    throw new StorageTransactionLogicException(e);
                }
            });
        } catch (StorageTransactionLogicException e) {
            throw new StorageQueryException(e.actualException);
        }
    }

    @Override
    public int verifyBackfillCompleteness(AppIdentifier appIdentifier) throws StorageQueryException {
        try {
            return MigrationBackfillQueries.verifyBackfillCompleteness(this, appIdentifier);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    // ActivityLogSQLStorage implementation

    @Override
    public void createActivityLogEntry(TenantIdentifier tenantIdentifier, AuditLogEvent event)
            throws StorageQueryException {
        try {
            ActivityLogQueries.createActivityLogEntry(this, tenantIdentifier, event);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void createActivityLogEntry_Transaction(TransactionConnection con, TenantIdentifier tenantIdentifier,
                                                   AuditLogEvent event) throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            ActivityLogQueries.createActivityLogEntry_Transaction(sqlCon, this, tenantIdentifier, event);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean hasUnfoldedActivitySince(long sinceMillis) throws StorageQueryException {
        try {
            return ActivityLogQueries.hasUnfoldedActivitySince(this, sinceMillis);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public void maintainActivityLogPartitions(int retentionDays) throws StorageQueryException {
        try {
            ActivityLogQueries.maintainPartitions(this, retentionDays);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public List<AuditLogEvent> getActivityLogEntriesForApp(AppIdentifier appIdentifier, Set<String> eventTypes,
                                                           long fromExclusiveMillis, long toInclusiveMillis, int limit)
            throws StorageQueryException {
        try {
            return ActivityLogQueries.getActivityLogEntriesForApp(this, appIdentifier, eventTypes,
                    fromExclusiveMillis, toInclusiveMillis, limit);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }

    @Override
    public boolean rollupLastActiveFromActivityLog_Transaction(TransactionConnection con, long windowStartMillis)
            throws StorageQueryException {
        return rollupLastActiveFromActivityLog_Transaction(con, windowStartMillis, Long.MAX_VALUE);
    }

    @Override
    public boolean rollupLastActiveFromActivityLog_Transaction(TransactionConnection con, long windowStartMillis,
                                                               long windowEndMillis)
            throws StorageQueryException {
        try {
            Connection sqlCon = (Connection) con.getConnection();
            return ActiveUsersQueries.rollupLastActiveFromActivityLog_Transaction(this, sqlCon, windowStartMillis,
                    windowEndMillis);
        } catch (SQLException e) {
            throw new StorageQueryException(e);
        }
    }
}
