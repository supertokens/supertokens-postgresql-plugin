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

package io.supertokens.storage.postgresql;

import io.supertokens.pluginInterface.cacheInvalidation.CacheInvalidationListener;
import io.supertokens.pluginInterface.cacheInvalidation.CacheInvalidationSubscription;
import io.supertokens.storage.postgresql.config.Config;
import io.supertokens.storage.postgresql.config.PostgreSQLConfig;
import io.supertokens.storage.postgresql.output.Logging;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

/**
 * Cache invalidation messages between core instances that share a database, over PostgreSQL LISTEN/NOTIFY.
 *
 * <p>A message is a NOTIFY sent in the writing transaction, so PostgreSQL delivers it only after that transaction
 * commits. Each subscription keeps one dedicated connection (not from the pool: LISTEN belongs to a session, and a
 * pooled connection would be handed to other work). When the connection drops it reconnects with backoff, and after
 * every LISTEN it calls {@link CacheInvalidationListener#onConnected()}, so the receiver reloads whatever changed
 * while it was not listening.
 *
 * <p>The channel is derived from the table schema and table name prefix: two deployments that share a database but
 * not their tables never see each other's messages.
 */
public final class CacheInvalidationNotifications {

    /** {@code application_name} of the dedicated LISTEN connection, so it can be told apart from pooled ones. */
    public static final String LISTEN_APPLICATION_NAME = "supertokens-core cache invalidation";

    private static final String CHANNEL_PREFIX = "supertokens_cache_";
    private static final long POLL_MS = 1000;
    private static final long HEALTH_CHECK_INTERVAL_MS = 30_000;
    private static final long MIN_BACKOFF_MS = 1000;
    private static final long MAX_BACKOFF_MS = 30_000;

    private CacheInvalidationNotifications() {
    }

    static String channelName(PostgreSQLConfig config) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest((config.getTableSchema() + "|" + config.getTablePrefix())
                    .getBytes(StandardCharsets.UTF_8));
            StringBuilder name = new StringBuilder(CHANNEL_PREFIX);
            for (int i = 0; i < 8; i++) {
                name.append(String.format("%02x", hash[i]));
            }
            return name.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static void publish(Start start, Connection con, String payload) throws SQLException {
        try (PreparedStatement pst = con.prepareStatement("SELECT pg_notify(?, ?)")) {
            pst.setString(1, channelName(Config.getConfig(start)));
            pst.setString(2, payload);
            pst.execute();
        }
    }

    static Subscription subscribe(Start start, CacheInvalidationListener listener) {
        Subscription subscription = new Subscription(start, listener);
        subscription.thread.start();
        return subscription;
    }

    /**
     * Opens the listener's own connection: the pool's database and credentials, unless
     * {@code postgresql_listen_connection_uri} overrides parts of them (for a pooler in front of PostgreSQL that
     * does not keep sessions, such as PgBouncer in transaction mode).
     */
    static Connection openListenConnection(Start start) throws SQLException {
        PostgreSQLConfig config = Config.getConfig(start);
        String scheme = config.getConnectionScheme();
        String host = config.getHostName();
        int port = config.getPort();
        String database = config.getDatabaseName();
        String attributes = config.getConnectionAttributes();
        String user = config.getUser();
        String password = config.getPassword();

        String listenUri = config.getListenConnectionUri();
        if (listenUri != null) {
            URI uri = URI.create(listenUri);
            if (uri.getHost() != null) {
                host = uri.getHost();
            }
            if (uri.getPort() > 0) {
                port = uri.getPort();
            }
            String path = uri.getPath();
            if (path != null && path.length() > 1) {
                database = path.startsWith("/") ? path.substring(1) : path;
            }
            if (uri.getQuery() != null) {
                attributes = uri.getQuery();
            }
            if (uri.getUserInfo() != null) {
                String[] userInfo = uri.getUserInfo().split(":", 2);
                if (!userInfo[0].isEmpty()) {
                    user = userInfo[0];
                }
                if (userInfo.length > 1 && !userInfo[1].isEmpty()) {
                    password = userInfo[1];
                }
            }
        }

        String url = "jdbc:" + scheme + "://" + host + (port == -1 ? "" : ":" + port) + "/" + database
                + (attributes == null || attributes.isEmpty() ? "" : "?" + attributes);
        Properties props = new Properties();
        if (user != null) {
            props.setProperty("user", user);
        }
        if (password != null && !password.isEmpty()) {
            props.setProperty("password", password);
        }
        props.setProperty("tcpKeepAlive", "true");
        props.setProperty("socketTimeout", "60");
        props.setProperty("connectTimeout", "10");
        props.setProperty("ApplicationName", LISTEN_APPLICATION_NAME);
        // Instantiated directly: DriverManager only hands out drivers visible to the caller's class loader, and
        // the plugin is loaded by its own one.
        Connection con = new org.postgresql.Driver().connect(url, props);
        if (con == null) {
            throw new SQLException("The PostgreSQL driver does not accept the listen connection URL");
        }
        con.setAutoCommit(true);
        return con;
    }

    static final class Subscription implements CacheInvalidationSubscription {
        private final Start start;
        private final CacheInvalidationListener listener;
        private final Thread thread;
        private volatile boolean closed = false;
        private volatile Connection current = null;

        private Subscription(Start start, CacheInvalidationListener listener) {
            this.start = start;
            this.listener = listener;
            this.thread = new Thread(this::run, "supertokens-cache-invalidation-listener");
            this.thread.setDaemon(true);
        }

        private void run() {
            String channel = channelName(Config.getConfig(start));
            long backoffMs = MIN_BACKOFF_MS;
            while (!closed) {
                try (Connection con = openListenConnection(start)) {
                    current = con;
                    if (closed) {
                        return;
                    }
                    try (Statement statement = con.createStatement()) {
                        statement.execute("LISTEN " + channel);
                    }
                    backoffMs = MIN_BACKOFF_MS;
                    call(listener::onConnected, "onConnected");
                    listen(con, channel);
                } catch (SQLException e) {
                    if (!closed) {
                        Logging.warn(start, "Cache invalidation listener lost its connection, reconnecting in "
                                + backoffMs + " ms: " + e.getMessage());
                    }
                } finally {
                    current = null;
                }
                if (closed) {
                    return;
                }
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException e) {
                    if (closed) {
                        return;
                    }
                }
                backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
            }
        }

        private void listen(Connection con, String channel) throws SQLException {
            PGConnection pgConnection = con.unwrap(PGConnection.class);
            long lastCheck = System.currentTimeMillis();
            while (!closed) {
                PGNotification[] notifications = pgConnection.getNotifications((int) POLL_MS);
                if (notifications != null) {
                    for (PGNotification notification : notifications) {
                        if (channel.equals(notification.getName())) {
                            String payload = notification.getParameter();
                            call(() -> listener.onMessage(payload), "onMessage");
                        }
                    }
                }
                // getNotifications does not notice a connection that died silently (no FIN, e.g. a failover),
                // so talk to the server now and then: a dead connection fails here and we reconnect.
                if (System.currentTimeMillis() - lastCheck >= HEALTH_CHECK_INTERVAL_MS) {
                    try (Statement statement = con.createStatement()) {
                        statement.execute("SELECT 1");
                    }
                    lastCheck = System.currentTimeMillis();
                }
            }
        }

        private void call(Runnable callback, String name) {
            try {
                callback.run();
            } catch (Throwable t) {
                Logging.warn(start, "Cache invalidation listener " + name + " failed: " + t);
            }
        }

        boolean isListening() {
            return current != null;
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            thread.interrupt();
            Connection con = current;
            if (con != null) {
                try {
                    con.close();
                } catch (SQLException ignored) {
                    // the thread exits on its own
                }
            }
            start.removeCacheInvalidationSubscription(this);
        }
    }
}
