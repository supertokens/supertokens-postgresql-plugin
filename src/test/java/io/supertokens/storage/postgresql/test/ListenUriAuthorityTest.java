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

import io.supertokens.storage.postgresql.CacheInvalidationNotifications.ListenUriAuthority;
import org.junit.Test;

import java.net.URI;

import static org.junit.Assert.*;

/**
 * The host, port and user of postgresql_listen_connection_uri are the ones it names, also when the hostname has an
 * underscore, which java.net.URI does not parse.
 */
public class ListenUriAuthorityTest {

    private static ListenUriAuthority of(String uri) {
        return ListenUriAuthority.of(URI.create(uri));
    }

    @Test
    public void aHostnameWithAnUnderscoreIsKept() {
        ListenUriAuthority authority = of("postgresql://listen_user:p%40ss@pg_direct:6543/supertokens?sslmode=disable");
        assertEquals("pg_direct", authority.host);
        assertEquals(6543, authority.port);
        assertEquals("listen_user:p@ss", authority.userInfo);
    }

    @Test
    public void aHostnameWithAnUnderscoreAndNoPortOrUser() {
        ListenUriAuthority authority = of("postgresql://pg_direct/supertokens");
        assertEquals("pg_direct", authority.host);
        assertEquals(-1, authority.port);
        assertNull(authority.userInfo);
    }

    @Test
    public void aPlusInThePasswordStaysAPlus() {
        assertEquals("user:a+b", of("postgresql://user:a+b@pg_direct/db").userInfo);
    }

    @Test
    public void anOrdinaryHostnameIsParsedAsBefore() {
        ListenUriAuthority authority = of("postgresql://user:secret@pg-direct.internal:5433/db");
        assertEquals("pg-direct.internal", authority.host);
        assertEquals(5433, authority.port);
        assertEquals("user:secret", authority.userInfo);
    }

    @Test
    public void anIpv6AddressIsParsedAsBefore() {
        ListenUriAuthority authority = of("postgresql://[::1]:5433/db");
        assertEquals("[::1]", authority.host);
        assertEquals(5433, authority.port);
    }

    @Test
    public void anInvalidPortIsAnError() {
        assertThrows(IllegalArgumentException.class, () -> of("postgresql://pg_direct:abc/db"));
    }
}
