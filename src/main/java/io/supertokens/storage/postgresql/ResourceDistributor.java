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

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

// the purpose of this class is to tie singleton classes to s specific main instance. So that
// when the main instance dies, those singleton classes die too.

public class ResourceDistributor {

    private final Object lock = new Object();
    // ConcurrentHashMap so that getResource() is lock-free and thread-safe: it is on the hot path of
    // every query (ConnectionPool/Config lookups) and used to take a monitor lock on every read.
    private Map<String, SingletonResource> resources = new ConcurrentHashMap<>();

    public SingletonResource getResource(String key) {
        return resources.get(key);
    }

    public SingletonResource setResource(String key, SingletonResource resource) {
        synchronized (lock) {
            resources.putIfAbsent(key, resource);
            return resource;
        }
    }

    public SingletonResource removeResource(String key) {
        synchronized (lock) {
            return resources.remove(key);
        }
    }

    public static class SingletonResource {

    }

}
