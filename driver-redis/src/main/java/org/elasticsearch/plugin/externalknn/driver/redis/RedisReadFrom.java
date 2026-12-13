/*
 * Copyright 2026 Eray Arslan and contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.elasticsearch.plugin.externalknn.driver.redis;

import java.util.Locale;

/**
 * Node selection strategy per Redis Cluster or Sentinel shard.
 */
public enum RedisReadFrom {
    MASTER("master"),
    REPLICA_PREFERRED("replica_preferred"),
    ANY("any"),
    REPLICA_ONLY("replica_only");

    private final String value;

    RedisReadFrom(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public static RedisReadFrom fromString(String value) {
        if (value == null) {
            throw new IllegalArgumentException("cluster.read_from must not be null");
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "master" -> MASTER;
            case "replica_preferred" -> REPLICA_PREFERRED;
            case "any" -> ANY;
            case "replica_only" -> REPLICA_ONLY;
            default -> throw new IllegalArgumentException(
                "invalid cluster.read_from [" + value + "]; supported values are [master, replica_preferred, any, replica_only]"
            );
        };
    }
}
