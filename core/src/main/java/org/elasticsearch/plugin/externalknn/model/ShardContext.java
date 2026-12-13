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

package org.elasticsearch.plugin.externalknn.model;

import org.elasticsearch.core.Nullable;

import java.util.Objects;

/**
 * Elasticsearch shard metadata supplied to drivers during {@link ExecutionMode#SHARD} execution.
 */
public record ShardContext(int shardId, String indexName, @Nullable String indexUuid) {
    public ShardContext {
        if (shardId < 0) {
            throw new IllegalArgumentException("shardId must be non-negative, got [" + shardId + "]");
        }
        Objects.requireNonNull(indexName, "indexName must not be null");
    }
}
