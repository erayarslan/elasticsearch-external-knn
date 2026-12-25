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

package org.elasticsearch.plugin.externalknn.rescore.model;

import org.elasticsearch.core.Nullable;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable shard-local rescore request passed to {@code RescoreDriver}.
 */
public final class RescoreRequest {

    @Nullable
    private final float[] queryVector;
    private final long[] ids;
    @Nullable
    private final float[] docScores;
    private final Map<String, ParamValue> params;
    private final String indexName;
    private final int shardId;
    @Nullable
    private final Object preparedContext;

    public RescoreRequest(
        @Nullable float[] queryVector,
        long[] ids,
        @Nullable float[] docScores,
        Map<String, ParamValue> params,
        String indexName,
        int shardId
    ) {
        this(queryVector, ids, docScores, params, indexName, shardId, null);
    }

    public RescoreRequest(
        @Nullable float[] queryVector,
        long[] ids,
        @Nullable float[] docScores,
        Map<String, ParamValue> params,
        String indexName,
        int shardId,
        @Nullable Object preparedContext
    ) {
        this.queryVector = queryVector;
        this.ids = Objects.requireNonNull(ids, "ids must not be null");
        if (docScores != null && docScores.length != ids.length) {
            throw new IllegalArgumentException(
                "docScores length [" + docScores.length + "] must match ids length [" + ids.length + "]"
            );
        }
        this.docScores = docScores;
        this.params = params == null || params.isEmpty() ? Map.of() : Collections.unmodifiableMap(params);
        this.indexName = Objects.requireNonNull(indexName, "indexName must not be null");
        this.shardId = shardId;
        this.preparedContext = preparedContext;
    }

    @Nullable
    public float[] queryVector() {
        return queryVector;
    }

    public long[] ids() {
        return ids;
    }

    @Nullable
    public float[] docScores() {
        return docScores;
    }

    public Map<String, ParamValue> params() {
        return params;
    }

    public String indexName() {
        return indexName;
    }

    public int shardId() {
        return shardId;
    }

    @Nullable
    public Object preparedContext() {
        return preparedContext;
    }
}
