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

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;

import java.io.IOException;
import java.util.Locale;

/**
 * Execution placement mode for {@code external_knn} queries:
 * <ul>
 *   <li>{@link #COORDINATOR} (default): executes once asynchronously on the Elasticsearch coordinator
 *       node during query rewrite, obtains global top-{@code k} hits from the selected provider, and
 *       Murmur3-partitions results into {@code external_score} with zero external I/O on data nodes.</li>
 *   <li>{@link #SHARD}: skips coordinator backend I/O and executes shard-locally lazily during Lucene
 *       {@code Query#rewrite(IndexSearcher)} on each Elasticsearch data shard, sending a single targeted
 *       request per shard (1-hop, no cross-shard scatter-gather).</li>
 * </ul>
 */
public enum ExecutionMode implements Writeable {
    COORDINATOR("coordinator"),
    SHARD("shard");

    private final String value;

    ExecutionMode(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public static ExecutionMode fromString(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("execution_mode must not be blank (supported: coordinator, shard)");
        }
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        for (ExecutionMode mode : values()) {
            if (mode.value.equals(normalized)) {
                return mode;
            }
        }
        throw new IllegalArgumentException("Unsupported execution_mode [" + value + "] (supported: coordinator, shard)");
    }

    public static ExecutionMode readFrom(StreamInput in) throws IOException {
        byte ordinal = in.readByte();
        ExecutionMode[] values = values();
        if (ordinal < 0 || ordinal >= values.length) {
            throw new IllegalArgumentException("Invalid ExecutionMode ordinal [" + ordinal + "]");
        }
        return values[ordinal];
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeByte((byte) ordinal());
    }
}
