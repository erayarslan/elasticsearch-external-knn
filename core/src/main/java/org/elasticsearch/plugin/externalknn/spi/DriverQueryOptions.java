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

package org.elasticsearch.plugin.externalknn.spi;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;

/**
 * Strongly-typed, immutable, binary-serializable per-query options owned by a specific backend driver
 * (serialized under {@code "<driverType>": { ... }} in {@code external_knn} queries).
 * <p>
 * Implementations MUST implement value-based {@link #equals(Object)} and {@link #hashCode()} so
 * per-request and per-shard deduplication keys isolate distinct driver option combinations.
 */
public interface DriverQueryOptions extends Writeable {

    /**
     * Driver type identifier matching {@link KnnDriverFactory#type()} (e.g. {@code "redis"}, {@code "vespa"}).
     */
    String driverType();

    /**
     * JSON field name under {@code external_knn} used to serialize this driver's option block.
     * Defaults to {@link #driverType()}, matching {@link KnnDriverFactory#queryOptionFieldName()}.
     */
    default String queryOptionFieldName() {
        return driverType();
    }

    /**
     * Writes the inner fields of this driver's option block (between {@code startObject} and {@code endObject}).
     */
    void writeXContentFields(XContentBuilder builder, ToXContent.Params params) throws IOException;
}
