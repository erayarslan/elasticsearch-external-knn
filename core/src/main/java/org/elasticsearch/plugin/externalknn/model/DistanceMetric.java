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

import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.util.VectorUtil;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;

import java.io.IOException;
import java.util.Locale;

/**
 * Vector distance metrics for distance-returning backends (such as RediSearch),
 * converted to match Elasticsearch / Lucene {@link VectorSimilarityFunction} scores:
 * <ul>
 *   <li>{@link #COSINE}: {@code d = 1 - cos(q, v)} -&gt; {@code (1 + cos) / 2 = max(0, 1 - d / 2)}.</li>
 *   <li>{@link #L2}: {@code d = ||q - v||^2} -&gt; {@code 1 / (1 + max(0, d))}.</li>
 *   <li>{@link #IP}: {@code d = 1 - (q · v)} -&gt; {@link VectorUtil#scaleMaxInnerProductScore(float)}.</li>
 *   <li>{@link #DOT_PRODUCT}: unit-normalized {@code d = 1 - (q · v)} -&gt; {@code max(0, 1 - d / 2)}.</li>
 * </ul>
 */
public enum DistanceMetric implements Writeable {
    COSINE("cosine") {
        @Override
        public float distanceToScore(float distance) {
            if (Float.isFinite(distance) == false) {
                return 0.0f;
            }
            float score = 1.0f - (distance / 2.0f);
            if (Float.isFinite(score) == false || score <= 0.0f) {
                return 0.0f;
            }
            return Math.min(1.0f, score);
        }
    },
    L2("l2") {
        @Override
        public float distanceToScore(float distance) {
            if (Float.isFinite(distance) == false) {
                return 0.0f;
            }
            float clamped = Math.max(0.0f, distance);
            float score = 1.0f / (1.0f + clamped);
            return Float.isFinite(score) && score > 0.0f ? score : 0.0f;
        }
    },
    IP("ip") {
        @Override
        public float distanceToScore(float distance) {
            if (Float.isFinite(distance) == false) {
                return 0.0f;
            }
            float dot = 1.0f - distance;
            if (Float.isFinite(dot) == false) {
                return distance < 0.0f ? Float.MAX_VALUE : 0.0f;
            }
            float score = VectorUtil.scaleMaxInnerProductScore(dot);
            if (Float.isFinite(score)) {
                return score > 0.0f ? score : 0.0f;
            }
            return dot > 0.0f ? Float.MAX_VALUE : 0.0f;
        }
    },
    DOT_PRODUCT("dot_product") {
        @Override
        public float distanceToScore(float distance) {
            if (Float.isFinite(distance) == false) {
                return 0.0f;
            }
            float score = 1.0f - (distance / 2.0f);
            if (Float.isFinite(score) == false || score <= 0.0f) {
                return 0.0f;
            }
            return Math.min(1.0f, score);
        }
    };

    private final String value;

    DistanceMetric(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public abstract float distanceToScore(float distance);

    public static DistanceMetric fromString(String value) {
        if (value == null) {
            throw new IllegalArgumentException("metric must not be null");
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "cosine" -> COSINE;
            case "l2", "l2_norm", "euclidean" -> L2;
            case "ip", "max_inner_product" -> IP;
            case "dot_product" -> DOT_PRODUCT;
            default -> throw new IllegalArgumentException(
                "invalid metric ["
                    + value
                    + "]; supported values are [cosine, l2, l2_norm, euclidean, ip, max_inner_product, dot_product]"
            );
        };
    }

    public static DistanceMetric readFrom(StreamInput in) throws IOException {
        return in.readEnum(DistanceMetric.class);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeEnum(this);
    }
}
