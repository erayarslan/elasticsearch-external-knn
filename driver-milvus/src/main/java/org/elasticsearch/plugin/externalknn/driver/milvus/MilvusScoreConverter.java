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

package org.elasticsearch.plugin.externalknn.driver.milvus;

import org.apache.lucene.util.VectorUtil;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;

/**
 * Converts Milvus v2 REST {@code hit.distance} values into exact Elasticsearch / Lucene
 * {@link org.apache.lucene.index.VectorSimilarityFunction} scores:
 * <ul>
 *   <li>{@link DistanceMetric#COSINE}: Milvus {@code COSINE} returns raw {@code cos(q, v) ∈ [-1, 1]}
 *       -&gt; ES cosine score {@code clamp((1 + cos) / 2, 0, 1)}.</li>
 *   <li>{@link DistanceMetric#DOT_PRODUCT}: Milvus {@code IP} on unit vectors returns {@code q · v ∈ [-1, 1]}
 *       -&gt; ES {@code dot_product} score {@code clamp((1 + dot) / 2, 0, 1)}.</li>
 *   <li>{@link DistanceMetric#L2}: Milvus {@code L2} returns <b>squared</b> Euclidean distance
 *       {@code d = ||q - v||^2 >= 0} -&gt; ES {@code l2_norm} score {@code 1 / (1 + max(0, d))}.</li>
 *   <li>{@link DistanceMetric#IP}: Milvus {@code IP} returns raw inner product {@code p = q · v}
 *       -&gt; ES {@code max_inner_product} score {@link VectorUtil#scaleMaxInnerProductScore(float)}.</li>
 * </ul>
 */
public final class MilvusScoreConverter {

    private MilvusScoreConverter() {}

    /**
     * Maps {@link DistanceMetric} to Milvus's canonical {@code searchParams.metricType} token.
     */
    public static String toMilvusMetricType(DistanceMetric metric) {
        return switch (metric) {
            case COSINE -> "COSINE";
            case L2 -> "L2";
            case IP, DOT_PRODUCT -> "IP";
        };
    }

    public static float toElasticsearchScore(DistanceMetric metric, double rawDistance) {
        if (Double.isFinite(rawDistance) == false) {
            return 0.0f;
        }
        return switch (metric) {
            case COSINE, DOT_PRODUCT -> {
                double s = (1.0d + rawDistance) * 0.5d;
                if (Double.isFinite(s) == false || s <= 0.0d) {
                    yield 0.0f;
                }
                yield (float) Math.min(1.0d, s);
            }
            case L2 -> {
                double d = Math.max(0.0d, rawDistance);
                double s = 1.0d / (1.0d + d);
                yield (Double.isFinite(s) && s > 0.0d) ? (float) s : 0.0f;
            }
            case IP -> {
                float p = (float) rawDistance;
                if (Float.isFinite(p) == false) {
                    yield rawDistance > 0.0d ? Float.MAX_VALUE : 0.0f;
                }
                float s = VectorUtil.scaleMaxInnerProductScore(p);
                if (Float.isFinite(s)) {
                    yield s > 0.0f ? s : 0.0f;
                }
                yield p > 0.0f ? Float.MAX_VALUE : 0.0f;
            }
        };
    }
}
