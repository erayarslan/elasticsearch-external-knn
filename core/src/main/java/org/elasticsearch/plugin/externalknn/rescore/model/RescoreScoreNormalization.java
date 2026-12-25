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

import org.apache.lucene.util.VectorUtil;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;

import java.io.IOException;
import java.util.Locale;

/**
 * Normalization applied to raw external rescore scores so every Lucene score is finite and {@code >= 0.0f}.
 */
public enum RescoreScoreNormalization implements Writeable {
    /**
     * Maps raw cosine similarity in {@code [-1.0, 1.0]} to Elasticsearch's native cosine score
     * {@code clamp((1 + s) / 2, 0, 1)}.
     */
    COSINE_ES("cosine_es") {
        @Override
        public float normalize(float rawScore) {
            if (Float.isFinite(rawScore) == false) {
                return 0.0f;
            }
            float normalized = (1.0f + rawScore) * 0.5f;
            if (normalized <= 0.0f) {
                return 0.0f;
            }
            return Math.min(1.0f, normalized);
        }
    },
    /** Keeps positive finite scores untouched; clamps non-positive/non-finite values to {@code 0.0f}. */
    CLAMP_ZERO("clamp_zero") {
        @Override
        public float normalize(float rawScore) {
            if (Float.isFinite(rawScore) == false || rawScore <= 0.0f) {
                return 0.0f;
            }
            return rawScore;
        }
    },
    /** Maps any finite real score monotonically into {@code (0, 1)} via {@code 1 / (1 + exp(-x))}. */
    SIGMOID("sigmoid") {
        @Override
        public float normalize(float rawScore) {
            if (Float.isNaN(rawScore) || rawScore == Float.NEGATIVE_INFINITY) {
                return 0.0f;
            }
            if (rawScore == Float.POSITIVE_INFINITY) {
                return 1.0f;
            }
            double s = rawScore >= 0.0f
                ? 1.0d / (1.0d + Math.exp(-rawScore))
                : Math.exp(rawScore) / (1.0d + Math.exp(rawScore));
            float f = (float) s;
            return Float.isFinite(f) && f > 0.0f ? f : 0.0f;
        }
    },
    /**
     * Maps any finite real score monotonically into {@code (0, +inf)} via Lucene's
     * {@link VectorUtil#scaleMaxInnerProductScore(float)} ({@code x + 1} for {@code x >= 0},
     * {@code 1 / (1 - x)} for {@code x < 0}).
     */
    POSITIVE_SHIFT("positive_shift") {
        @Override
        public float normalize(float rawScore) {
            if (Float.isFinite(rawScore) == false) {
                return 0.0f;
            }
            float score = VectorUtil.scaleMaxInnerProductScore(rawScore);
            if (Float.isFinite(score)) {
                return score > 0.0f ? score : 0.0f;
            }
            return rawScore > 0.0f ? Float.MAX_VALUE : 0.0f;
        }
    };

    private final String value;

    RescoreScoreNormalization(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public abstract float normalize(float rawScore);

    public static RescoreScoreNormalization fromString(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                "score_normalization must not be blank (supported: cosine_es, clamp_zero, sigmoid, positive_shift)"
            );
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "cosine_es" -> COSINE_ES;
            case "clamp_zero" -> CLAMP_ZERO;
            case "sigmoid" -> SIGMOID;
            case "positive_shift" -> POSITIVE_SHIFT;
            default -> throw new IllegalArgumentException(
                "Unsupported score_normalization [" + value + "] (supported: cosine_es, clamp_zero, sigmoid, positive_shift)"
            );
        };
    }

    public static RescoreScoreNormalization readFrom(StreamInput in) throws IOException {
        return in.readEnum(RescoreScoreNormalization.class);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeEnum(this);
    }
}
