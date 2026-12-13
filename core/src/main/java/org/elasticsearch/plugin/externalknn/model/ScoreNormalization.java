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

import org.apache.lucene.util.VectorUtil;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;

import java.io.IOException;
import java.util.Locale;

/**
 * Normalization strategy for backends that return raw relevance scores (such as Vespa rank profiles)
 * so every score passed to Lucene is guaranteed finite and non-negative ({@code >= 0.0f}).
 */
public enum ScoreNormalization implements Writeable {
    /** Keeps positive finite scores untouched; clamps non-positive/NaN/infinite values to {@code 0.0f}. */
    CLAMP_ZERO("clamp_zero") {
        @Override
        public float normalize(double rawScore) {
            if (Double.isFinite(rawScore) == false || rawScore <= 0.0d) {
                return 0.0f;
            }
            if (rawScore >= Float.MAX_VALUE) {
                return Float.MAX_VALUE;
            }
            return (float) rawScore;
        }
    },
    /** Maps any finite real score monotonically into {@code (0, 1)} via {@code 1 / (1 + exp(-x))}. */
    SIGMOID("sigmoid") {
        @Override
        public float normalize(double rawScore) {
            if (Double.isNaN(rawScore)) {
                return 0.0f;
            }
            if (rawScore == Double.POSITIVE_INFINITY) {
                return 1.0f;
            }
            if (rawScore == Double.NEGATIVE_INFINITY) {
                return 0.0f;
            }
            double s = rawScore >= 0.0d
                ? 1.0d / (1.0d + Math.exp(-rawScore))
                : Math.exp(rawScore) / (1.0d + Math.exp(rawScore));
            float f = (float) s;
            return Float.isFinite(f) && f > 0.0f ? f : 0.0f;
        }
    },
    /**
     * Maps any finite real score monotonically into {@code (0, +inf)} using Lucene's
     * {@link VectorUtil#scaleMaxInnerProductScore(float)} ({@code x + 1} for {@code x >= 0},
     * {@code 1 / (1 - x)} for {@code x < 0}), preserving full ranking order for negative dot products.
     */
    POSITIVE_SHIFT("positive_shift") {
        @Override
        public float normalize(double rawScore) {
            if (Double.isNaN(rawScore) || rawScore == Double.NEGATIVE_INFINITY) {
                return 0.0f;
            }
            if (rawScore >= Float.MAX_VALUE) {
                return Float.MAX_VALUE;
            }
            if (rawScore <= -Float.MAX_VALUE) {
                return 0.0f;
            }
            float score = VectorUtil.scaleMaxInnerProductScore((float) rawScore);
            if (Float.isFinite(score)) {
                return score > 0.0f ? score : 0.0f;
            }
            return rawScore > 0.0d ? Float.MAX_VALUE : 0.0f;
        }
    };

    private final String value;

    ScoreNormalization(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public abstract float normalize(double rawScore);

    public static ScoreNormalization fromString(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("score_mode must not be blank (supported: clamp_zero, sigmoid, positive_shift)");
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "clamp_zero" -> CLAMP_ZERO;
            case "sigmoid" -> SIGMOID;
            case "positive_shift" -> POSITIVE_SHIFT;
            default -> throw new IllegalArgumentException(
                "Unsupported score_mode [" + value + "] (supported: clamp_zero, sigmoid, positive_shift)"
            );
        };
    }

    public static ScoreNormalization readFrom(StreamInput in) throws IOException {
        return in.readEnum(ScoreNormalization.class);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeEnum(this);
    }
}
