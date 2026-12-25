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

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;

import java.io.IOException;
import java.util.Locale;

/**
 * Score combination mode between first-phase Elasticsearch score and normalized external rescore score.
 */
public enum RescoreScoreMode implements Writeable {
    REPLACE("replace") {
        @Override
        public float combine(float firstPhaseScore, float rescoreScore, float queryWeight, float rescoreQueryWeight) {
            return sanitize((double) rescoreScore * rescoreQueryWeight);
        }
    },
    TOTAL("total") {
        @Override
        public float combine(float firstPhaseScore, float rescoreScore, float queryWeight, float rescoreQueryWeight) {
            return sanitize((double) firstPhaseScore * queryWeight + (double) rescoreScore * rescoreQueryWeight);
        }
    },
    MULTIPLY("multiply") {
        @Override
        public float combine(float firstPhaseScore, float rescoreScore, float queryWeight, float rescoreQueryWeight) {
            return sanitize(((double) firstPhaseScore * queryWeight) * ((double) rescoreScore * rescoreQueryWeight));
        }
    },
    AVG("avg") {
        @Override
        public float combine(float firstPhaseScore, float rescoreScore, float queryWeight, float rescoreQueryWeight) {
            return sanitize(((double) firstPhaseScore * queryWeight + (double) rescoreScore * rescoreQueryWeight) * 0.5d);
        }
    },
    MAX("max") {
        @Override
        public float combine(float firstPhaseScore, float rescoreScore, float queryWeight, float rescoreQueryWeight) {
            return sanitize(Math.max((double) firstPhaseScore * queryWeight, (double) rescoreScore * rescoreQueryWeight));
        }
    },
    MIN("min") {
        @Override
        public float combine(float firstPhaseScore, float rescoreScore, float queryWeight, float rescoreQueryWeight) {
            return sanitize(Math.min((double) firstPhaseScore * queryWeight, (double) rescoreScore * rescoreQueryWeight));
        }
    };

    private final String value;

    RescoreScoreMode(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public abstract float combine(float firstPhaseScore, float rescoreScore, float queryWeight, float rescoreQueryWeight);

    static float sanitize(double value) {
        if (Double.isNaN(value) || value <= 0.0d) {
            return 0.0f;
        }
        if (value >= Float.MAX_VALUE) {
            return Float.MAX_VALUE;
        }
        return (float) value;
    }

    public static RescoreScoreMode fromString(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                "score_mode must not be blank (supported: replace, total, multiply, avg, max, min)"
            );
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "replace" -> REPLACE;
            case "total" -> TOTAL;
            case "multiply" -> MULTIPLY;
            case "avg" -> AVG;
            case "max" -> MAX;
            case "min" -> MIN;
            default -> throw new IllegalArgumentException(
                "Unsupported score_mode [" + value + "] (supported: replace, total, multiply, avg, max, min)"
            );
        };
    }

    public static RescoreScoreMode readFrom(StreamInput in) throws IOException {
        return in.readEnum(RescoreScoreMode.class);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeEnum(this);
    }
}
