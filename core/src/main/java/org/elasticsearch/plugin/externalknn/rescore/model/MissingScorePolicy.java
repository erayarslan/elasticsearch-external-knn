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
 * Policy applied to candidate documents missing from the external rescore engine or lacking {@code id_field}.
 */
public enum MissingScorePolicy implements Writeable {
    /** Assign {@code 0.0f} as the normalized external rescore score. */
    ZERO("zero"),
    /**
     * Drop the missing document from the rescored window when {@link RescoreScoreMode#REPLACE} is active;
     * falls back to {@code 0.0f} for blending modes ({@code total}, {@code multiply}, {@code avg}, {@code max}, {@code min}).
     */
    DROP("drop");

    private final String value;

    MissingScorePolicy(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public static MissingScorePolicy fromString(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("missing_score_policy must not be blank (supported: zero, drop)");
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "zero" -> ZERO;
            case "drop" -> DROP;
            default -> throw new IllegalArgumentException(
                "Unsupported missing_score_policy [" + value + "] (supported: zero, drop)"
            );
        };
    }

    public static MissingScorePolicy readFrom(StreamInput in) throws IOException {
        return in.readEnum(MissingScorePolicy.class);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeEnum(this);
    }
}
