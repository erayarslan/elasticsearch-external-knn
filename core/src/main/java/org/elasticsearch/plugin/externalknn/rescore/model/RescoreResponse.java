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

import java.util.Objects;

/**
 * Immutable positional response returned by an external {@code RescoreEngine}.
 */
public final class RescoreResponse {

    public static final int[] EMPTY_INT_ARRAY = new int[0];

    private final float[] scores;
    private final int[] missingIndices;
    private final boolean partial;
    @Nullable
    private final String warning;
    private final long engineTookUs;

    public RescoreResponse(
        float[] scores,
        @Nullable int[] missingIndices,
        boolean partial,
        @Nullable String warning,
        long engineTookUs
    ) {
        this.scores = Objects.requireNonNull(scores, "scores must not be null");
        this.missingIndices = missingIndices == null || missingIndices.length == 0 ? EMPTY_INT_ARRAY : missingIndices;
        this.partial = partial;
        this.warning = (warning == null || warning.isBlank()) ? null : warning;
        this.engineTookUs = Math.max(0L, engineTookUs);
    }

    public float[] scores() {
        return scores;
    }

    public int[] missingIndices() {
        return missingIndices;
    }

    public boolean partial() {
        return partial;
    }

    @Nullable
    public String warning() {
        return warning;
    }

    public long engineTookUs() {
        return engineTookUs;
    }
}
