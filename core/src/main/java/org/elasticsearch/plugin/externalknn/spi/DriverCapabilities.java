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

import org.elasticsearch.plugin.externalknn.model.ScoreSemantics;

import java.util.Objects;

/**
 * Declares behavioral capabilities of an external KNN driver so the core execution engine
 * can enforce validation and semantics without backend-specific conditionals.
 */
public record DriverCapabilities(
    ScoreSemantics scoreSemantics,
    boolean supportsShardLocalRouting,
    boolean supportsIndexTemplate,
    boolean supportsFilterTemplate
) {
    public DriverCapabilities {
        Objects.requireNonNull(scoreSemantics, "scoreSemantics must not be null");
    }
}
