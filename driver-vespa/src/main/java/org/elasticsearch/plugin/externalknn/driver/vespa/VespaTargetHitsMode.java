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

package org.elasticsearch.plugin.externalknn.driver.vespa;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;

import java.io.IOException;
import java.util.Locale;

/**
 * Selects the YQL {@code nearestNeighbor} target-hits annotation used by the Vespa driver.
 */
public enum VespaTargetHitsMode implements Writeable {
    /** Per-content-node {@code targetHits:<k>} annotation (supported across all Vespa 8.x versions). */
    TARGET_HITS("target_hits", "targetHits"),
    /** Cluster-wide {@code totalTargetHits:<k>} annotation (Vespa 8.211+, distributes hits across content nodes). */
    TOTAL_TARGET_HITS("total_target_hits", "totalTargetHits");

    private final String value;
    private final String yqlAnnotation;

    VespaTargetHitsMode(String value, String yqlAnnotation) {
        this.value = value;
        this.yqlAnnotation = yqlAnnotation;
    }

    public String getValue() {
        return value;
    }

    public String yqlAnnotation() {
        return yqlAnnotation;
    }

    public static VespaTargetHitsMode fromString(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("target_hits_mode must not be blank (supported: target_hits, total_target_hits)");
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "target_hits" -> TARGET_HITS;
            case "total_target_hits" -> TOTAL_TARGET_HITS;
            default -> throw new IllegalArgumentException(
                "Unsupported Vespa target_hits_mode [" + value + "] (supported: target_hits, total_target_hits)"
            );
        };
    }

    public static VespaTargetHitsMode readFrom(StreamInput in) throws IOException {
        return in.readEnum(VespaTargetHitsMode.class);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeEnum(this);
    }
}
