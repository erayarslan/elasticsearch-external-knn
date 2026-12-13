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
import java.util.Objects;

/**
 * Wire encoding format for query tensors sent in Vespa's {@code input.query(<tensor>)} field.
 */
public enum VespaVectorEncoding implements Writeable {
    /** Standard JSON array of floats ({@code [0.1, 0.2, ...]}), compatible with all Vespa tensor cell types. */
    ARRAY("array"),
    /** Compact big-endian IEEE-754 hex string (8 hex chars per {@code float32}), reducing JSON payload and parse CPU. */
    HEX("hex");

    private static final char[] HEX_DIGITS = "0123456789abcdef".toCharArray();

    private final String value;

    VespaVectorEncoding(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    /**
     * Encodes a {@code float[]} into Vespa's big-endian IEEE-754 hexadecimal tensor string.
     */
    public static String encodeHex(float[] vector) {
        Objects.requireNonNull(vector, "vector must not be null");
        char[] out = new char[vector.length * 8];
        int pos = 0;
        for (int i = 0; i < vector.length; i++) {
            float f = vector[i];
            if (Float.isFinite(f) == false) {
                throw new IllegalArgumentException("Vector contains non-finite value [" + f + "] at index [" + i + "]");
            }
            int bits = Float.floatToRawIntBits(f);
            out[pos++] = HEX_DIGITS[(bits >>> 28) & 0xF];
            out[pos++] = HEX_DIGITS[(bits >>> 24) & 0xF];
            out[pos++] = HEX_DIGITS[(bits >>> 20) & 0xF];
            out[pos++] = HEX_DIGITS[(bits >>> 16) & 0xF];
            out[pos++] = HEX_DIGITS[(bits >>> 12) & 0xF];
            out[pos++] = HEX_DIGITS[(bits >>> 8) & 0xF];
            out[pos++] = HEX_DIGITS[(bits >>> 4) & 0xF];
            out[pos++] = HEX_DIGITS[bits & 0xF];
        }
        return new String(out);
    }

    public static VespaVectorEncoding fromString(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("vector_encoding must not be blank (supported: array, hex)");
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "array" -> ARRAY;
            case "hex" -> HEX;
            default -> throw new IllegalArgumentException(
                "Unsupported Vespa vector_encoding [" + value + "] (supported: array, hex)"
            );
        };
    }

    public static VespaVectorEncoding readFrom(StreamInput in) throws IOException {
        return in.readEnum(VespaVectorEncoding.class);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeEnum(this);
    }
}
