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
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.Objects;

/**
 * Pure scalar parameter value mirroring {@code externalknn.rescore.v1.ParamValue}.
 */
public final class ParamValue implements Writeable {

    public static final int MAX_STRING_LENGTH = 1024;
    public static final int MAX_KEY_LENGTH = 128;
    public static final int MAX_PARAMS_COUNT = 64;

    public enum Kind {
        STRING,
        INT64,
        DOUBLE,
        BOOL
    }

    private final Kind kind;
    @Nullable
    private final String stringValue;
    private final long int64Value;
    private final double doubleValue;
    private final boolean boolValue;

    private ParamValue(Kind kind, @Nullable String stringValue, long int64Value, double doubleValue, boolean boolValue) {
        this.kind = kind;
        this.stringValue = stringValue;
        this.int64Value = int64Value;
        this.doubleValue = doubleValue;
        this.boolValue = boolValue;
    }

    public static ParamValue ofString(String value) {
        Objects.requireNonNull(value, "param string value must not be null");
        if (value.length() > MAX_STRING_LENGTH) {
            throw new IllegalArgumentException(
                "param string value length [" + value.length() + "] exceeds maximum [" + MAX_STRING_LENGTH + "]"
            );
        }
        return new ParamValue(Kind.STRING, value, 0L, 0.0d, false);
    }

    public static ParamValue ofInt64(long value) {
        return new ParamValue(Kind.INT64, null, value, 0.0d, false);
    }

    public static ParamValue ofDouble(double value) {
        if (Double.isFinite(value) == false) {
            throw new IllegalArgumentException("param double value must be finite, got [" + value + "]");
        }
        return new ParamValue(Kind.DOUBLE, null, 0L, value, false);
    }

    public static ParamValue ofBool(boolean value) {
        return new ParamValue(Kind.BOOL, null, 0L, 0.0d, value);
    }

    public Kind kind() {
        return kind;
    }

    public String stringValue() {
        if (kind != Kind.STRING) {
            throw new IllegalStateException("ParamValue is [" + kind + "], not STRING");
        }
        return stringValue;
    }

    public long int64Value() {
        if (kind != Kind.INT64) {
            throw new IllegalStateException("ParamValue is [" + kind + "], not INT64");
        }
        return int64Value;
    }

    public double doubleValue() {
        if (kind != Kind.DOUBLE) {
            throw new IllegalStateException("ParamValue is [" + kind + "], not DOUBLE");
        }
        return doubleValue;
    }

    public boolean boolValue() {
        if (kind != Kind.BOOL) {
            throw new IllegalStateException("ParamValue is [" + kind + "], not BOOL");
        }
        return boolValue;
    }

    public static void validateParamKey(String key) {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("[params] key must not be null or empty");
        }
        if (key.length() > MAX_KEY_LENGTH) {
            throw new IllegalArgumentException(
                "[params] key [" + key + "] exceeds maximum length [" + MAX_KEY_LENGTH + "]"
            );
        }
    }

    public void writeField(XContentBuilder builder, String fieldName) throws IOException {
        switch (kind) {
            case STRING -> builder.field(fieldName, stringValue);
            case INT64 -> builder.field(fieldName, int64Value);
            case DOUBLE -> builder.field(fieldName, doubleValue);
            case BOOL -> builder.field(fieldName, boolValue);
        }
    }

    public static ParamValue parseCurrentToken(XContentParser parser, String key) throws IOException {
        XContentParser.Token token = parser.currentToken();
        if (token == null) {
            throw new IllegalArgumentException("[params." + key + "] value is missing");
        }
        return switch (token) {
            case VALUE_STRING -> ofString(parser.text());
            case VALUE_BOOLEAN -> ofBool(parser.booleanValue());
            case VALUE_NUMBER -> {
                XContentParser.NumberType numberType = parser.numberType();
                if (numberType == XContentParser.NumberType.INT || numberType == XContentParser.NumberType.LONG) {
                    yield ofInt64(parser.longValue());
                }
                yield ofDouble(parser.doubleValue());
            }
            default -> throw new IllegalArgumentException(
                "[params." + key + "] only supports scalar values (string, int64, double, bool), got [" + token + "]"
            );
        };
    }

    public static ParamValue readFrom(StreamInput in) throws IOException {
        Kind kind = in.readEnum(Kind.class);
        return switch (kind) {
            case STRING -> ofString(in.readString());
            case INT64 -> ofInt64(in.readZLong());
            case DOUBLE -> ofDouble(in.readDouble());
            case BOOL -> ofBool(in.readBoolean());
        };
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeEnum(kind);
        switch (kind) {
            case STRING -> out.writeString(stringValue);
            case INT64 -> out.writeZLong(int64Value);
            case DOUBLE -> out.writeDouble(doubleValue);
            case BOOL -> out.writeBoolean(boolValue);
        }
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof ParamValue other) || kind != other.kind) {
            return false;
        }
        return switch (kind) {
            case STRING -> Objects.equals(stringValue, other.stringValue);
            case INT64 -> int64Value == other.int64Value;
            case DOUBLE -> Double.compare(doubleValue, other.doubleValue) == 0;
            case BOOL -> boolValue == other.boolValue;
        };
    }

    @Override
    public int hashCode() {
        return switch (kind) {
            case STRING -> Objects.hash(kind, stringValue);
            case INT64 -> Objects.hash(kind, int64Value);
            case DOUBLE -> Objects.hash(kind, Double.hashCode(doubleValue));
            case BOOL -> Objects.hash(kind, boolValue);
        };
    }

    @Override
    public String toString() {
        return switch (kind) {
            case STRING -> stringValue;
            case INT64 -> Long.toString(int64Value);
            case DOUBLE -> Double.toString(doubleValue);
            case BOOL -> Boolean.toString(boolValue);
        };
    }
}
