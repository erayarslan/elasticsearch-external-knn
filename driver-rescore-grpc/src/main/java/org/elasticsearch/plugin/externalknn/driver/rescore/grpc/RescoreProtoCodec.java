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

package org.elasticsearch.plugin.externalknn.driver.rescore.grpc;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugin.externalknn.rescore.model.ParamValue;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreRequest;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreProtocolException;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;

/**
 * Zero-dependency pure-Java Proto3 wire codec and gRPC Length-Prefixed Message (LPM) framer for
 * {@code externalknn.rescore.v1.RescoreRequest} and {@code externalknn.rescore.v1.RescoreResponse}.
 */
public final class RescoreProtoCodec {

    public static final int MAX_MESSAGE_BYTES = 16 * 1024 * 1024;
    private static final int MAX_WARNING_BYTES = 4096;
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final float[] EMPTY_FLOATS = new float[0];

    private static final int WIRE_VARINT = 0;
    private static final int WIRE_FIXED64 = 1;
    private static final int WIRE_LENGTH_DELIMITED = 2;
    private static final int WIRE_FIXED32 = 5;

    private RescoreProtoCodec() {}

    /**
     * Pre-encodes the query-invariant fields of {@link RescoreRequest} (field 1 {@code query_vector}
     * and field 4 {@code params}) once per search query so every shard on the node can reuse the
     * exact wire prefix without re-serializing the float vector.
     */
    public static byte[] encodeRequestStaticPrefix(@Nullable float[] vec, @Nullable Map<String, ParamValue> params) {
        boolean hasVec = vec != null && vec.length > 0;
        boolean hasParams = params != null && params.isEmpty() == false;
        if (hasVec == false && hasParams == false) {
            return EMPTY_BYTES;
        }

        long vecFieldLen = 0L;
        if (hasVec) {
            long vecBytes = (long) vec.length * 4L;
            if (vecBytes > MAX_MESSAGE_BYTES) {
                throw new RescoreProtocolException("Encoded query_vector exceeds max size [" + MAX_MESSAGE_BYTES + "]");
            }
            vecFieldLen = 1L + varint32Size((int) vecBytes) + vecBytes;
        }

        if (hasParams == false) {
            if (vecFieldLen > MAX_MESSAGE_BYTES) {
                throw new RescoreProtocolException("Encoded query_vector exceeds max size [" + MAX_MESSAGE_BYTES + "]");
            }
            byte[] out = new byte[(int) vecFieldLen];
            int pos = writePackedFloatField(out, 0, 1, vec);
            assert pos == out.length;
            return out;
        }

        int paramCount = params.size();
        byte[][] keyBytesArr = new byte[paramCount][];
        ParamValue[] pvArr = new ParamValue[paramCount];
        byte[][] strValBytesArr = new byte[paramCount][];
        int[] pvBodyLenArr = new int[paramCount];
        int[] mapEntryLenArr = new int[paramCount];
        long paramsFieldLen = 0L;
        int idx = 0;
        for (Map.Entry<String, ParamValue> entry : params.entrySet()) {
            byte[] kb = entry.getKey().getBytes(StandardCharsets.UTF_8);
            ParamValue pv = entry.getValue();
            byte[] svb = pv.kind() == ParamValue.Kind.STRING ? pv.stringValue().getBytes(StandardCharsets.UTF_8) : null;
            int pvBodyLen = paramValueSize(pv, svb);
            int mapEntryLen = (1 + varint32Size(kb.length) + kb.length) + (1 + varint32Size(pvBodyLen) + pvBodyLen);
            keyBytesArr[idx] = kb;
            pvArr[idx] = pv;
            strValBytesArr[idx] = svb;
            pvBodyLenArr[idx] = pvBodyLen;
            mapEntryLenArr[idx] = mapEntryLen;
            paramsFieldLen += 1L + varint32Size(mapEntryLen) + mapEntryLen;
            idx++;
        }

        long totalPrefixLen = vecFieldLen + paramsFieldLen;
        if (totalPrefixLen > MAX_MESSAGE_BYTES) {
            throw new RescoreProtocolException(
                "Encoded RescoreRequest prefix [" + totalPrefixLen + "] exceeds max size [" + MAX_MESSAGE_BYTES + "]"
            );
        }

        byte[] out = new byte[(int) totalPrefixLen];
        int pos = 0;
        if (hasVec) {
            pos = writePackedFloatField(out, pos, 1, vec);
        }
        for (int i = 0; i < paramCount; i++) {
            pos = writeTag(out, pos, 4, WIRE_LENGTH_DELIMITED);
            pos = writeVarint32(out, pos, mapEntryLenArr[i]);
            // map entry field 1: key
            pos = writeTag(out, pos, 1, WIRE_LENGTH_DELIMITED);
            pos = writeVarint32(out, pos, keyBytesArr[i].length);
            System.arraycopy(keyBytesArr[i], 0, out, pos, keyBytesArr[i].length);
            pos += keyBytesArr[i].length;
            // map entry field 2: ParamValue message
            pos = writeTag(out, pos, 2, WIRE_LENGTH_DELIMITED);
            pos = writeVarint32(out, pos, pvBodyLenArr[i]);
            pos = writeParamValue(out, pos, pvArr[i], strValBytesArr[i]);
        }
        assert pos == out.length;
        return out;
    }

    /**
     * Encodes {@link RescoreRequest} directly into a single exact-sized 5-byte gRPC Length-Prefixed
     * Message (uncompressed), reusing {@link RescoreRequest#preparedContext()} when available.
     */
    public static byte[] encodeGrpcRequestFrame(RescoreRequest request) {
        byte[] prefix = (request.preparedContext() instanceof byte[] prepared)
            ? prepared
            : encodeRequestStaticPrefix(request.queryVector(), request.params());

        long[] ids = request.ids();
        float[] docScores = request.docScores();

        long idsPackedLen = 0L;
        long idsFieldLen = 0L;
        if (ids.length > 0) {
            for (long id : ids) {
                idsPackedLen += varint64Size(id);
            }
            if (idsPackedLen > MAX_MESSAGE_BYTES) {
                throw new RescoreProtocolException("Encoded ids exceed max size [" + MAX_MESSAGE_BYTES + "]");
            }
            idsFieldLen = 1L + varint32Size((int) idsPackedLen) + idsPackedLen;
        }

        long docScoresFieldLen = 0L;
        if (docScores != null && docScores.length > 0) {
            long docScoreBytes = (long) docScores.length * 4L;
            if (docScoreBytes > MAX_MESSAGE_BYTES) {
                throw new RescoreProtocolException("Encoded doc_scores exceed max size [" + MAX_MESSAGE_BYTES + "]");
            }
            docScoresFieldLen = 1L + varint32Size((int) docScoreBytes) + docScoreBytes;
        }

        long protoLenLong = (long) prefix.length + idsFieldLen + docScoresFieldLen;
        if (protoLenLong > MAX_MESSAGE_BYTES) {
            throw new RescoreProtocolException(
                "Encoded RescoreRequest [" + protoLenLong + "] exceeds max size [" + MAX_MESSAGE_BYTES + "]"
            );
        }
        int protoLen = (int) protoLenLong;

        byte[] frame = new byte[5 + protoLen];
        frame[0] = 0; // compressed = 0
        frame[1] = (byte) (protoLen >>> 24);
        frame[2] = (byte) (protoLen >>> 16);
        frame[3] = (byte) (protoLen >>> 8);
        frame[4] = (byte) protoLen;

        int pos = 5;
        if (prefix.length > 0) {
            System.arraycopy(prefix, 0, frame, pos, prefix.length);
            pos += prefix.length;
        }
        if (ids.length > 0) {
            pos = writeTag(frame, pos, 2, WIRE_LENGTH_DELIMITED);
            pos = writeVarint32(frame, pos, (int) idsPackedLen);
            for (long id : ids) {
                pos = writeVarint64(frame, pos, id);
            }
        }
        if (docScores != null && docScores.length > 0) {
            pos = writePackedFloatField(frame, pos, 3, docScores);
        }
        assert pos == frame.length;
        return frame;
    }

    /**
     * Decodes a single 5-byte gRPC Length-Prefixed Message frame into {@link RescoreResponse}.
     */
    public static RescoreResponse decodeGrpcResponseFrame(byte[] frame, int length) {
        if (length < 5) {
            throw new RescoreProtocolException("Truncated gRPC frame: expected at least 5 bytes, got [" + length + "]");
        }
        int compressed = frame[0] & 0xFF;
        if (compressed != 0) {
            throw new RescoreProtocolException("Unsupported compressed gRPC response frame (flag=" + compressed + ")");
        }
        int msgLen = ((frame[1] & 0xFF) << 24)
            | ((frame[2] & 0xFF) << 16)
            | ((frame[3] & 0xFF) << 8)
            | (frame[4] & 0xFF);
        if (msgLen < 0 || msgLen > MAX_MESSAGE_BYTES) {
            throw new RescoreProtocolException("gRPC response message size [" + msgLen + "] exceeds maximum [" + MAX_MESSAGE_BYTES + "]");
        }
        if (5 + msgLen != length) {
            throw new RescoreProtocolException(
                "gRPC response frame size mismatch: header declares [" + msgLen + "] bytes but received [" + (length - 5) + "] bytes"
            );
        }
        return decodeResponse(frame, 5, msgLen);
    }

    public static byte[] encodeRequest(RescoreRequest request) {
        byte[] frame = encodeGrpcRequestFrame(request);
        return Arrays.copyOfRange(frame, 5, frame.length);
    }

    public static RescoreResponse decodeResponse(byte[] buf, int offset, int length) {
        if (length < 0 || offset < 0 || offset > buf.length - length) {
            throw new RescoreProtocolException("Invalid RescoreResponse slice bounds");
        }
        int pos = offset;
        int end = offset + length;

        float[] scores = null;
        int scoresLen = 0;
        int[] missing = null;
        int missingLen = 0;
        boolean partial = false;
        String warning = null;
        long engineTookUs = 0L;

        while (pos < end) {
            long tagVal = readVarint64(buf, pos, end);
            pos = nextPosAfterVarint(buf, pos, end);
            if (tagVal <= 0L || tagVal > 0xFFFF_FFFFL) {
                throw new RescoreProtocolException("Invalid protobuf tag [" + tagVal + "]");
            }
            int fieldNumber = (int) (tagVal >>> 3);
            int wireType = (int) (tagVal & 0x7L);
            if (fieldNumber <= 0) {
                throw new RescoreProtocolException("Invalid protobuf field number [" + fieldNumber + "]");
            }

            switch (fieldNumber) {
                case 1 -> { // repeated float scores
                    if (wireType == WIRE_LENGTH_DELIMITED) {
                        int subLen = readLength(buf, pos, end);
                        pos = nextPosAfterVarint(buf, pos, end);
                        if ((subLen & 3) != 0) {
                            throw new RescoreProtocolException("Packed scores byte length [" + subLen + "] is not a multiple of 4");
                        }
                        int count = subLen >>> 2;
                        if (scores == null) {
                            scores = new float[count];
                        } else if (scoresLen + count > scores.length) {
                            scores = Arrays.copyOf(scores, Math.max(scoresLen + count, Math.max(16, scores.length * 2)));
                        }
                        int subEnd = pos + subLen;
                        while (pos < subEnd) {
                            scores[scoresLen++] = Float.intBitsToFloat(readFixed32LE(buf, pos));
                            pos += 4;
                        }
                    } else if (wireType == WIRE_FIXED32) {
                        if (pos + 4 > end) {
                            throw new RescoreProtocolException("Truncated fixed32 score in RescoreResponse");
                        }
                        if (scores == null) {
                            scores = new float[16];
                        } else if (scoresLen == scores.length) {
                            scores = Arrays.copyOf(scores, Math.max(16, scores.length * 2));
                        }
                        scores[scoresLen++] = Float.intBitsToFloat(readFixed32LE(buf, pos));
                        pos += 4;
                    } else {
                        throw new RescoreProtocolException("Unexpected wire type [" + wireType + "] for RescoreResponse.scores");
                    }
                }
                case 2 -> { // repeated int32 missing_indices
                    if (wireType == WIRE_LENGTH_DELIMITED) {
                        int subLen = readLength(buf, pos, end);
                        pos = nextPosAfterVarint(buf, pos, end);
                        int subEnd = pos + subLen;
                        while (pos < subEnd) {
                            int idx = (int) readVarint64(buf, pos, subEnd);
                            pos = nextPosAfterVarint(buf, pos, subEnd);
                            if (missing == null) {
                                missing = new int[16];
                            } else if (missingLen == missing.length) {
                                missing = Arrays.copyOf(missing, missing.length * 2);
                            }
                            missing[missingLen++] = idx;
                        }
                    } else if (wireType == WIRE_VARINT) {
                        int idx = (int) readVarint64(buf, pos, end);
                        pos = nextPosAfterVarint(buf, pos, end);
                        if (missing == null) {
                            missing = new int[16];
                        } else if (missingLen == missing.length) {
                            missing = Arrays.copyOf(missing, missing.length * 2);
                        }
                        missing[missingLen++] = idx;
                    } else {
                        throw new RescoreProtocolException("Unexpected wire type [" + wireType + "] for RescoreResponse.missing_indices");
                    }
                }
                case 3 -> { // bool partial
                    if (wireType != WIRE_VARINT) {
                        throw new RescoreProtocolException("Unexpected wire type [" + wireType + "] for RescoreResponse.partial");
                    }
                    partial = readVarint64(buf, pos, end) != 0L;
                    pos = nextPosAfterVarint(buf, pos, end);
                }
                case 4 -> { // string warning
                    if (wireType != WIRE_LENGTH_DELIMITED) {
                        throw new RescoreProtocolException("Unexpected wire type [" + wireType + "] for RescoreResponse.warning");
                    }
                    int subLen = readLength(buf, pos, end);
                    pos = nextPosAfterVarint(buf, pos, end);
                    int decodeLen = Math.min(subLen, MAX_WARNING_BYTES);
                    warning = new String(buf, pos, decodeLen, StandardCharsets.UTF_8);
                    pos += subLen;
                }
                case 5 -> { // int64 engine_took_us
                    if (wireType != WIRE_VARINT) {
                        throw new RescoreProtocolException("Unexpected wire type [" + wireType + "] for RescoreResponse.engine_took_us");
                    }
                    engineTookUs = readVarint64(buf, pos, end);
                    pos = nextPosAfterVarint(buf, pos, end);
                }
                default -> pos = skipUnknownField(buf, pos, end, wireType);
            }
        }

        float[] finalScores = scores == null
            ? EMPTY_FLOATS
            : (scoresLen == scores.length ? scores : Arrays.copyOf(scores, scoresLen));
        int[] finalMissing = missing == null ? RescoreResponse.EMPTY_INT_ARRAY : Arrays.copyOf(missing, missingLen);
        return new RescoreResponse(finalScores, finalMissing, partial, warning, engineTookUs);
    }

    private static int writePackedFloatField(byte[] out, int pos, int fieldNumber, float[] values) {
        pos = writeTag(out, pos, fieldNumber, WIRE_LENGTH_DELIMITED);
        pos = writeVarint32(out, pos, values.length * 4);
        for (float f : values) {
            int bits = Float.floatToRawIntBits(f);
            out[pos++] = (byte) bits;
            out[pos++] = (byte) (bits >>> 8);
            out[pos++] = (byte) (bits >>> 16);
            out[pos++] = (byte) (bits >>> 24);
        }
        return pos;
    }

    private static int paramValueSize(ParamValue pv, @Nullable byte[] strBytes) {
        return switch (pv.kind()) {
            case STRING -> 1 + varint32Size(strBytes.length) + strBytes.length;
            case INT64 -> 1 + varint64Size(pv.int64Value());
            case DOUBLE -> 1 + 8;
            case BOOL -> 1 + 1;
        };
    }

    private static int writeParamValue(byte[] out, int pos, ParamValue pv, @Nullable byte[] strBytes) {
        return switch (pv.kind()) {
            case STRING -> {
                pos = writeTag(out, pos, 1, WIRE_LENGTH_DELIMITED);
                pos = writeVarint32(out, pos, strBytes.length);
                System.arraycopy(strBytes, 0, out, pos, strBytes.length);
                yield pos + strBytes.length;
            }
            case INT64 -> {
                pos = writeTag(out, pos, 2, WIRE_VARINT);
                yield writeVarint64(out, pos, pv.int64Value());
            }
            case DOUBLE -> {
                pos = writeTag(out, pos, 3, WIRE_FIXED64);
                yield writeFixed64LE(out, pos, Double.doubleToRawLongBits(pv.doubleValue()));
            }
            case BOOL -> {
                pos = writeTag(out, pos, 4, WIRE_VARINT);
                out[pos++] = (byte) (pv.boolValue() ? 1 : 0);
                yield pos;
            }
        };
    }

    private static int writeTag(byte[] out, int pos, int fieldNumber, int wireType) {
        return writeVarint32(out, pos, (fieldNumber << 3) | wireType);
    }

    private static int writeVarint32(byte[] out, int pos, int value) {
        int v = value;
        while ((v & ~0x7F) != 0) {
            out[pos++] = (byte) ((v & 0x7F) | 0x80);
            v >>>= 7;
        }
        out[pos++] = (byte) v;
        return pos;
    }

    private static int writeVarint64(byte[] out, int pos, long value) {
        long v = value;
        while ((v & ~0x7FL) != 0L) {
            out[pos++] = (byte) (((int) v & 0x7F) | 0x80);
            v >>>= 7;
        }
        out[pos++] = (byte) v;
        return pos;
    }

    private static int writeFixed64LE(byte[] out, int pos, long v) {
        out[pos++] = (byte) v;
        out[pos++] = (byte) (v >>> 8);
        out[pos++] = (byte) (v >>> 16);
        out[pos++] = (byte) (v >>> 24);
        out[pos++] = (byte) (v >>> 32);
        out[pos++] = (byte) (v >>> 40);
        out[pos++] = (byte) (v >>> 48);
        out[pos++] = (byte) (v >>> 56);
        return pos;
    }

    private static int skipUnknownField(byte[] buf, int pos, int end, int wireType) {
        return switch (wireType) {
            case WIRE_VARINT -> nextPosAfterVarint(buf, pos, end);
            case WIRE_FIXED64 -> {
                if (pos + 8 > end) {
                    throw new RescoreProtocolException("Truncated fixed64 unknown field in RescoreResponse");
                }
                yield pos + 8;
            }
            case WIRE_LENGTH_DELIMITED -> {
                int len = readLength(buf, pos, end);
                int next = nextPosAfterVarint(buf, pos, end);
                yield next + len;
            }
            case WIRE_FIXED32 -> {
                if (pos + 4 > end) {
                    throw new RescoreProtocolException("Truncated fixed32 unknown field in RescoreResponse");
                }
                yield pos + 4;
            }
            default -> throw new RescoreProtocolException("Unsupported protobuf wire type [" + wireType + "]");
        };
    }

    private static int readLength(byte[] buf, int pos, int end) {
        long v = readVarint64(buf, pos, end);
        int after = nextPosAfterVarint(buf, pos, end);
        if (v < 0L || v > end - after) {
            throw new RescoreProtocolException("Invalid length-delimited field length [" + v + "] (remaining=" + (end - after) + ")");
        }
        return (int) v;
    }

    private static long readVarint64(byte[] buf, int pos, int end) {
        long result = 0L;
        int shift = 0;
        while (shift < 64) {
            if (pos >= end) {
                throw new RescoreProtocolException("Truncated varint in RescoreResponse");
            }
            int b = buf[pos++] & 0xFF;
            result |= ((long) (b & 0x7F)) << shift;
            if ((b & 0x80) == 0) {
                return result;
            }
            shift += 7;
        }
        throw new RescoreProtocolException("Malformed varint (>10 bytes) in RescoreResponse");
    }

    private static int nextPosAfterVarint(byte[] buf, int pos, int end) {
        int limit = Math.min(end, pos + 10);
        int p = pos;
        while (p < limit) {
            if ((buf[p++] & 0x80) == 0) {
                return p;
            }
        }
        throw new RescoreProtocolException("Malformed or truncated varint in RescoreResponse");
    }

    private static int readFixed32LE(byte[] buf, int pos) {
        return (buf[pos] & 0xFF)
            | ((buf[pos + 1] & 0xFF) << 8)
            | ((buf[pos + 2] & 0xFF) << 16)
            | ((buf[pos + 3] & 0xFF) << 24);
    }

    private static int varint32Size(int v) {
        if ((v & ~0x7F) == 0) return 1;
        if ((v & ~0x3FFF) == 0) return 2;
        if ((v & ~0x1F_FFFF) == 0) return 3;
        if ((v & ~0x0FFF_FFFF) == 0) return 4;
        return 5;
    }

    private static int varint64Size(long v) {
        if (v < 0L) return 10;
        int size = 1;
        while ((v & ~0x7FL) != 0L) {
            v >>>= 7;
            size++;
        }
        return size;
    }
}
