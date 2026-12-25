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

import org.elasticsearch.plugin.externalknn.rescore.model.ParamValue;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreRequest;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreProtocolException;
import org.elasticsearch.test.ESTestCase;

import java.io.ByteArrayOutputStream;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Unit tests for {@link RescoreProtoCodec} verifying Proto3 binary wire encoding/decoding,
 * packed/unpacked compatibility, signed {@code int64} IDs, all {@link ParamValue} kinds,
 * forward-compatible unknown field skipping, and malformed gRPC LPM rejection.
 */
public class RescoreProtoCodecTests extends ESTestCase {

    public void testRequestRoundTripWithAllParamTypesAndSignedInt64() {
        Map<String, ParamValue> params = new LinkedHashMap<>();
        params.put("collection", ParamValue.ofString("catalog"));
        params.put("empty_str", ParamValue.ofString(""));
        params.put("top_k", ParamValue.ofInt64(0L));
        params.put("neg_long", ParamValue.ofInt64(-9_876_543_210L));
        params.put("alpha", ParamValue.ofDouble(-0.35d));
        params.put("normalize", ParamValue.ofBool(false));
        params.put("boost", ParamValue.ofBool(true));

        RescoreRequest req = new RescoreRequest(
            new float[] { 0.125f, -0.75f, 1.0f },
            new long[] { 0L, 42L, -1L, Long.MAX_VALUE },
            new float[] { 12.5f, 9.25f, 4.0f, 1.5f },
            params,
            "catalog",
            3
        );

        byte[] grpcFrame = RescoreProtoCodec.encodeGrpcRequestFrame(req);
        assertEquals(0, grpcFrame[0]); // uncompressed
        MockGrpcRescoreServer.DecodedRequest decoded = MockGrpcRescoreServer.decodeGrpcRequestFrame(grpcFrame, Map.of());

        assertArrayEquals(new float[] { 0.125f, -0.75f, 1.0f }, decoded.queryVector(), 0.0f);
        assertArrayEquals(new long[] { 0L, 42L, -1L, Long.MAX_VALUE }, decoded.ids());
        assertArrayEquals(new float[] { 12.5f, 9.25f, 4.0f, 1.5f }, decoded.docScores(), 0.0f);
        assertEquals(params, decoded.params());

        // Verify pre-encoded static prefix produces identical wire semantics
        byte[] prefix = RescoreProtoCodec.encodeRequestStaticPrefix(req.queryVector(), req.params());
        RescoreRequest preparedReq = new RescoreRequest(
            req.queryVector(),
            req.ids(),
            req.docScores(),
            req.params(),
            req.indexName(),
            req.shardId(),
            prefix
        );
        byte[] preparedFrame = RescoreProtoCodec.encodeGrpcRequestFrame(preparedReq);
        assertArrayEquals(grpcFrame, preparedFrame);
    }

    public void testResponseDecodePackedUnpackedAndUnknownFieldSkip() {
        RescoreResponse expected = new RescoreResponse(
            new float[] { 0.95f, -0.45f, 0.0f },
            new int[] { 2 },
            true,
            "partial shard cache",
            1842L
        );
        byte[] grpcFrame = MockGrpcRescoreServer.encodeGrpcResponseFrame(expected);
        RescoreResponse decoded = RescoreProtoCodec.decodeGrpcResponseFrame(grpcFrame, grpcFrame.length);

        assertArrayEquals(expected.scores(), decoded.scores(), 0.0f);
        assertArrayEquals(expected.missingIndices(), decoded.missingIndices());
        assertTrue(decoded.partial());
        assertEquals("partial shard cache", decoded.warning());
        assertEquals(1842L, decoded.engineTookUs());

        // Also test unpacked float (field 1 wire type 5) + unpacked int32 (field 2 wire type 0) + unknown fields 99/100/101
        ByteArrayOutputStream proto = new ByteArrayOutputStream();
        // field 1 unpacked fixed32 = 0.75f
        proto.write((1 << 3) | 5);
        int bits = Float.floatToRawIntBits(0.75f);
        proto.write(bits & 0xFF);
        proto.write((bits >>> 8) & 0xFF);
        proto.write((bits >>> 16) & 0xFF);
        proto.write((bits >>> 24) & 0xFF);
        // field 2 unpacked varint = 0
        proto.write((2 << 3) | 0);
        proto.write(0);
        // unknown field 15 wire type 0 (varint)
        proto.write((15 << 3) | 0);
        proto.write(123);
        // unknown field 14 wire type 2 (length-delimited "abc")
        proto.write((14 << 3) | 2);
        proto.write(3);
        proto.write('a');
        proto.write('b');
        proto.write('c');
        // unknown field 13 wire type 1 (fixed64)
        proto.write((13 << 3) | 1);
        for (int i = 0; i < 8; i++) proto.write(i);

        byte[] raw = proto.toByteArray();
        RescoreResponse unpacked = RescoreProtoCodec.decodeResponse(raw, 0, raw.length);
        assertArrayEquals(new float[] { 0.75f }, unpacked.scores(), 0.0f);
        assertArrayEquals(new int[] { 0 }, unpacked.missingIndices());
    }

    public void testRejectsCompressedTruncatedAndLengthMismatchFrames() {
        expectThrows(RescoreProtocolException.class, () -> RescoreProtoCodec.decodeGrpcResponseFrame(new byte[] { 0, 0, 0 }, 3));
        expectThrows(RescoreProtocolException.class, () -> RescoreProtoCodec.decodeGrpcResponseFrame(new byte[] { 1, 0, 0, 0, 0 }, 5));
        expectThrows(RescoreProtocolException.class, () -> RescoreProtoCodec.decodeGrpcResponseFrame(new byte[] { 0, 0, 0, 0, 10 }, 5));

        // Empty packed field 1 followed by unpacked fixed32 field 1 must not throw ArrayIndexOutOfBoundsException
        int bits = Float.floatToRawIntBits(0.625f);
        byte[] emptyPackedThenUnpacked = new byte[] {
            0x0A, 0x00, // field 1 packed length 0
            0x0D, (byte) bits, (byte) (bits >>> 8), (byte) (bits >>> 16), (byte) (bits >>> 24) // field 1 unpacked fixed32
        };
        RescoreResponse decoded = RescoreProtoCodec.decodeResponse(emptyPackedThenUnpacked, 0, emptyPackedThenUnpacked.length);
        assertArrayEquals(new float[] { 0.625f }, decoded.scores(), 0.0f);

        // >32-bit varint tag aliasing field 1 must be rejected
        byte[] overflowTag = new byte[] { (byte) 0x8A, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x01, 0x00 };
        expectThrows(RescoreProtocolException.class, () -> RescoreProtoCodec.decodeResponse(overflowTag, 0, overflowTag.length));
    }
}
