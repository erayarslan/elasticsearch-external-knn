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

import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreProtocolException;
import org.elasticsearch.test.ESTestCase;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Unit tests for {@link HpackCodec} verifying RFC 7541 static table, Huffman codec,
 * gRPC request header encoding, percent-decoding, and dynamic-table rejection.
 */
public class HpackCodecTests extends ESTestCase {

    public void testEncodeDecodeGrpcRequestHeaders() {
        byte[] block = HpackCodec.encodeGrpcRequestHeaders(
            true,
            "rescore.internal:50051",
            AsyncHttp2GrpcClient.RESCORE_GRPC_PATH,
            75L,
            "catalog",
            7,
            "authorization",
            "Bearer secret-token"
        );
        List<HpackCodec.Header> decoded = HpackCodec.decodeHeaderBlock(block, 0, block.length);
        assertEquals(new HpackCodec.Header(":method", "POST"), decoded.get(0));
        assertEquals(new HpackCodec.Header(":scheme", "https"), decoded.get(1));
        assertEquals(new HpackCodec.Header(":path", AsyncHttp2GrpcClient.RESCORE_GRPC_PATH), decoded.get(2));
        assertEquals(new HpackCodec.Header(":authority", "rescore.internal:50051"), decoded.get(3));
        assertEquals(new HpackCodec.Header("content-type", "application/grpc"), decoded.get(4));
        assertEquals(new HpackCodec.Header("te", "trailers"), decoded.get(5));
        assertEquals(new HpackCodec.Header("grpc-accept-encoding", "identity"), decoded.get(6));
        assertEquals(new HpackCodec.Header("authorization", "Bearer secret-token"), decoded.get(7));
        assertEquals(new HpackCodec.Header("grpc-timeout", "75m"), decoded.get(8));
        assertEquals(new HpackCodec.Header("x-es-index", "catalog"), decoded.get(9));
        assertEquals(new HpackCodec.Header("x-es-shard-id", "7"), decoded.get(10));
    }

    public void testRfc7541HuffmanRoundTripAndVector() {
        // RFC 7541 Appendix C.4.1: "www.example.com" -> f1e3 c2e5 f23a 6ba0 ab90 f4ff
        byte[] rfcEncoded = new byte[] {
            (byte) 0xf1, (byte) 0xe3, (byte) 0xc2, (byte) 0xe5,
            (byte) 0xf2, (byte) 0x3a, (byte) 0x6b, (byte) 0xa0,
            (byte) 0xab, (byte) 0x90, (byte) 0xf4, (byte) 0xff
        };
        assertEquals("www.example.com", new String(HpackCodec.decodeHuffman(rfcEncoded, 0, rfcEncoded.length), StandardCharsets.ISO_8859_1));
        assertArrayEquals(rfcEncoded, HpackCodec.encodeHuffman("www.example.com".getBytes(StandardCharsets.ISO_8859_1)));

        String sample = "application/grpc+proto; invalid vector dims [768] != [512] %20 ok!";
        byte[] huff = HpackCodec.encodeHuffman(sample.getBytes(StandardCharsets.ISO_8859_1));
        assertEquals(sample, new String(HpackCodec.decodeHuffman(huff, 0, huff.length), StandardCharsets.ISO_8859_1));
    }

    public void testPercentDecodeAndDynamicTableRejection() {
        assertEquals("invalid dim: 512 != 768", HpackCodec.percentDecodeGrpcMessage("invalid%20dim%3A%20512%20!=%20768"));
        // Dynamic table size update to 0 is allowed (0x20)
        assertTrue(HpackCodec.decodeHeaderBlock(new byte[] { 0x20 }, 0, 1).isEmpty());
        // Dynamic table size update > 0 must be rejected (0x21 = size 1)
        expectThrows(RescoreProtocolException.class, () -> HpackCodec.decodeHeaderBlock(new byte[] { 0x21 }, 0, 1));
        // Indexed entry 62 (first dynamic index) must be rejected (0x80 | 62 = 0xBE)
        expectThrows(RescoreProtocolException.class, () -> HpackCodec.decodeHeaderBlock(new byte[] { (byte) 0xBE }, 0, 1));
        // 32-bit overflow wraparound in Dynamic Table Size Update (2^32) must be rejected
        byte[] overflowSizeUpdate = new byte[] { 0x3F, (byte) 0xE1, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x0F };
        expectThrows(RescoreProtocolException.class, () -> HpackCodec.decodeHeaderBlock(overflowSizeUpdate, 0, overflowSizeUpdate.length));
        // Mid-block Dynamic Table Size Update after header field violates RFC 7541 §4.2
        byte[] midBlockUpdate = new byte[] { (byte) (0x80 | 8), 0x20 };
        expectThrows(RescoreProtocolException.class, () -> HpackCodec.decodeHeaderBlock(midBlockUpdate, 0, midBlockUpdate.length));
        // Non-ASCII index names must be percent-encoded into valid ASCII metadata
        byte[] utf8Block = HpackCodec.encodeGrpcRequestHeaders(
            false,
            "127.0.0.1:50051",
            AsyncHttp2GrpcClient.RESCORE_GRPC_PATH,
            50L,
            "ürün_日本語",
            0,
            null,
            null
        );
        List<HpackCodec.Header> utf8Headers = HpackCodec.decodeHeaderBlock(utf8Block, 0, utf8Block.length);
        String encodedIdx = utf8Headers.stream().filter(h -> "x-es-index".equals(h.name())).findFirst().orElseThrow().value();
        for (int i = 0; i < encodedIdx.length(); i++) {
            assertTrue("Expected printable ASCII metadata", encodedIdx.charAt(i) >= 0x20 && encodedIdx.charAt(i) <= 0x7E);
        }
    }
}
