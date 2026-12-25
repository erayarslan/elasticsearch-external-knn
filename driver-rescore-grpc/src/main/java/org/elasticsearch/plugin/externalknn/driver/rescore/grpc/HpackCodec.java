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
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreProtocolException;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Zero-dependency RFC 7541 HPACK encoder/decoder tailored for stateless HTTP/2 gRPC clients
 * advertising {@code SETTINGS_HEADER_TABLE_SIZE = 0}.
 *
 * <p>Advertising {@code SETTINGS_HEADER_TABLE_SIZE = 0} legally prevents compliant servers from
 * referencing any dynamic table index, so inbound decoding requires only the immutable 61-entry
 * RFC 7541 Appendix A static table and Appendix B canonical Huffman decoder.
 */
final class HpackCodec {

    record Header(String name, String value) {}

    private static final int MAX_HEADER_BLOCK_HEADERS = 256;
    private static final int MAX_HEADER_STRING_BYTES = 16 * 1024;

    // RFC 7541 Appendix A: 1-based Static Table (index 0 unused)
    private static final String[][] STATIC_TABLE = {
        null,
        { ":authority", "" },
        { ":method", "GET" },
        { ":method", "POST" },
        { ":path", "/" },
        { ":path", "/index.html" },
        { ":scheme", "http" },
        { ":scheme", "https" },
        { ":status", "200" },
        { ":status", "204" },
        { ":status", "206" },
        { ":status", "304" },
        { ":status", "400" },
        { ":status", "404" },
        { ":status", "500" },
        { "accept-charset", "" },
        { "accept-encoding", "gzip, deflate" },
        { "accept-language", "" },
        { "accept-ranges", "" },
        { "accept", "" },
        { "access-control-allow-origin", "" },
        { "age", "" },
        { "allow", "" },
        { "authorization", "" },
        { "cache-control", "" },
        { "content-disposition", "" },
        { "content-encoding", "" },
        { "content-language", "" },
        { "content-length", "" },
        { "content-location", "" },
        { "content-range", "" },
        { "content-type", "" },
        { "cookie", "" },
        { "date", "" },
        { "etag", "" },
        { "expect", "" },
        { "expires", "" },
        { "from", "" },
        { "host", "" },
        { "if-match", "" },
        { "if-modified-since", "" },
        { "if-none-match", "" },
        { "if-range", "" },
        { "if-unmodified-since", "" },
        { "last-modified", "" },
        { "link", "" },
        { "location", "" },
        { "max-forwards", "" },
        { "proxy-authenticate", "" },
        { "proxy-authorization", "" },
        { "range", "" },
        { "referer", "" },
        { "refresh", "" },
        { "retry-after", "" },
        { "server", "" },
        { "set-cookie", "" },
        { "strict-transport-security", "" },
        { "transfer-encoding", "" },
        { "user-agent", "" },
        { "vary", "" },
        { "via", "" },
        { "www-authenticate", "" }
    };

    // RFC 7541 Appendix B: Canonical Huffman codes (256 byte symbols)
    private static final int[] HUFFMAN_CODES = {
        0x1ff8, 0x7fffd8, 0xfffffe2, 0xfffffe3, 0xfffffe4, 0xfffffe5, 0xfffffe6, 0xfffffe7,
        0xfffffe8, 0xffffea, 0x3ffffffc, 0xfffffe9, 0xfffffea, 0x3ffffffd, 0xfffffeb, 0xfffffec,
        0xfffffed, 0xfffffee, 0xfffffef, 0xffffff0, 0xffffff1, 0xffffff2, 0x3ffffffe, 0xffffff3,
        0xffffff4, 0xffffff5, 0xffffff6, 0xffffff7, 0xffffff8, 0xffffff9, 0xffffffa, 0xffffffb,
        0x14, 0x3f8, 0x3f9, 0xffa, 0x1ff9, 0x15, 0xf8, 0x7fa,
        0x3fa, 0x3fb, 0xf9, 0x7fb, 0xfa, 0x16, 0x17, 0x18,
        0x0, 0x1, 0x2, 0x19, 0x1a, 0x1b, 0x1c, 0x1d,
        0x1e, 0x1f, 0x5c, 0xfb, 0x7ffc, 0x20, 0xffb, 0x3fc,
        0x1ffa, 0x21, 0x5d, 0x5e, 0x5f, 0x60, 0x61, 0x62,
        0x63, 0x64, 0x65, 0x66, 0x67, 0x68, 0x69, 0x6a,
        0x6b, 0x6c, 0x6d, 0x6e, 0x6f, 0x70, 0x71, 0x72,
        0xfc, 0x73, 0xfd, 0x1ffb, 0x7fff0, 0x1ffc, 0x3ffc, 0x22,
        0x7ffd, 0x3, 0x23, 0x4, 0x24, 0x5, 0x25, 0x26,
        0x27, 0x6, 0x74, 0x75, 0x28, 0x29, 0x2a, 0x7,
        0x2b, 0x76, 0x2c, 0x8, 0x9, 0x2d, 0x77, 0x78,
        0x79, 0x7a, 0x7b, 0x7ffe, 0x7fc, 0x3ffd, 0x1ffd, 0xffffffc,
        0xfffe6, 0x3fffd2, 0xfffe7, 0xfffe8, 0x3fffd3, 0x3fffd4, 0x3fffd5, 0x7fffd9,
        0x3fffd6, 0x7fffda, 0x7fffdb, 0x7fffdc, 0x7fffdd, 0x7fffde, 0xffffeb, 0x7fffdf,
        0xffffec, 0xffffed, 0x3fffd7, 0x7fffe0, 0xffffee, 0x7fffe1, 0x7fffe2, 0x7fffe3,
        0x7fffe4, 0x1fffdc, 0x3fffd8, 0x7fffe5, 0x3fffd9, 0x7fffe6, 0x7fffe7, 0xffffef,
        0x3fffda, 0x1fffdd, 0xfffe9, 0x3fffdb, 0x3fffdc, 0x7fffe8, 0x7fffe9, 0x1fffde,
        0x7fffea, 0x3fffdd, 0x3fffde, 0xfffff0, 0x1fffdf, 0x3fffdf, 0x7fffeb, 0x7fffec,
        0x1fffe0, 0x1fffe1, 0x3fffe0, 0x1fffe2, 0x7fffed, 0x3fffe1, 0x7fffee, 0x7fffef,
        0xfffea, 0x3fffe2, 0x3fffe3, 0x3fffe4, 0x7ffff0, 0x3fffe5, 0x3fffe6, 0x7ffff1,
        0x3ffffe0, 0x3ffffe1, 0xfffeb, 0x7fff1, 0x3fffe7, 0x7ffff2, 0x3fffe8, 0x1ffffec,
        0x3ffffe2, 0x3ffffe3, 0x3ffffe4, 0x7ffffde, 0x7ffffdf, 0x3ffffe5, 0xfffff1, 0x1ffffed,
        0x7fff2, 0x1fffe3, 0x3ffffe6, 0x7ffffe0, 0x7ffffe1, 0x3ffffe7, 0x7ffffe2, 0xfffff2,
        0x1fffe4, 0x1fffe5, 0x3ffffe8, 0x3ffffe9, 0xffffffd, 0x7ffffe3, 0x7ffffe4, 0x7ffffe5,
        0xfffec, 0xfffff3, 0xfffed, 0x1fffe6, 0x3fffe9, 0x1fffe7, 0x1fffe8, 0x7ffff3,
        0x3fffea, 0x3fffeb, 0x1ffffee, 0x1ffffef, 0xfffff4, 0xfffff5, 0x3ffffea, 0x7ffff4,
        0x3ffffeb, 0x7ffffe6, 0x3ffffec, 0x3ffffed, 0x7ffffe7, 0x7ffffe8, 0x7ffffe9, 0x7ffffea,
        0x7ffffeb, 0xffffffe, 0x7ffffec, 0x7ffffed, 0x7ffffee, 0x7ffffef, 0x7fffff0, 0x3ffffee
    };

    private static final int[] HUFFMAN_LENGTHS = {
        13, 23, 28, 28, 28, 28, 28, 28, 28, 24, 30, 28, 28, 30, 28, 28,
        28, 28, 28, 28, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 28,
        6, 10, 10, 12, 13, 6, 8, 11, 10, 10, 8, 11, 8, 6, 6, 6,
        5, 5, 5, 6, 6, 6, 6, 6, 6, 6, 7, 8, 15, 6, 12, 10,
        13, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7,
        7, 7, 7, 7, 7, 7, 7, 7, 8, 7, 8, 13, 19, 13, 14, 6,
        15, 5, 6, 5, 6, 5, 6, 6, 6, 5, 7, 7, 6, 6, 6, 5,
        6, 7, 6, 5, 5, 6, 7, 7, 7, 7, 7, 15, 11, 14, 13, 28,
        20, 22, 20, 20, 22, 22, 22, 23, 22, 23, 23, 23, 23, 23, 24, 23,
        24, 24, 22, 23, 24, 23, 23, 23, 23, 21, 22, 23, 22, 23, 23, 24,
        22, 21, 20, 22, 22, 23, 23, 21, 23, 22, 22, 24, 21, 22, 23, 23,
        21, 21, 22, 21, 23, 22, 23, 23, 20, 22, 22, 22, 23, 22, 22, 23,
        26, 26, 20, 19, 22, 23, 22, 25, 26, 26, 26, 27, 27, 26, 24, 25,
        19, 21, 26, 27, 27, 26, 27, 24, 21, 21, 26, 26, 28, 27, 27, 27,
        20, 24, 20, 21, 22, 21, 21, 23, 22, 22, 25, 25, 24, 24, 26, 23,
        26, 27, 26, 26, 27, 27, 27, 27, 27, 28, 27, 27, 27, 27, 27, 26
    };

    private static final class HuffmanNode {
        HuffmanNode left;
        HuffmanNode right;
        int symbol = -1;
    }

    private static final HuffmanNode HUFFMAN_ROOT = buildHuffmanTree();

    private static HuffmanNode buildHuffmanTree() {
        HuffmanNode root = new HuffmanNode();
        for (int sym = 0; sym < 256; sym++) {
            int code = HUFFMAN_CODES[sym];
            int len = HUFFMAN_LENGTHS[sym];
            HuffmanNode cur = root;
            for (int bit = len - 1; bit >= 0; bit--) {
                if (((code >>> bit) & 1) == 0) {
                    if (cur.left == null) {
                        cur.left = new HuffmanNode();
                    }
                    cur = cur.left;
                } else {
                    if (cur.right == null) {
                        cur.right = new HuffmanNode();
                    }
                    cur = cur.right;
                }
            }
            cur.symbol = sym;
        }
        return root;
    }

    private static final byte[] HDR_GRPC_TIMEOUT_NAME = encodeNewNamePrefix("grpc-timeout");
    private static final byte[] HDR_ES_INDEX_NAME = encodeNewNamePrefix("x-es-index");
    private static final byte[] HDR_ES_SHARD_ID_NAME = encodeNewNamePrefix("x-es-shard-id");

    private static byte[] encodeNewNamePrefix(String name) {
        OutBuf out = new OutBuf(name.length() + 4);
        out.writeByte(0x00);
        writeRawString(out, name);
        return out.toByteArray();
    }

    private HpackCodec() {}

    /**
     * Pre-encodes the connection/endpoint-invariant unary gRPC request headers (pseudo-headers,
     * {@code content-type}, {@code te}, {@code grpc-accept-encoding}, and optional never-indexed auth)
     * so per-RPC header encoding only appends {@code grpc-timeout}, {@code x-es-index}, and
     * {@code x-es-shard-id}.
     */
    static byte[] encodeGrpcRequestHeaderPrefix(
        boolean tls,
        String authority,
        String path,
        @Nullable String authHeaderName,
        @Nullable String authHeaderValue
    ) {
        OutBuf out = new OutBuf(192);
        // :method: POST (static index 3)
        out.writeByte(0x80 | 3);
        // :scheme: http (6) or https (7)
        out.writeByte(0x80 | (tls ? 7 : 6));
        // :path (static name index 4, literal without indexing: 0x00 | 4)
        writeLiteralIndexedName(out, 4, path, false);
        // :authority (static name index 1)
        writeLiteralIndexedName(out, 1, authority, false);
        // content-type: application/grpc (static name index 31)
        writeLiteralIndexedName(out, 31, "application/grpc", false);
        // te: trailers
        writeLiteralNewName(out, "te", "trailers", false);
        // grpc-accept-encoding: identity
        writeLiteralNewName(out, "grpc-accept-encoding", "identity", false);
        // Optional credentials (never indexed: 0x10 prefix)
        if (authHeaderName != null && authHeaderName.isEmpty() == false && authHeaderValue != null && authHeaderValue.isEmpty() == false) {
            String normalizedName = authHeaderName.toLowerCase(Locale.ROOT);
            validateHeaderToken("auth_header", normalizedName);
            validateHeaderValue("auth_value", authHeaderValue);
            if ("authorization".equals(normalizedName)) {
                writeLiteralIndexedName(out, 23, authHeaderValue, true);
            } else {
                writeLiteralNewName(out, normalizedName, authHeaderValue, true);
            }
        }
        return out.toByteArray();
    }

    /**
     * Encodes per-RPC variable headers onto a pre-encoded endpoint header prefix.
     */
    static byte[] encodeGrpcRequestHeadersWithPrefix(
        byte[] staticPrefix,
        long timeoutMillis,
        String indexName,
        int shardId
    ) {
        long clampedMs = Math.max(1L, timeoutMillis);
        String timeoutVal = clampedMs + "m";
        String safeIndex = sanitizeAsciiMetadataValue(indexName);
        String shardVal = Integer.toString(shardId);
        int est = staticPrefix.length
            + HDR_GRPC_TIMEOUT_NAME.length + timeoutVal.length() + 4
            + HDR_ES_INDEX_NAME.length + safeIndex.length() + 4
            + HDR_ES_SHARD_ID_NAME.length + shardVal.length() + 4;
        OutBuf out = new OutBuf(est);
        out.writeBytes(staticPrefix);
        out.writeBytes(HDR_GRPC_TIMEOUT_NAME);
        writeRawString(out, timeoutVal);
        out.writeBytes(HDR_ES_INDEX_NAME);
        writeRawString(out, safeIndex);
        out.writeBytes(HDR_ES_SHARD_ID_NAME);
        writeRawString(out, shardVal);
        return out.toByteArray();
    }

    /**
     * Encodes unary gRPC request headers using RFC 7541 static-table + literal-without-indexing
     * (and never-indexed for sensitive auth credentials).
     */
    static byte[] encodeGrpcRequestHeaders(
        boolean tls,
        String authority,
        String path,
        long timeoutMillis,
        String indexName,
        int shardId,
        @Nullable String authHeaderName,
        @Nullable String authHeaderValue
    ) {
        byte[] prefix = encodeGrpcRequestHeaderPrefix(tls, authority, path, authHeaderName, authHeaderValue);
        return encodeGrpcRequestHeadersWithPrefix(prefix, timeoutMillis, indexName, shardId);
    }

    /**
     * Decodes a complete HPACK header block (reassembled across HEADERS + CONTINUATION frames).
     */
    static List<Header> decodeHeaderBlock(byte[] block, int offset, int length) {
        List<Header> headers = new ArrayList<>(12);
        int[] cursor = { offset };
        int end = offset + length;

        boolean seenHeader = false;
        while (cursor[0] < end) {
            if (headers.size() >= MAX_HEADER_BLOCK_HEADERS) {
                throw new RescoreProtocolException("HPACK header block exceeds max headers [" + MAX_HEADER_BLOCK_HEADERS + "]");
            }
            int first = block[cursor[0]] & 0xFF;
            if ((first & 0x80) != 0) {
                seenHeader = true;
                // Indexed Header Field (1xxxxxxx)
                int index = decodeInt(block, cursor, end, 7);
                if (index <= 0 || index >= STATIC_TABLE.length) {
                    throw new RescoreProtocolException(
                        "HPACK indexed header [" + index + "] references dynamic table despite SETTINGS_HEADER_TABLE_SIZE=0"
                    );
                }
                headers.add(new Header(STATIC_TABLE[index][0], STATIC_TABLE[index][1]));
            } else if ((first & 0x40) != 0) {
                seenHeader = true;
                // Literal Header Field with Incremental Indexing (01xxxxxx)
                // With max dynamic table size 0, RFC 7541 §4.4 immediately evicts any entry, leaving table empty.
                int nameIdx = decodeInt(block, cursor, end, 6);
                String name = resolveName(block, cursor, end, nameIdx);
                String value = decodeString(block, cursor, end);
                headers.add(new Header(name, value));
            } else if ((first & 0x20) != 0) {
                // Dynamic Table Size Update (001xxxxx): RFC 7541 §4.2 requires it before any header field.
                if (seenHeader) {
                    throw new RescoreProtocolException(
                        "HPACK dynamic table size update encountered after header field (RFC 7541 §4.2 violation)"
                    );
                }
                int newSize = decodeInt(block, cursor, end, 5);
                if (newSize != 0) {
                    throw new RescoreProtocolException(
                        "Peer sent HPACK dynamic table size update [" + newSize + "] > 0 despite SETTINGS_HEADER_TABLE_SIZE=0"
                    );
                }
            } else {
                seenHeader = true;
                // Literal without Indexing (0000xxxx) or Never Indexed (0001xxxx)
                int nameIdx = decodeInt(block, cursor, end, 4);
                String name = resolveName(block, cursor, end, nameIdx);
                String value = decodeString(block, cursor, end);
                headers.add(new Header(name, value));
            }
        }
        return headers;
    }

    /**
     * Decodes a gRPC {@code grpc-message} header value per gRPC over HTTP/2 percent-encoding rules.
     */
    static String percentDecodeGrpcMessage(@Nullable String raw) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        if (raw.indexOf('%') < 0) {
            return raw;
        }
        byte[] bytes = raw.getBytes(StandardCharsets.ISO_8859_1);
        byte[] out = new byte[bytes.length];
        int outLen = 0;
        for (int i = 0; i < bytes.length; i++) {
            if (bytes[i] == '%' && i + 2 < bytes.length) {
                int hi = hexDigit(bytes[i + 1]);
                int lo = hexDigit(bytes[i + 2]);
                if (hi >= 0 && lo >= 0) {
                    out[outLen++] = (byte) ((hi << 4) | lo);
                    i += 2;
                    continue;
                }
            }
            out[outLen++] = bytes[i];
        }
        return new String(out, 0, outLen, StandardCharsets.UTF_8);
    }

    static byte[] decodeHuffman(byte[] src, int offset, int length) {
        byte[] out = new byte[Math.max(16, length * 2)];
        int outLen = 0;
        HuffmanNode cur = HUFFMAN_ROOT;
        int bitsSinceRoot = 0;
        int trailingAllOnes = 1;

        for (int i = offset; i < offset + length; i++) {
            int b = src[i] & 0xFF;
            for (int shift = 7; shift >= 0; shift--) {
                int bit = (b >>> shift) & 1;
                cur = (bit == 0) ? cur.left : cur.right;
                if (cur == null) {
                    throw new RescoreProtocolException("Invalid HPACK Huffman code sequence");
                }
                bitsSinceRoot++;
                if (bit == 0) {
                    trailingAllOnes = 0;
                }
                if (cur.symbol >= 0) {
                    if (outLen == out.length) {
                        if (out.length >= MAX_HEADER_STRING_BYTES) {
                            throw new RescoreProtocolException("Decoded HPACK Huffman string exceeds max length");
                        }
                        out = Arrays.copyOf(out, Math.min(MAX_HEADER_STRING_BYTES, out.length * 2));
                    }
                    out[outLen++] = (byte) cur.symbol;
                    cur = HUFFMAN_ROOT;
                    bitsSinceRoot = 0;
                    trailingAllOnes = 1;
                }
            }
        }
        if (bitsSinceRoot > 7 || (bitsSinceRoot > 0 && trailingAllOnes == 0)) {
            throw new RescoreProtocolException("Invalid HPACK Huffman EOS padding");
        }
        return Arrays.copyOf(out, outLen);
    }

    static byte[] encodeHuffman(byte[] raw) {
        OutBuf out = new OutBuf(raw.length + 4);
        long acc = 0L;
        int bits = 0;
        for (byte b : raw) {
            int sym = b & 0xFF;
            int len = HUFFMAN_LENGTHS[sym];
            acc = (acc << len) | (HUFFMAN_CODES[sym] & 0xFFFF_FFFFL);
            bits += len;
            while (bits >= 8) {
                bits -= 8;
                out.writeByte((int) (acc >>> bits) & 0xFF);
            }
        }
        if (bits > 0) {
            int pad = 8 - bits;
            out.writeByte((int) (((acc << pad) | ((1L << pad) - 1L)) & 0xFF));
        }
        return out.toByteArray();
    }

    private static String resolveName(byte[] block, int[] cursor, int end, int nameIdx) {
        if (nameIdx == 0) {
            return decodeString(block, cursor, end);
        }
        if (nameIdx < 0 || nameIdx >= STATIC_TABLE.length) {
            throw new RescoreProtocolException(
                "HPACK literal header name index [" + nameIdx + "] references dynamic table despite SETTINGS_HEADER_TABLE_SIZE=0"
            );
        }
        return STATIC_TABLE[nameIdx][0];
    }

    private static String decodeString(byte[] block, int[] cursor, int end) {
        if (cursor[0] >= end) {
            throw new RescoreProtocolException("Truncated HPACK string");
        }
        boolean huffman = (block[cursor[0]] & 0x80) != 0;
        int len = decodeInt(block, cursor, end, 7);
        if (len < 0 || len > MAX_HEADER_STRING_BYTES || cursor[0] + len > end) {
            throw new RescoreProtocolException("Invalid HPACK string length [" + len + "]");
        }
        int start = cursor[0];
        cursor[0] += len;
        if (huffman) {
            byte[] decoded = decodeHuffman(block, start, len);
            return new String(decoded, StandardCharsets.ISO_8859_1);
        }
        return new String(block, start, len, StandardCharsets.ISO_8859_1);
    }

    private static int decodeInt(byte[] block, int[] cursor, int end, int prefixBits) {
        if (cursor[0] >= end) {
            throw new RescoreProtocolException("Truncated HPACK integer");
        }
        int mask = (1 << prefixBits) - 1;
        long value = block[cursor[0]++] & mask;
        if (value < mask) {
            return (int) value;
        }
        int shift = 0;
        while (true) {
            if (cursor[0] >= end) {
                throw new RescoreProtocolException("Truncated multi-byte HPACK integer");
            }
            int b = block[cursor[0]++] & 0xFF;
            if (shift > 28 || (shift == 28 && (b & 0x7F) > 7)) {
                throw new RescoreProtocolException("Overflowing HPACK integer");
            }
            value += ((long) (b & 0x7F)) << shift;
            if (value > Integer.MAX_VALUE) {
                throw new RescoreProtocolException("Overflowing HPACK integer");
            }
            if ((b & 0x80) == 0) {
                return (int) value;
            }
            shift += 7;
        }
    }

    static void validateHeaderToken(String label, String name) {
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            boolean ok = (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.';
            if (ok == false) {
                throw new IllegalArgumentException("[" + label + "] contains invalid HTTP/2 header name character");
            }
        }
    }

    static void validateHeaderValue(String label, String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c > 0x7E) {
                throw new IllegalArgumentException(
                    "[" + label + "] must contain printable ASCII characters only (no CR/LF/control/non-ASCII)"
                );
            }
        }
    }

    static String sanitizeAsciiMetadataValue(String raw) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        boolean allPrintableAscii = true;
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c < 0x20 || c > 0x7E) {
                allPrintableAscii = false;
                break;
            }
        }
        if (allPrintableAscii) {
            return raw;
        }
        byte[] utf8 = raw.getBytes(StandardCharsets.UTF_8);
        StringBuilder sb = new StringBuilder(utf8.length * 2);
        final char[] hex = "0123456789ABCDEF".toCharArray();
        for (byte b : utf8) {
            int u = b & 0xFF;
            if (u >= 0x20 && u <= 0x7E && u != '%') {
                sb.append((char) u);
            } else {
                sb.append('%').append(hex[(u >>> 4) & 0xF]).append(hex[u & 0xF]);
            }
        }
        return sb.toString();
    }

    private static void writeLiteralIndexedName(OutBuf out, int staticNameIndex, String value, boolean neverIndex) {
        int prefix = neverIndex ? 0x10 : 0x00;
        encodeInt(out, prefix, 4, staticNameIndex);
        writeRawString(out, value);
    }

    private static void writeLiteralNewName(OutBuf out, String name, String value, boolean neverIndex) {
        out.writeByte(neverIndex ? 0x10 : 0x00);
        writeRawString(out, name);
        writeRawString(out, value);
    }

    private static void writeRawString(OutBuf out, String s) {
        byte[] bytes = s.getBytes(StandardCharsets.ISO_8859_1);
        encodeInt(out, 0x00, 7, bytes.length);
        out.writeBytes(bytes);
    }

    private static void encodeInt(OutBuf out, int prefixFlags, int prefixBits, int value) {
        int mask = (1 << prefixBits) - 1;
        if (value < mask) {
            out.writeByte(prefixFlags | value);
            return;
        }
        out.writeByte(prefixFlags | mask);
        int rem = value - mask;
        while (rem >= 128) {
            out.writeByte((rem & 0x7F) | 0x80);
            rem >>>= 7;
        }
        out.writeByte(rem);
    }

    private static int hexDigit(byte b) {
        if (b >= '0' && b <= '9') return b - '0';
        if (b >= 'a' && b <= 'f') return b - 'a' + 10;
        if (b >= 'A' && b <= 'F') return b - 'A' + 10;
        return -1;
    }

    private static final class OutBuf {
        private byte[] buf;
        private int len;

        OutBuf(int cap) {
            this.buf = new byte[cap];
        }

        private void ensure(int extra) {
            if (len + extra > buf.length) {
                buf = Arrays.copyOf(buf, Math.max(len + extra, buf.length * 2));
            }
        }

        void writeByte(int b) {
            ensure(1);
            buf[len++] = (byte) b;
        }

        void writeBytes(byte[] data) {
            ensure(data.length);
            System.arraycopy(data, 0, buf, len, data.length);
            len += data.length;
        }

        byte[] toByteArray() {
            return Arrays.copyOf(buf, len);
        }
    }
}
