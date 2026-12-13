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

package org.elasticsearch.plugin.externalknn.driver.milvus;

import org.elasticsearch.plugin.externalknn.http.HttpClientSupport;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/**
 * Validated, normalized Milvus v2 REST endpoint ({@code http://} or {@code https://} base URL).
 */
public final class MilvusEndpoint {

    private final URI baseUri;
    private final URI searchUri;
    private final String basePrefix;

    private MilvusEndpoint(URI baseUri, URI searchUri, String basePrefix) {
        this.baseUri = baseUri;
        this.searchUri = searchUri;
        this.basePrefix = basePrefix;
    }

    public static MilvusEndpoint parse(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("Milvus endpoint URL must not be blank");
        }
        String trimmed = raw.trim();
        String safeUrl = HttpClientSupport.redactUrlForError(trimmed);
        final URI parsed;
        try {
            parsed = new URI(trimmed);
        } catch (URISyntaxException ex) {
            if (trimmed.indexOf('@') >= 0) {
                throw new IllegalArgumentException("Invalid Milvus endpoint URL [" + safeUrl + "]: " + ex.getReason());
            }
            throw new IllegalArgumentException("Invalid Milvus endpoint URL [" + safeUrl + "]: " + ex.getReason(), ex);
        }

        if (parsed.getRawUserInfo() != null) {
            throw new IllegalArgumentException(
                "Milvus endpoint URL must not embed credentials; store api_key in Elasticsearch keystore instead"
            );
        }
        String scheme = parsed.getScheme();
        if (scheme == null) {
            throw new IllegalArgumentException("Milvus endpoint URL [" + safeUrl + "] must specify http:// or https:// scheme");
        }
        String lowerScheme = scheme.toLowerCase(Locale.ROOT);
        if ("http".equals(lowerScheme) == false && "https".equals(lowerScheme) == false) {
            throw new IllegalArgumentException(
                "Unsupported Milvus endpoint scheme [" + scheme + "]; only http and https are allowed"
            );
        }
        String host = parsed.getHost();
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("Milvus endpoint URL [" + safeUrl + "] is missing a valid host");
        }
        String canonicalHost = host.toLowerCase(Locale.ROOT);
        int port = parsed.getPort();
        if (port == 0 || port > 65535 || port < -1) {
            throw new IllegalArgumentException("Invalid port [" + port + "] in Milvus endpoint URL [" + safeUrl + "]");
        }
        int canonicalPort = (("http".equals(lowerScheme) && port == 80) || ("https".equals(lowerScheme) && port == 443)) ? -1 : port;
        if (parsed.getRawQuery() != null || parsed.getRawFragment() != null) {
            throw new IllegalArgumentException("Milvus endpoint URL [" + safeUrl + "] must not contain query parameters or fragments");
        }

        String rawPath = parsed.getRawPath();
        String normalizedPath = (rawPath == null || rawPath.isEmpty()) ? "" : rawPath;
        while (normalizedPath.endsWith("/")) {
            normalizedPath = normalizedPath.substring(0, normalizedPath.length() - 1);
        }

        try {
            String authorityHost = canonicalHost.indexOf(':') >= 0 && canonicalHost.startsWith("[") == false
                ? "[" + canonicalHost + "]"
                : canonicalHost;
            String authority = canonicalPort > 0 ? authorityHost + ":" + canonicalPort : authorityHost;
            String prefix = lowerScheme + "://" + authority + normalizedPath;
            URI base = new URI(prefix);
            URI search = new URI(prefix + "/v2/vectordb/entities/search");
            return new MilvusEndpoint(base, search, prefix);
        } catch (URISyntaxException ex) {
            throw new IllegalArgumentException("Failed to normalize Milvus endpoint URL [" + safeUrl + "]", ex);
        }
    }

    public static List<MilvusEndpoint> parseList(List<String> specs) {
        if (specs == null || specs.isEmpty()) {
            return List.of();
        }
        Set<MilvusEndpoint> unique = new LinkedHashSet<>();
        for (String spec : specs) {
            unique.add(parse(spec));
        }
        return List.copyOf(new ArrayList<>(unique));
    }

    public URI baseUri() {
        return baseUri;
    }

    public URI searchUri() {
        return searchUri;
    }

    public boolean isPlaintextHttp() {
        return "http".equals(baseUri.getScheme());
    }

    @Override
    public String toString() {
        return basePrefix;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MilvusEndpoint other)) {
            return false;
        }
        return Objects.equals(basePrefix, other.basePrefix);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(basePrefix);
    }
}
