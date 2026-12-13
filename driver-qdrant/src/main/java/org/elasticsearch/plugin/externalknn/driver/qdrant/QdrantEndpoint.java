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

package org.elasticsearch.plugin.externalknn.driver.qdrant;

import org.elasticsearch.core.Nullable;

import org.elasticsearch.plugin.externalknn.http.HttpClientSupport;

import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/**
 * Validated, normalized Qdrant REST endpoint ({@code http://} or {@code https://} base URL).
 */
public final class QdrantEndpoint {

    private final URI baseUri;
    private final String basePrefix;

    private QdrantEndpoint(URI baseUri, String basePrefix) {
        this.baseUri = baseUri;
        this.basePrefix = basePrefix;
    }

    public static QdrantEndpoint parse(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("Qdrant endpoint URL must not be blank");
        }
        String trimmed = raw.trim();
        String safeUrl = HttpClientSupport.redactUrlForError(trimmed);
        final URI parsed;
        try {
            parsed = new URI(trimmed);
        } catch (URISyntaxException ex) {
            if (trimmed.indexOf('@') >= 0) {
                throw new IllegalArgumentException("Invalid Qdrant endpoint URL [" + safeUrl + "]: " + ex.getReason());
            }
            throw new IllegalArgumentException("Invalid Qdrant endpoint URL [" + safeUrl + "]: " + ex.getReason(), ex);
        }

        if (parsed.getRawUserInfo() != null) {
            throw new IllegalArgumentException(
                "Qdrant endpoint URL must not embed credentials; store api_key in Elasticsearch keystore instead"
            );
        }
        String scheme = parsed.getScheme();
        if (scheme == null) {
            throw new IllegalArgumentException("Qdrant endpoint URL [" + safeUrl + "] must specify http:// or https:// scheme");
        }
        String lowerScheme = scheme.toLowerCase(Locale.ROOT);
        if ("http".equals(lowerScheme) == false && "https".equals(lowerScheme) == false) {
            throw new IllegalArgumentException(
                "Unsupported Qdrant endpoint scheme [" + scheme + "]; only http and https are allowed"
            );
        }
        String host = parsed.getHost();
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("Qdrant endpoint URL [" + safeUrl + "] is missing a valid host");
        }
        String canonicalHost = host.toLowerCase(Locale.ROOT);
        int port = parsed.getPort();
        if (port == 0 || port > 65535 || port < -1) {
            throw new IllegalArgumentException("Invalid port [" + port + "] in Qdrant endpoint URL [" + safeUrl + "]");
        }
        int canonicalPort = (("http".equals(lowerScheme) && port == 80) || ("https".equals(lowerScheme) && port == 443)) ? -1 : port;
        if (parsed.getRawQuery() != null || parsed.getRawFragment() != null) {
            throw new IllegalArgumentException("Qdrant endpoint URL [" + safeUrl + "] must not contain query parameters or fragments");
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
            return new QdrantEndpoint(base, prefix);
        } catch (URISyntaxException ex) {
            throw new IllegalArgumentException("Failed to normalize Qdrant endpoint URL [" + safeUrl + "]", ex);
        }
    }

    public static List<QdrantEndpoint> parseList(List<String> specs) {
        if (specs == null || specs.isEmpty()) {
            return List.of();
        }
        Set<QdrantEndpoint> unique = new LinkedHashSet<>();
        for (String spec : specs) {
            unique.add(parse(spec));
        }
        return List.copyOf(new ArrayList<>(unique));
    }

    public URI baseUri() {
        return baseUri;
    }

    /**
     * Builds the Qdrant {@code POST /collections/{collection}/points/query} URI with optional
     * {@code ?consistency=<value>} and {@code timeout=<seconds>} query parameters.
     */
    public URI queryUri(String collection, @Nullable String consistency, long timeoutSeconds) {
        if (collection == null || collection.isBlank() || ".".equals(collection.trim()) || "..".equals(collection.trim())) {
            throw new IllegalArgumentException("Invalid Qdrant collection name [" + collection + "]");
        }
        String encodedCol = URLEncoder.encode(collection.trim(), StandardCharsets.UTF_8).replace("+", "%20");
        StringBuilder sb = new StringBuilder(basePrefix.length() + encodedCol.length() + 48);
        sb.append(basePrefix).append("/collections/").append(encodedCol).append("/points/query");
        boolean hasQuery = false;
        if (consistency != null && consistency.isBlank() == false) {
            sb.append("?consistency=").append(URLEncoder.encode(consistency.trim(), StandardCharsets.UTF_8));
            hasQuery = true;
        }
        if (timeoutSeconds > 0L) {
            sb.append(hasQuery ? '&' : '?').append("timeout=").append(timeoutSeconds);
        }
        return URI.create(sb.toString());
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
        if (!(o instanceof QdrantEndpoint other)) {
            return false;
        }
        return Objects.equals(basePrefix, other.basePrefix);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(basePrefix);
    }
}
