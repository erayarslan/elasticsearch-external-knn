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

import org.elasticsearch.plugin.externalknn.http.HttpClientSupport;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * Validated canonical HTTP/HTTPS endpoint for a Vespa stateless container node.
 */
public final class VespaEndpoint {

    private final URI baseUri;
    private final URI searchUri;
    private final String scheme;
    private final String host;
    private final int port;

    private VespaEndpoint(URI baseUri, URI searchUri, String scheme, String host, int port) {
        this.baseUri = baseUri;
        this.searchUri = searchUri;
        this.scheme = scheme;
        this.host = host;
        this.port = port;
    }

    public static VespaEndpoint parse(String rawSpec) {
        Objects.requireNonNull(rawSpec, "Vespa endpoint must not be null");
        String trimmed = rawSpec.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("Vespa endpoint must not be blank");
        }
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (c <= 0x20 || c == 0x7f) {
                throw new IllegalArgumentException("Vespa endpoint must not contain whitespace or control characters");
            }
        }
        String safeUrl = HttpClientSupport.redactUrlForError(trimmed);
        final URI parsed;
        try {
            parsed = new URI(trimmed);
        } catch (URISyntaxException ex) {
            if (trimmed.indexOf('@') >= 0) {
                throw new IllegalArgumentException("Invalid Vespa endpoint URI [" + safeUrl + "]: " + ex.getReason());
            }
            throw new IllegalArgumentException("Invalid Vespa endpoint URI [" + safeUrl + "]: " + ex.getReason(), ex);
        }
        if (parsed.getRawUserInfo() != null) {
            throw new IllegalArgumentException("Vespa endpoint must not embed credentials in URI; use api_key keystore setting");
        }
        String scheme = parsed.getScheme() != null ? parsed.getScheme().toLowerCase(Locale.ROOT) : "";
        if ("http".equals(scheme) == false && "https".equals(scheme) == false) {
            throw new IllegalArgumentException("Vespa endpoint scheme must be [http] or [https], got [" + safeUrl + "]");
        }
        if (parsed.getRawQuery() != null || parsed.getRawFragment() != null) {
            throw new IllegalArgumentException("Vespa endpoint must not contain query string or fragment: [" + safeUrl + "]");
        }
        String rawHost = parsed.getHost();
        if (rawHost == null || rawHost.isBlank()) {
            throw new IllegalArgumentException("Vespa endpoint missing host: [" + safeUrl + "]");
        }
        // Canonicalize host case and default scheme ports so equivalent URLs deduplicate reliably.
        String host = rawHost.toLowerCase(Locale.ROOT);
        int defaultPort = "https".equals(scheme) ? 443 : 80;
        int rawPort = parsed.getPort();
        int effectivePort = rawPort == -1 ? defaultPort : rawPort;
        if (effectivePort < 1 || effectivePort > 65535) {
            throw new IllegalArgumentException("Vespa endpoint port must be in [1, 65535], got [" + effectivePort + "]");
        }
        int uriPort = effectivePort == defaultPort ? -1 : effectivePort;

        // Preserve raw percent-encoded path segments (e.g. %2F in proxy paths) without decoding.
        String rawPath = parsed.getRawPath();
        String basePath = (rawPath == null || rawPath.isEmpty()) ? "" : stripTrailingSlashes(rawPath);
        if (basePath.endsWith("/search")) {
            basePath = stripTrailingSlashes(basePath.substring(0, basePath.length() - "/search".length()));
        }
        try {
            String authorityHost = host.indexOf(':') >= 0 && host.startsWith("[") == false ? "[" + host + "]" : host;
            String authority = uriPort > 0 ? authorityHost + ":" + uriPort : authorityHost;
            String prefix = scheme + "://" + authority + basePath;
            URI normalizedBase = new URI(prefix);
            URI searchUri = new URI(prefix + "/search/");
            return new VespaEndpoint(normalizedBase, searchUri, scheme, host, effectivePort);
        } catch (URISyntaxException ex) {
            throw new IllegalArgumentException("Failed to normalize Vespa endpoint [" + safeUrl + "]: " + ex.getReason(), ex);
        }
    }

    public static List<VespaEndpoint> parseList(List<String> specs) {
        if (specs == null || specs.isEmpty()) {
            return List.of();
        }
        LinkedHashSet<VespaEndpoint> unique = new LinkedHashSet<>(specs.size());
        for (String spec : specs) {
            unique.add(parse(spec));
        }
        return List.copyOf(new ArrayList<>(unique));
    }

    private static String stripTrailingSlashes(String path) {
        int end = path.length();
        while (end > 0 && path.charAt(end - 1) == '/') {
            end--;
        }
        return path.substring(0, end);
    }

    public URI baseUri() {
        return baseUri;
    }

    public URI searchUri() {
        return searchUri;
    }

    public String scheme() {
        return scheme;
    }

    public String host() {
        return host;
    }

    public int port() {
        return port;
    }

    public boolean isPlaintextHttp() {
        return "http".equals(scheme);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof VespaEndpoint other)) {
            return false;
        }
        return Objects.equals(searchUri, other.searchUri);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(searchUri);
    }

    @Override
    public String toString() {
        return baseUri.toString();
    }
}
