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

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnSettings;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.model.KnnSearchRequest;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;
import org.elasticsearch.plugin.externalknn.model.ScoreSemantics;
import org.elasticsearch.plugin.externalknn.model.ShardContext;
import org.elasticsearch.plugin.externalknn.spi.DriverCapabilities;
import org.elasticsearch.plugin.externalknn.spi.DriverContext;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryOptions;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryValidationException;
import org.elasticsearch.plugin.externalknn.spi.KnnDriver;

import java.util.Objects;

/**
 * {@link KnnDriver} implementation backed by {@link AsyncVespaClient} for self-hosted Vespa
 * clusters over HTTP/2 (HTTP or TLS) with optional Bearer/API-key authentication.
 */
public final class VespaKnnDriver implements KnnDriver {

    public static final DriverCapabilities CAPABILITIES = new DriverCapabilities(
        ScoreSemantics.RELEVANCE,
        true,
        true,
        true
    );

    private final String providerName;
    private final AsyncVespaClient client;

    public VespaKnnDriver(
        String providerName,
        Settings mergedProviderSettings,
        Settings secureSettings,
        DriverContext context
    ) {
        this.providerName = Objects.requireNonNull(providerName, "providerName must not be null");
        Objects.requireNonNull(mergedProviderSettings, "mergedProviderSettings must not be null");
        Objects.requireNonNull(secureSettings, "secureSettings must not be null");
        Objects.requireNonNull(context, "context must not be null");

        try (
            SecureString apiKey = VespaDriverSettings.API_KEY.getConcreteSettingForNamespace(providerName).get(secureSettings);
            SecureString caCert = VespaDriverSettings.TLS_CA_CERT.getConcreteSettingForNamespace(providerName).get(secureSettings)
        ) {
            this.client = new AsyncVespaClient(
                context.executor(),
                context.threadContext(),
                context.scheduler(),
                VespaDriverSettings.resolveEndpoints(providerName, mergedProviderSettings),
                VespaDriverSettings.resolveHttpVersion(providerName, mergedProviderSettings),
                ExternalKnnSettings.PROVIDER_TIMEOUT.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                VespaDriverSettings.CONNECT_TIMEOUT.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                VespaDriverSettings.MAX_CONCURRENT_REQUESTS.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                VespaDriverSettings.RANKING_PROFILE.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                VespaDriverSettings.QUERY_TENSOR.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                VespaDriverSettings.SUMMARY.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                VespaDriverSettings.ALLOW_PARTIAL_COVERAGE.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                VespaDriverSettings.SCORE_MODE.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                VespaDriverSettings.VECTOR_ENCODING.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                VespaDriverSettings.TARGET_HITS_MODE.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                VespaDriverSettings.resolveAuthHeader(providerName, mergedProviderSettings),
                VespaDriverSettings.resolveAuthScheme(providerName, mergedProviderSettings),
                apiKey,
                caCert
            );
        }
    }

    /**
     * Constructor for unit tests injecting a pre-built {@link AsyncVespaClient}.
     */
    public VespaKnnDriver(String providerName, AsyncVespaClient client) {
        this.providerName = Objects.requireNonNull(providerName, "providerName must not be null");
        this.client = Objects.requireNonNull(client, "client must not be null");
    }

    @Override
    public String providerName() {
        return providerName;
    }

    @Override
    public String type() {
        return VespaQueryOptions.DRIVER_TYPE;
    }

    @Override
    public DriverCapabilities capabilities() {
        return CAPABILITIES;
    }

    @Override
    public long timeoutNanos() {
        return client.timeoutNanos();
    }

    @Override
    public void validateRequest(KnnSearchRequest request, boolean shardMode) {
        if (request.distanceMetric() != null) {
            throw new DriverQueryValidationException(
                "[external_knn] Vespa provider ["
                    + providerName
                    + "] computes similarity via schema distance-metric and rank-profile; omit [metric] or configure [vespa.ranking_profile]"
            );
        }
        DriverQueryOptions opts = request.driverOptions();
        VespaQueryOptions vespaOpts = null;
        if (opts != null) {
            if (!(opts instanceof VespaQueryOptions vo)) {
                throw new DriverQueryValidationException(
                    "[external_knn] expected [vespa] driver options, got [" + opts.driverType() + "]"
                );
            }
            vespaOpts = vo;
        }
        String schemaToValidate = shardMode ? QueryValidation.resolveShardIdTemplate(request.index(), 0) : request.index();
        if ("*".equals(schemaToValidate) == false) {
            try {
                VespaQueryOptions.validateVespaYqlIdentifier("index", schemaToValidate, false);
            } catch (IllegalArgumentException ex) {
                throw new DriverQueryValidationException(ex.getMessage());
            }
        }
        boolean usesTopLevelIdFieldOnVespa = vespaOpts == null
            || (Boolean.TRUE.equals(vespaOpts.idFromDocumentId()) == false && vespaOpts.idField() == null);
        try {
            VespaQueryOptions.validateVespaYqlIdentifier("field", request.vectorField(), true);
            if (usesTopLevelIdFieldOnVespa) {
                VespaQueryOptions.validateVespaYqlIdentifier("id_field", request.idField(), true);
            }
        } catch (IllegalArgumentException ex) {
            throw new DriverQueryValidationException(ex.getMessage());
        }
        String rawFilter = request.filter();
        if (rawFilter != null && rawFilter.isBlank() == false) {
            String filterToValidate = shardMode ? QueryValidation.resolveShardIdTemplate(rawFilter, 0) : rawFilter;
            try {
                VespaQueryOptions.validateYqlFilter(filterToValidate);
            } catch (IllegalArgumentException ex) {
                throw new DriverQueryValidationException(ex.getMessage());
            }
        }
    }

    @Override
    public void searchGlobal(KnnSearchRequest request, ActionListener<KnnHitList> listener) {
        VespaQueryOptions opts = resolveOptions(request);
        client.searchGlobal(
            request.index(),
            request.vectorField(),
            request.vector(),
            request.idField(),
            request.k(),
            request.filter(),
            opts,
            listener
        );
    }

    @Override
    public void searchShard(ShardContext shard, KnnSearchRequest request, ActionListener<KnnHitList> listener) {
        VespaQueryOptions opts = resolveOptions(request);
        client.searchShard(
            shard.shardId(),
            request.index(),
            request.vectorField(),
            request.vector(),
            request.idField(),
            request.k(),
            request.filter(),
            opts,
            listener
        );
    }

    @Override
    public void updateDynamicSettings(Settings mergedProviderSettings) {
        client.updateSettings(
            VespaDriverSettings.resolveEndpoints(providerName, mergedProviderSettings),
            VespaDriverSettings.resolveHttpVersion(providerName, mergedProviderSettings),
            ExternalKnnSettings.PROVIDER_TIMEOUT.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            VespaDriverSettings.CONNECT_TIMEOUT.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            VespaDriverSettings.MAX_CONCURRENT_REQUESTS.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            VespaDriverSettings.RANKING_PROFILE.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            VespaDriverSettings.QUERY_TENSOR.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            VespaDriverSettings.SUMMARY.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            VespaDriverSettings.ALLOW_PARTIAL_COVERAGE.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            VespaDriverSettings.SCORE_MODE.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            VespaDriverSettings.VECTOR_ENCODING.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            VespaDriverSettings.TARGET_HITS_MODE.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            VespaDriverSettings.resolveAuthHeader(providerName, mergedProviderSettings),
            VespaDriverSettings.resolveAuthScheme(providerName, mergedProviderSettings)
        );
    }

    @Override
    public void reloadCredentials(Settings secureSettings) {
        try (
            SecureString apiKey = VespaDriverSettings.API_KEY.getConcreteSettingForNamespace(providerName).get(secureSettings);
            SecureString caCert = VespaDriverSettings.TLS_CA_CERT.getConcreteSettingForNamespace(providerName).get(secureSettings)
        ) {
            client.reloadCredentials(apiKey, caCert);
        }
    }

    public AsyncVespaClient client() {
        return client;
    }

    @Override
    public void close() {
        client.close();
    }

    private static VespaQueryOptions resolveOptions(KnnSearchRequest request) {
        DriverQueryOptions opts = request.driverOptions();
        if (opts == null) {
            return VespaQueryOptions.EMPTY;
        }
        if (opts instanceof VespaQueryOptions vespaOpts) {
            return vespaOpts;
        }
        throw new DriverQueryValidationException(
            "[external_knn] expected [vespa] driver options, got [" + opts.driverType() + "]"
        );
    }
}
