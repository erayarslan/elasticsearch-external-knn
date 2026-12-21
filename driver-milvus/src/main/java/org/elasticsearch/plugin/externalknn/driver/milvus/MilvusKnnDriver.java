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

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnSettings;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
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

import java.util.List;
import java.util.Objects;

/**
 * {@link KnnDriver} implementation backed by {@link AsyncMilvusClient} for self-hosted Milvus 2.4+
 * standalone nodes, distributed Milvus clusters, and Zilliz Cloud over HTTP/HTTPS REST v2.
 */
public final class MilvusKnnDriver implements KnnDriver {

    public static final DriverCapabilities CAPABILITIES = new DriverCapabilities(
        ScoreSemantics.DISTANCE,
        true,
        true,
        true
    );

    private final String providerName;
    private final AsyncMilvusClient client;

    public MilvusKnnDriver(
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
            SecureString apiKey = MilvusDriverSettings.API_KEY.getConcreteSettingForNamespace(providerName).get(secureSettings);
            SecureString caCert = MilvusDriverSettings.TLS_CA_CERT.getConcreteSettingForNamespace(providerName).get(secureSettings)
        ) {
            this.client = new AsyncMilvusClient(
                context.executor(),
                context.threadContext(),
                context.scheduler(),
                MilvusDriverSettings.resolveEndpoints(providerName, mergedProviderSettings),
                MilvusDriverSettings.resolveHttpVersion(providerName, mergedProviderSettings),
                ExternalKnnSettings.PROVIDER_TIMEOUT.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                MilvusDriverSettings.CONNECT_TIMEOUT.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                MilvusDriverSettings.MAX_CONCURRENT_REQUESTS.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                MilvusDriverSettings.SCATTER_GATHER.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                MilvusDriverSettings.ALLOW_PARTIAL_RESULTS.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                MilvusDriverSettings.DB_NAME.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                MilvusDriverSettings.EF.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                MilvusDriverSettings.CONSISTENCY_LEVEL.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                MilvusDriverSettings.ID_FROM_PRIMARY_KEY.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                MilvusDriverSettings.resolveAuthHeader(providerName, mergedProviderSettings),
                MilvusDriverSettings.resolveAuthScheme(providerName, mergedProviderSettings),
                apiKey,
                caCert
            );
        }
    }

    public MilvusKnnDriver(String providerName, AsyncMilvusClient client) {
        this.providerName = Objects.requireNonNull(providerName, "providerName must not be null");
        this.client = Objects.requireNonNull(client, "client must not be null");
    }

    @Override
    public String providerName() {
        return providerName;
    }

    @Override
    public String type() {
        return MilvusQueryOptions.DRIVER_TYPE;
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
        DriverQueryOptions opts = request.driverOptions();
        MilvusQueryOptions milvusOpts = null;
        if (opts != null) {
            if (!(opts instanceof MilvusQueryOptions castOpts)) {
                throw new DriverQueryValidationException(
                    "[external_knn] expected [milvus] driver options, got [" + opts.driverType() + "]"
                );
            }
            milvusOpts = castOpts;
        }
        boolean idFromPrimaryKey = milvusOpts != null && milvusOpts.idFromPrimaryKey() != null
            ? milvusOpts.idFromPrimaryKey()
            : client.defaultIdFromPrimaryKey();

        String colToValidate = shardMode ? QueryValidation.resolveShardIdTemplate(request.index(), 0) : request.index();
        try {
            MilvusQueryOptions.validateIdentifier("index", colToValidate);
            MilvusQueryOptions.validateIdentifier("field", request.vectorField());
            if (idFromPrimaryKey == false) {
                MilvusQueryOptions.validateIdentifier("id_field", request.idField());
            }
        } catch (IllegalArgumentException ex) {
            throw new DriverQueryValidationException(ex.getMessage());
        }

        String rawFilter = request.filter();
        if (rawFilter != null && rawFilter.isBlank() == false) {
            String filterToValidate = shardMode ? QueryValidation.resolveShardIdTemplate(rawFilter, 0) : rawFilter;
            try {
                MilvusQueryOptions.validateFilterExpression(filterToValidate);
            } catch (IllegalArgumentException ex) {
                throw new DriverQueryValidationException(ex.getMessage());
            }
        }

        if (milvusOpts != null) {
            List<String> partitions = milvusOpts.partitionNames();
            if (partitions != null) {
                for (String p : partitions) {
                    if (shardMode == false && QueryValidation.hasShardIdPlaceholder(p)) {
                        throw new DriverQueryValidationException(
                            "[external_knn] milvus.partition_names placeholder ["
                                + QueryValidation.SHARD_ID_PLACEHOLDER
                                + "] requires [execution_mode=shard]"
                        );
                    }
                    String resolvedPartition = shardMode ? QueryValidation.resolveShardIdTemplate(p, 0) : p;
                    try {
                        MilvusQueryOptions.validateIdentifier("milvus.partition_names", resolvedPartition);
                    } catch (IllegalArgumentException ex) {
                        throw new DriverQueryValidationException(ex.getMessage());
                    }
                }
            }
        }
    }

    @Override
    public void searchGlobal(KnnSearchRequest request, ActionListener<KnnHitList> listener) {
        MilvusQueryOptions opts = resolveOptions(request);
        DistanceMetric metric = request.distanceMetric() != null ? request.distanceMetric() : DistanceMetric.COSINE;
        client.searchGlobal(
            request.index(),
            request.vectorField(),
            request.vector(),
            request.idField(),
            request.k(),
            request.filter(),
            metric,
            opts,
            listener
        );
    }

    @Override
    public void searchShard(ShardContext shard, KnnSearchRequest request, ActionListener<KnnHitList> listener) {
        MilvusQueryOptions opts = resolveOptions(request);
        DistanceMetric metric = request.distanceMetric() != null ? request.distanceMetric() : DistanceMetric.COSINE;
        client.searchShard(
            shard.shardId(),
            request.index(),
            request.vectorField(),
            request.vector(),
            request.idField(),
            request.k(),
            request.filter(),
            metric,
            opts,
            listener
        );
    }

    @Override
    public void updateDynamicSettings(Settings mergedProviderSettings) {
        client.updateSettings(
            MilvusDriverSettings.resolveEndpoints(providerName, mergedProviderSettings),
            MilvusDriverSettings.resolveHttpVersion(providerName, mergedProviderSettings),
            ExternalKnnSettings.PROVIDER_TIMEOUT.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            MilvusDriverSettings.CONNECT_TIMEOUT.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            MilvusDriverSettings.MAX_CONCURRENT_REQUESTS.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            MilvusDriverSettings.SCATTER_GATHER.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            MilvusDriverSettings.ALLOW_PARTIAL_RESULTS.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            MilvusDriverSettings.DB_NAME.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            MilvusDriverSettings.EF.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            MilvusDriverSettings.CONSISTENCY_LEVEL.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            MilvusDriverSettings.ID_FROM_PRIMARY_KEY.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            MilvusDriverSettings.resolveAuthHeader(providerName, mergedProviderSettings),
            MilvusDriverSettings.resolveAuthScheme(providerName, mergedProviderSettings)
        );
    }

    @Override
    public void reloadCredentials(Settings secureSettings) {
        try (
            SecureString apiKey = MilvusDriverSettings.API_KEY.getConcreteSettingForNamespace(providerName).get(secureSettings);
            SecureString caCert = MilvusDriverSettings.TLS_CA_CERT.getConcreteSettingForNamespace(providerName).get(secureSettings)
        ) {
            client.reloadCredentials(apiKey, caCert);
        }
    }

    public AsyncMilvusClient client() {
        return client;
    }

    @Override
    public void close() {
        client.close();
    }

    private static MilvusQueryOptions resolveOptions(KnnSearchRequest request) {
        DriverQueryOptions opts = request.driverOptions();
        if (opts == null) {
            return MilvusQueryOptions.EMPTY;
        }
        if (opts instanceof MilvusQueryOptions milvusOpts) {
            return milvusOpts;
        }
        throw new DriverQueryValidationException(
            "[external_knn] expected [milvus] driver options, got [" + opts.driverType() + "]"
        );
    }
}
