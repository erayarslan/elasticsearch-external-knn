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

package org.elasticsearch.plugin.externalknn.driver.redis;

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

import java.util.Objects;

/**
 * {@link KnnDriver} implementation backed by {@link AsyncRedisKnnClient} (standalone, static multi-node,
 * Redis Sentinel, and Redis Cluster).
 */
public final class RedisKnnDriver implements KnnDriver {

    public static final DriverCapabilities CAPABILITIES = new DriverCapabilities(
        ScoreSemantics.DISTANCE,
        true,
        true,
        true
    );

    private final String providerName;
    private final AsyncRedisKnnClient client;

    public RedisKnnDriver(
        String providerName,
        Settings nodeSettings,
        Settings mergedProviderSettings,
        Settings secureSettings,
        DriverContext context
    ) {
        this.providerName = Objects.requireNonNull(providerName, "providerName must not be null");
        Objects.requireNonNull(nodeSettings, "nodeSettings must not be null");
        Objects.requireNonNull(mergedProviderSettings, "mergedProviderSettings must not be null");
        Objects.requireNonNull(secureSettings, "secureSettings must not be null");
        Objects.requireNonNull(context, "context must not be null");

        try (
            SecureString username = RedisDriverSettings.USERNAME.getConcreteSettingForNamespace(providerName).get(secureSettings);
            SecureString password = RedisDriverSettings.PASSWORD.getConcreteSettingForNamespace(providerName).get(secureSettings);
            SecureString sentinelUsername = RedisDriverSettings.SENTINEL_USERNAME.getConcreteSettingForNamespace(providerName)
                .get(secureSettings);
            SecureString sentinelPassword = RedisDriverSettings.SENTINEL_PASSWORD.getConcreteSettingForNamespace(providerName)
                .get(secureSettings)
        ) {
            this.client = new AsyncRedisKnnClient(
                context.executor(),
                context.threadContext(),
                context.scheduler(),
                context.maxWorkerThreads(),
                context.dnsPermits(),
                RedisDriverSettings.HOST.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                RedisDriverSettings.PORT.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                RedisDriverSettings.NODES.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                username,
                password,
                ExternalKnnSettings.PROVIDER_TIMEOUT.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                RedisDriverSettings.MAX_CONNECTIONS.getConcreteSettingForNamespace(providerName).get(nodeSettings),
                RedisDriverSettings.CHANNELS_PER_NODE.getConcreteSettingForNamespace(providerName).get(nodeSettings),
                RedisDriverSettings.MAX_IN_FLIGHT_PER_CHANNEL.getConcreteSettingForNamespace(providerName).get(nodeSettings),
                RedisDriverSettings.CLUSTER_ENABLED.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                RedisDriverSettings.CLUSTER_TOPOLOGY_REFRESH_INTERVAL.getConcreteSettingForNamespace(providerName)
                    .get(mergedProviderSettings),
                RedisDriverSettings.CLUSTER_ALLOW_PARTIAL_RESULTS.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                RedisDriverSettings.CLUSTER_READ_FROM.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                RedisDriverSettings.SENTINEL_ENABLED.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                RedisDriverSettings.SENTINEL_MASTER.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                RedisDriverSettings.SENTINEL_MASTERS.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                RedisDriverSettings.SENTINEL_NODES.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
                sentinelUsername,
                sentinelPassword
            );
        }
    }

    /**
     * Package-private constructor for unit tests injecting a custom {@link AsyncRedisKnnClient}.
     */
    public RedisKnnDriver(String providerName, AsyncRedisKnnClient client) {
        this.providerName = Objects.requireNonNull(providerName, "providerName must not be null");
        this.client = Objects.requireNonNull(client, "client must not be null");
    }

    @Override
    public String providerName() {
        return providerName;
    }

    @Override
    public String type() {
        return RedisQueryOptions.DRIVER_TYPE;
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
        if (Resp2Codec.VECTOR_DISTANCE_FIELD.equals(request.idField())) {
            throw new DriverQueryValidationException(
                "[external_knn] Redis [id_field] must not be reserved field [" + Resp2Codec.VECTOR_DISTANCE_FIELD + "]"
            );
        }
        if (request.index().indexOf('*') >= 0) {
            throw new DriverQueryValidationException(
                "[external_knn] Redis [index] must not contain wildcard '*'"
            );
        }
        if (request.vectorField().indexOf('*') >= 0) {
            throw new DriverQueryValidationException(
                "[external_knn] Redis [field] must not contain wildcard '*'"
            );
        }
        if (request.idField().indexOf('*') >= 0) {
            throw new DriverQueryValidationException(
                "[external_knn] Redis [id_field] must not contain wildcard '*'"
            );
        }
        String rawFilter = request.filter();
        if (rawFilter != null && rawFilter.isBlank() == false) {
            String filterToValidate = shardMode ? QueryValidation.resolveShardIdTemplate(rawFilter, 0) : rawFilter;
            try {
                RedisQueryOptions.validateRedisFilter(filterToValidate);
            } catch (IllegalArgumentException ex) {
                throw new DriverQueryValidationException(ex.getMessage());
            }
        }
        DriverQueryOptions opts = request.driverOptions();
        if (opts != null && !(opts instanceof RedisQueryOptions)) {
            throw new DriverQueryValidationException(
                "[external_knn] expected [redis] driver options, got [" + opts.driverType() + "]"
            );
        }
    }

    @Override
    public void searchGlobal(KnnSearchRequest request, ActionListener<KnnHitList> listener) {
        RedisQueryOptions opts = resolveOptions(request);
        String redisFilter = resolveFilter(request);
        DistanceMetric metric = request.distanceMetric() != null ? request.distanceMetric() : DistanceMetric.COSINE;
        client.searchKnnForPartitioning(
            request.index(),
            request.vectorField(),
            request.vector(),
            request.idField(),
            request.k(),
            redisFilter,
            metric,
            opts.keyIdPrefix(),
            opts.efRuntime(),
            opts.hybridPolicy(),
            listener
        );
    }

    @Override
    public void searchShard(ShardContext shard, KnnSearchRequest request, ActionListener<KnnHitList> listener) {
        RedisQueryOptions opts = resolveOptions(request);
        String redisFilter = resolveFilter(request);
        DistanceMetric metric = request.distanceMetric() != null ? request.distanceMetric() : DistanceMetric.COSINE;
        client.searchKnnForShardLocal(
            shard.shardId(),
            request.index(),
            request.vectorField(),
            request.vector(),
            request.idField(),
            request.k(),
            redisFilter,
            metric,
            opts.keyIdPrefix(),
            opts.efRuntime(),
            opts.hybridPolicy(),
            listener
        );
    }

    @Override
    public void updateDynamicSettings(Settings mergedProviderSettings) {
        client.updateTimeout(ExternalKnnSettings.PROVIDER_TIMEOUT.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings));
        client.updateTopologySettings(
            RedisDriverSettings.HOST.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            RedisDriverSettings.PORT.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            RedisDriverSettings.NODES.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            RedisDriverSettings.CLUSTER_ENABLED.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            RedisDriverSettings.CLUSTER_TOPOLOGY_REFRESH_INTERVAL.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            RedisDriverSettings.CLUSTER_ALLOW_PARTIAL_RESULTS.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            RedisDriverSettings.CLUSTER_READ_FROM.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            RedisDriverSettings.SENTINEL_ENABLED.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            RedisDriverSettings.SENTINEL_MASTER.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            RedisDriverSettings.SENTINEL_MASTERS.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings),
            RedisDriverSettings.SENTINEL_NODES.getConcreteSettingForNamespace(providerName).get(mergedProviderSettings)
        );
    }

    @Override
    public void reloadCredentials(Settings secureSettings) {
        try (
            SecureString username = RedisDriverSettings.USERNAME.getConcreteSettingForNamespace(providerName).get(secureSettings);
            SecureString password = RedisDriverSettings.PASSWORD.getConcreteSettingForNamespace(providerName).get(secureSettings);
            SecureString sentinelUsername = RedisDriverSettings.SENTINEL_USERNAME.getConcreteSettingForNamespace(providerName)
                .get(secureSettings);
            SecureString sentinelPassword = RedisDriverSettings.SENTINEL_PASSWORD.getConcreteSettingForNamespace(providerName)
                .get(secureSettings)
        ) {
            client.reloadCredentials(username, password, sentinelUsername, sentinelPassword);
        }
    }

    public AsyncRedisKnnClient client() {
        return client;
    }

    @Override
    public void close() {
        client.close();
    }

    private static RedisQueryOptions resolveOptions(KnnSearchRequest request) {
        DriverQueryOptions opts = request.driverOptions();
        if (opts == null) {
            return RedisQueryOptions.EMPTY;
        }
        if (opts instanceof RedisQueryOptions redisOpts) {
            return redisOpts;
        }
        throw new DriverQueryValidationException(
            "[external_knn] expected [redis] driver options, got [" + opts.driverType() + "]"
        );
    }

    private static String resolveFilter(KnnSearchRequest request) {
        String filter = request.filter();
        return (filter == null || filter.isBlank()) ? RedisQueryOptions.DEFAULT_FILTER : filter;
    }
}
