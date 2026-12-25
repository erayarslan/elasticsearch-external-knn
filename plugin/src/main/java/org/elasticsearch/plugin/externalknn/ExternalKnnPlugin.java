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

package org.elasticsearch.plugin.externalknn;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.driver.milvus.MilvusDriverFactory;
import org.elasticsearch.plugin.externalknn.driver.qdrant.QdrantDriverFactory;
import org.elasticsearch.plugin.externalknn.driver.redis.RedisDriverFactory;
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.GrpcRescoreDriverFactory;
import org.elasticsearch.plugin.externalknn.driver.vespa.VespaDriverFactory;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnService;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnSettings;
import org.elasticsearch.plugin.externalknn.es.ExternalKnnQueryBuilder;
import org.elasticsearch.plugin.externalknn.es.ExternalScoreQueryBuilder;
import org.elasticsearch.plugin.externalknn.es.ShardPartitioner;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreService;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreSettings;
import org.elasticsearch.plugin.externalknn.rescore.es.ExternalRescoreBuilder;
import org.elasticsearch.plugin.externalknn.rescore.es.ExternalRescoreTransportInterceptor;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreDriverRegistry;
import org.elasticsearch.plugin.externalknn.spi.DriverRegistry;
import org.elasticsearch.plugins.NetworkPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.ReloadablePlugin;
import org.elasticsearch.plugins.SearchPlugin;
import org.elasticsearch.threadpool.ExecutorBuilder;
import org.elasticsearch.threadpool.ScalingExecutorBuilder;
import org.elasticsearch.transport.TransportInterceptor;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Elasticsearch {@link SearchPlugin} &amp; {@link NetworkPlugin} that offloads HNSW vector search
 * ({@code external_knn}) and shard-local rescoring ({@code external_rescore}) to external backends
 * through named providers and pluggable drivers.
 */
@SuppressWarnings("deprecation") // NetworkPlugin is the sole ES 9.2.1 SPI exposing TransportInterceptor
public class ExternalKnnPlugin extends Plugin implements SearchPlugin, NetworkPlugin, ReloadablePlugin {

    public static final String EXECUTOR_NAME = ExternalKnnService.EXECUTOR_NAME;

    private static final DriverRegistry DEFAULT_DRIVER_REGISTRY = new DriverRegistry(
        List.of(new RedisDriverFactory(), new VespaDriverFactory(), new QdrantDriverFactory(), new MilvusDriverFactory())
    );

    private static final RescoreDriverRegistry DEFAULT_RESCORE_DRIVER_REGISTRY = new RescoreDriverRegistry(
        List.of(new GrpcRescoreDriverFactory())
    );

    private final Settings settings;
    private final DriverRegistry driverRegistry;
    private final RescoreDriverRegistry rescoreDriverRegistry;
    private final AtomicReference<ExternalKnnService> serviceRef = new AtomicReference<>();
    private final AtomicReference<ExternalRescoreService> rescoreServiceRef = new AtomicReference<>();

    public ExternalKnnPlugin(Settings settings) {
        this(settings, DEFAULT_DRIVER_REGISTRY, DEFAULT_RESCORE_DRIVER_REGISTRY);
    }

    ExternalKnnPlugin(Settings settings, DriverRegistry driverRegistry) {
        this(settings, driverRegistry, DEFAULT_RESCORE_DRIVER_REGISTRY);
    }

    ExternalKnnPlugin(Settings settings, DriverRegistry driverRegistry, RescoreDriverRegistry rescoreDriverRegistry) {
        this.settings = settings;
        this.driverRegistry = driverRegistry;
        this.rescoreDriverRegistry = rescoreDriverRegistry;
    }

    public static DriverRegistry defaultDriverRegistry() {
        return DEFAULT_DRIVER_REGISTRY;
    }

    public static RescoreDriverRegistry defaultRescoreDriverRegistry() {
        return DEFAULT_RESCORE_DRIVER_REGISTRY;
    }

    @Override
    public List<Setting<?>> getSettings() {
        List<Setting<?>> allSettings = new ArrayList<>(ExternalKnnSettings.getSettings(driverRegistry));
        allSettings.add(ShardPartitioner.ROUTING_ID_FIELD);
        allSettings.addAll(ExternalRescoreSettings.getSettings(rescoreDriverRegistry));
        return List.copyOf(allSettings);
    }

    @Override
    public List<ExecutorBuilder<?>> getExecutorBuilders(Settings settings) {
        int maxThreads = ExternalKnnSettings.MAX_WORKER_THREADS.get(settings);
        TimeValue keepAlive = TimeValue.timeValueSeconds(30);
        return List.of(
            new ScalingExecutorBuilder(EXECUTOR_NAME, 0, maxThreads, keepAlive, false),
            new ScalingExecutorBuilder(
                ExternalKnnService.SELECTOR_EXECUTOR_NAME, 0, ExternalKnnService.selectorPoolSize(maxThreads), keepAlive, true
            )
        );
    }

    @Override
    public Collection<Object> createComponents(PluginServices services) {
        Executor sharedBoundedSelectorExecutor = ExternalKnnService.createSharedBoundedSelectorExecutor(
            services.threadPool(),
            settings
        );
        ExternalKnnService knnService = new ExternalKnnService(
            settings,
            services.clusterService(),
            services.threadPool(),
            driverRegistry,
            sharedBoundedSelectorExecutor
        );
        ExternalRescoreService rescoreService;
        try {
            rescoreService = new ExternalRescoreService(
                settings,
                services.clusterService(),
                services.threadPool(),
                services.client(),
                rescoreDriverRegistry,
                sharedBoundedSelectorExecutor
            );
        } catch (Throwable t) {
            try {
                knnService.close();
            } catch (Throwable closeEx) {
                t.addSuppressed(closeEx);
            }
            throw t;
        }
        serviceRef.set(knnService);
        rescoreServiceRef.set(rescoreService);
        return List.of(knnService, rescoreService);
    }

    @Override
    public void reload(Settings settingsToLoad) {
        ExternalKnnService knnService = serviceRef.get();
        ExternalRescoreService rescoreService = rescoreServiceRef.get();
        // Pre-validate both services before rotating either so invalid keystore entries fail atomically.
        if (knnService != null) {
            knnService.validateCredentials(settingsToLoad);
        }
        if (rescoreService != null) {
            rescoreService.validateCredentials(settingsToLoad);
        }
        if (knnService != null) {
            knnService.reloadCredentials(settingsToLoad);
        }
        if (rescoreService != null) {
            rescoreService.reloadCredentials(settingsToLoad);
        }
    }

    @Override
    public List<QuerySpec<?>> getQueries() {
        return List.of(
            new QuerySpec<>(
                ExternalKnnQueryBuilder.NAME,
                in -> new ExternalKnnQueryBuilder(in, driverRegistry, serviceRef::get),
                parser -> ExternalKnnQueryBuilder.fromXContent(parser, driverRegistry, serviceRef::get)
            ),
            new QuerySpec<>(ExternalScoreQueryBuilder.NAME, ExternalScoreQueryBuilder::new, ExternalScoreQueryBuilder::fromXContent)
        );
    }

    @Override
    public List<RescorerSpec<?>> getRescorers() {
        return List.of(
            new RescorerSpec<>(
                ExternalRescoreBuilder.NAME,
                in -> new ExternalRescoreBuilder(in, rescoreServiceRef::get),
                parser -> ExternalRescoreBuilder.fromXContent(parser, rescoreServiceRef::get)
            )
        );
    }

    @Override
    public List<TransportInterceptor> getTransportInterceptors(NamedWriteableRegistry namedWriteableRegistry, ThreadContext threadContext) {
        return List.of(new ExternalRescoreTransportInterceptor(threadContext, rescoreServiceRef::get));
    }
}
