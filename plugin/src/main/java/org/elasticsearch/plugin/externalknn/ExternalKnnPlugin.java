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

import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.driver.milvus.MilvusDriverFactory;
import org.elasticsearch.plugin.externalknn.driver.qdrant.QdrantDriverFactory;
import org.elasticsearch.plugin.externalknn.driver.redis.RedisDriverFactory;
import org.elasticsearch.plugin.externalknn.driver.vespa.VespaDriverFactory;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnService;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnSettings;
import org.elasticsearch.plugin.externalknn.es.ExternalKnnQueryBuilder;
import org.elasticsearch.plugin.externalknn.es.ExternalScoreQueryBuilder;
import org.elasticsearch.plugin.externalknn.es.ExternalSliceQuery;
import org.elasticsearch.plugin.externalknn.es.ShardPartitioner;
import org.elasticsearch.plugin.externalknn.spi.DriverRegistry;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.ReloadablePlugin;
import org.elasticsearch.plugins.SearchPlugin;
import org.elasticsearch.threadpool.ExecutorBuilder;
import org.elasticsearch.threadpool.ScalingExecutorBuilder;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Elasticsearch {@link SearchPlugin} that offloads HNSW vector search to external vector backends
 * (Redis / RediSearch, self-hosted Vespa, Qdrant, and Milvus) through named providers and pluggable drivers.
 */
public class ExternalKnnPlugin extends Plugin implements SearchPlugin, ReloadablePlugin {

    public static final String EXECUTOR_NAME = ExternalKnnService.EXECUTOR_NAME;

    private static final DriverRegistry DEFAULT_DRIVER_REGISTRY = new DriverRegistry(
        List.of(new RedisDriverFactory(), new VespaDriverFactory(), new QdrantDriverFactory(), new MilvusDriverFactory())
    );

    private final Settings settings;
    private final DriverRegistry driverRegistry;
    private final AtomicReference<ExternalKnnService> serviceRef = new AtomicReference<>();

    public ExternalKnnPlugin(Settings settings) {
        this(settings, DEFAULT_DRIVER_REGISTRY);
    }

    ExternalKnnPlugin(Settings settings, DriverRegistry driverRegistry) {
        this.settings = settings;
        this.driverRegistry = driverRegistry;
    }

    public static DriverRegistry defaultDriverRegistry() {
        return DEFAULT_DRIVER_REGISTRY;
    }

    @Override
    public List<Setting<?>> getSettings() {
        List<Setting<?>> settings = new ArrayList<>(ExternalKnnSettings.getSettings(driverRegistry));
        settings.add(ShardPartitioner.ROUTING_ID_FIELD);
        settings.add(ExternalSliceQuery.CACHE_ID_LOOKUP);
        return List.copyOf(settings);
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
        ExternalKnnService service = new ExternalKnnService(
            settings,
            services.clusterService(),
            services.threadPool(),
            driverRegistry
        );
        serviceRef.set(service);
        return List.of(service);
    }

    @Override
    public void reload(Settings settingsToLoad) {
        ExternalKnnService service = serviceRef.get();
        if (service != null) {
            service.reloadCredentials(settingsToLoad);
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
}
