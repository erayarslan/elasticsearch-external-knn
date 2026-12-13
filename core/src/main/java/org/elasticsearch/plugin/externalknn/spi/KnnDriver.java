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

package org.elasticsearch.plugin.externalknn.spi;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.model.KnnSearchRequest;
import org.elasticsearch.plugin.externalknn.model.ShardContext;

/**
 * Runtime connection/execution driver for a single configured named external KNN provider.
 */
public interface KnnDriver extends AutoCloseable {

    String providerName();

    String type();

    DriverCapabilities capabilities();

    /**
     * Current request timeout in nanoseconds (used as a defensive upper bound on shard-local waits).
     */
    long timeoutNanos();

    /**
     * Validates a query request against this driver's rules (called before execution so invalid
     * options/metrics/filters fail fast with HTTP 400 rather than silently falling back).
     */
    void validateRequest(KnnSearchRequest request, boolean shardMode);

    /**
     * Executes a global top-{@code k} search for {@code execution_mode=coordinator}.
     */
    void searchGlobal(KnnSearchRequest request, ActionListener<KnnHitList> listener);

    /**
     * Executes a targeted single-shard search for {@code execution_mode=shard} (1-hop, no cross-shard
     * scatter-gather).
     */
    void searchShard(ShardContext shard, KnnSearchRequest request, ActionListener<KnnHitList> listener);

    /**
     * Atomically applies updated dynamic cluster settings for this provider.
     */
    void updateDynamicSettings(Settings mergedProviderSettings);

    /**
     * Reloads secure keystore credentials/certificates for this provider.
     */
    void reloadCredentials(Settings secureSettings);

    @Override
    void close();
}
