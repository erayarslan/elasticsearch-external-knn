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

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;

@ThreadLeakFilters(defaultFilters = true, filters = ForkJoinCommonPoolThreadFilter.class)
public class AsyncMilvusClientTests extends ESTestCase {

    public void testScatterGatherMergePartialAndShardMode() throws Exception {
        ExecutorService exec = Executors.newFixedThreadPool(4);
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        try (
            MockMilvusServer s0 = MockMilvusServer.http(req -> {
                assertThat(req.header("Authorization"), equalTo("Bearer milvus-token"));
                return MockMilvusServer.MockResponse.okJson(
                    MockMilvusServer.searchResponseJson(new long[] { 10L, 20L }, new double[] { 0.90, 0.50 })
                );
            });
            MockMilvusServer s1 = MockMilvusServer.http(
                req -> MockMilvusServer.MockResponse.okJson(
                    MockMilvusServer.searchResponseJson(new long[] { 30L, 10L }, new double[] { 0.96, 0.80 })
                )
            );
            MockMilvusServer s2 = MockMilvusServer.http(
                req -> MockMilvusServer.MockResponse.statusJson(503, "{\"code\":503,\"message\":\"busy\"}")
            );
            SecureString apiKey = new SecureString("milvus-token".toCharArray());
            AsyncMilvusClient client = new AsyncMilvusClient(
                exec,
                null,
                sched,
                List.of(s0.baseUrl(), s1.baseUrl(), s2.baseUrl()),
                MilvusHttpVersion.HTTP2,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                32,
                true,
                true,
                "default",
                100,
                "Eventually",
                true,
                "Authorization",
                "Bearer",
                apiKey,
                null
            )
        ) {
            CompletableFuture<KnnHitList> fut = new CompletableFuture<>();
            client.searchGlobal(
                "bench_milvus",
                "embedding",
                new float[] { 1.0f, 0.0f },
                "ext_id",
                2,
                null,
                DistanceMetric.COSINE,
                MilvusQueryOptions.EMPTY,
                ActionListener.wrap(fut::complete, fut::completeExceptionally)
            );
            KnnHitList hits = fut.get(5, TimeUnit.SECONDS);
            assertThat(hits.size(), equalTo(2));
            assertThat(hits.ids()[0], equalTo(30L));
            assertThat((double) hits.scores()[0], closeTo((1.0 + 0.96) / 2.0, 1e-5));
            assertThat(hits.ids()[1], equalTo(10L));
            assertThat((double) hits.scores()[1], closeTo((1.0 + 0.90) / 2.0, 1e-5));
            assertThat(hits.partialFailureMessage(), notNullValue());
            assertThat(hits.partialFailureMessage(), containsString("1/3"));

            // Shard mode hits ONLY shard 1 with {shard_id} substituted in partition_names
            s0.resetRecorded();
            s1.resetRecorded();
            s2.resetRecorded();
            CompletableFuture<KnnHitList> shardFut = new CompletableFuture<>();
            client.searchShard(
                1,
                "bench_milvus",
                "embedding",
                new float[] { 1.0f, 0.0f },
                "ext_id",
                5,
                null,
                DistanceMetric.COSINE,
                new MilvusQueryOptions(null, 64, null, null, null, List.of("shard_{shard_id}"), null, true),
                ActionListener.wrap(shardFut::complete, shardFut::completeExceptionally)
            );
            KnnHitList shardHits = shardFut.get(5, TimeUnit.SECONDS);
            assertThat(shardHits.size(), equalTo(2));
            assertThat(s0.requestCount(), equalTo(0));
            assertThat(s1.requestCount(), equalTo(1));
            assertThat(s2.requestCount(), equalTo(0));
            assertThat(s1.lastRequest().body(), containsString("\"partitionNames\":[\"shard_1\"]"));
            assertThat(s1.lastRequest().body(), containsString("\"ef\":64"));
        } finally {
            exec.shutdownNow();
            sched.shutdownNow();
        }
    }

    public void testClusterRoundRobinFailoverOn503() throws Exception {
        ExecutorService exec = Executors.newFixedThreadPool(2);
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        try (
            MockMilvusServer bad = MockMilvusServer.http(
                req -> MockMilvusServer.MockResponse.statusJson(503, "{\"code\":503,\"message\":\"overloaded\"}")
            );
            MockMilvusServer good = MockMilvusServer.http(
                req -> MockMilvusServer.MockResponse.okJson(
                    MockMilvusServer.searchResponseJson(new long[] { 55L }, new double[] { 0.80 })
                )
            );
            AsyncMilvusClient client = new AsyncMilvusClient(
                exec,
                null,
                sched,
                List.of(bad.baseUrl(), good.baseUrl()),
                MilvusHttpVersion.HTTP2,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                false,
                false,
                null,
                0,
                null,
                true,
                "Authorization",
                "Bearer",
                null,
                null
            )
        ) {
            CompletableFuture<KnnHitList> fut = new CompletableFuture<>();
            client.searchGlobal(
                "bench_milvus",
                "embedding",
                new float[] { 1.0f, 0.0f },
                "ext_id",
                5,
                null,
                DistanceMetric.COSINE,
                MilvusQueryOptions.EMPTY,
                ActionListener.wrap(fut::complete, fut::completeExceptionally)
            );
            KnnHitList hits = fut.get(5, TimeUnit.SECONDS);
            assertThat(hits.size(), equalTo(1));
            assertThat(hits.ids()[0], equalTo(55L));
            assertThat(bad.requestCount(), equalTo(1));
            assertThat(good.requestCount(), equalTo(1));
        } finally {
            exec.shutdownNow();
            sched.shutdownNow();
        }
    }

    public void testTimeoutAndSaturation() throws Exception {
        ExecutorService exec = Executors.newFixedThreadPool(2);
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        try (
            MockMilvusServer slow = MockMilvusServer.http(
                req -> MockMilvusServer.MockResponse.delayedOkJson(
                    MockMilvusServer.searchResponseJson(new long[] { 1L }, new double[] { 0.5 }),
                    500L
                )
            );
            AsyncMilvusClient client = new AsyncMilvusClient(
                exec,
                null,
                sched,
                List.of(slow.baseUrl()),
                MilvusHttpVersion.HTTP1_1,
                TimeValue.timeValueMillis(80),
                TimeValue.timeValueSeconds(2),
                1,
                false,
                false,
                null,
                0,
                null,
                true,
                "Authorization",
                "Bearer",
                null,
                null
            )
        ) {
            CompletableFuture<KnnHitList> f1 = new CompletableFuture<>();
            CompletableFuture<KnnHitList> f2 = new CompletableFuture<>();
            client.searchGlobal(
                "bench_milvus",
                "embedding",
                new float[] { 1.0f, 0.0f },
                "ext_id",
                5,
                null,
                DistanceMetric.COSINE,
                MilvusQueryOptions.EMPTY,
                ActionListener.wrap(f1::complete, f1::completeExceptionally)
            );
            client.searchGlobal(
                "bench_milvus",
                "embedding",
                new float[] { 1.0f, 0.0f },
                "ext_id",
                5,
                null,
                DistanceMetric.COSINE,
                MilvusQueryOptions.EMPTY,
                ActionListener.wrap(f2::complete, f2::completeExceptionally)
            );
            Throwable satErr = expectThrows(Exception.class, () -> f2.get(2, TimeUnit.SECONDS)).getCause();
            assertTrue("Expected MilvusSaturatedException, got " + satErr, satErr instanceof AsyncMilvusClient.MilvusSaturatedException);

            Throwable timeoutErr = expectThrows(Exception.class, () -> f1.get(3, TimeUnit.SECONDS)).getCause();
            assertTrue("Expected TimeoutException, got " + timeoutErr, timeoutErr instanceof TimeoutException);
        } finally {
            exec.shutdownNow();
            sched.shutdownNow();
        }
    }
}
