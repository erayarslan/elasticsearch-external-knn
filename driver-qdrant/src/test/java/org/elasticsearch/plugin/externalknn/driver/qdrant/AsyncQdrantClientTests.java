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

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.test.ESTestCase;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;

@ThreadLeakFilters(defaultFilters = true, filters = ForkJoinCommonPoolThreadFilter.class)
public class AsyncQdrantClientTests extends ESTestCase {

    private ExecutorService executor;
    private ScheduledExecutorService scheduler;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        executor = Executors.newFixedThreadPool(4);
        scheduler = Executors.newSingleThreadScheduledExecutor();
    }

    @Override
    public void tearDown() throws Exception {
        scheduler.shutdownNow();
        executor.shutdownNow();
        super.tearDown();
    }

    public void testApiKeyAuthReloadAndPlaintextHttp2AvoidsH2cUpgrade() throws Exception {
        try (
            MockQdrantServer qdrant = MockQdrantServer.http(req -> {
                String key = req.header("api-key");
                if ("secret-v1".equals(key)) {
                    return MockQdrantServer.MockResponse.okJson(
                        MockQdrantServer.queryResponseJson(new long[] { 10L, 20L }, new double[] { 0.90d, 0.60d })
                    );
                }
                if ("secret-v2".equals(key)) {
                    return MockQdrantServer.MockResponse.okJson(
                        MockQdrantServer.queryResponseJson(new long[] { 30L }, new double[] { 0.96d })
                    );
                }
                return MockQdrantServer.MockResponse.statusJson(401, "{\"status\":{\"error\":\"unauthorized\"}}");
            });
            SecureString initialKey = new SecureString("secret-v1".toCharArray());
            AsyncQdrantClient client = new AsyncQdrantClient(
                executor,
                null,
                scheduler,
                List.of(qdrant.baseUrl()),
                QdrantHttpVersion.HTTP_2,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                false,
                true,
                100,
                false,
                false,
                true,
                null,
                "api-key",
                "",
                initialKey,
                null
            )
        ) {
            KnnHitList first = searchGlobalSync(client, "products", "embedding", new float[] { 1f, 0f }, 5, null, QdrantQueryOptions.EMPTY);
            assertThat(first.size(), equalTo(2));
            assertThat(first.ids()[0], equalTo(10L));
            assertThat((double) first.scores()[0], closeTo(0.95d, 1e-5)); // (1 + 0.90)/2
            assertNull("Plaintext http:// POST must not send Upgrade: h2c", qdrant.lastRequest().header("Upgrade"));
            assertNull("Plaintext http:// POST must not send HTTP2-Settings", qdrant.lastRequest().header("HTTP2-Settings"));

            try (SecureString rotatedKey = new SecureString("secret-v2".toCharArray())) {
                client.reloadCredentials(rotatedKey, null);
            }
            KnnHitList second = searchGlobalSync(client, "products", "embedding", new float[] { 1f, 0f }, 5, null, QdrantQueryOptions.EMPTY);
            assertThat(second.size(), equalTo(1));
            assertThat(second.ids()[0], equalTo(30L));
            assertThat(client.inFlightRequests(), equalTo(0));
        }
    }

    public void testScatterGatherMergePartialResultsAndShardRouting() throws Exception {
        try (
            MockQdrantServer s0 = MockQdrantServer.http(
                req -> MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[] { 100L }, new double[] { 0.80d }))
            );
            MockQdrantServer s1 = MockQdrantServer.http(
                req -> MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[] { 200L }, new double[] { 0.96d }))
            );
            MockQdrantServer s2 = MockQdrantServer.http(
                req -> MockQdrantServer.MockResponse.statusJson(503, "{\"status\":{\"error\":\"node busy\"}}")
            );
            AsyncQdrantClient client = new AsyncQdrantClient(
                executor,
                null,
                scheduler,
                List.of(s0.baseUrl(), s1.baseUrl(), s2.baseUrl()),
                QdrantHttpVersion.HTTP_2,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                32,
                true, // scatter_gather enabled
                true, // allow_partial_results enabled
                100,
                false,
                false,
                true,
                null,
                "api-key",
                "",
                null,
                null
            )
        ) {
            KnnHitList merged = searchGlobalSync(client, "bench", "embedding", new float[] { 1f, 0f }, 5, null, QdrantQueryOptions.EMPTY);
            assertThat(merged.size(), equalTo(2));
            assertThat(merged.ids()[0], equalTo(200L)); // score (1+0.96)/2 = 0.98
            assertThat(merged.ids()[1], equalTo(100L)); // score (1+0.80)/2 = 0.90
            assertThat(merged.partialFailureMessage(), notNullValue());
            assertThat(merged.partialFailureMessage(), containsString("1/3"));

            // Shard mode targets ONLY deterministic endpoints[shardId % 3] and resolves {shard_id} in shard_key
            s0.resetRecorded();
            s1.resetRecorded();
            s2.resetRecorded();
            QdrantQueryOptions shardOpts = new QdrantQueryOptions(null, null, null, null, "sk_{shard_id}", null, null, null);
            KnnHitList shard1Hits = searchShardSync(client, 1, "bench", "embedding", new float[] { 1f, 0f }, 5, null, shardOpts);
            assertThat(shard1Hits.size(), equalTo(1));
            assertThat(shard1Hits.ids()[0], equalTo(200L));
            assertThat(s0.requestCount(), equalTo(0));
            assertThat(s1.requestCount(), equalTo(1));
            assertThat(s2.requestCount(), equalTo(0));
            assertThat(s1.lastRequest().body(), containsString("\"shard_key\":\"sk_1\""));
            assertThat(client.inFlightRequests(), equalTo(0));
        }
    }

    public void testMidBodyStallTimesOutWithoutLeakingPermit() throws Exception {
        CountDownLatch releaseSocket = new CountDownLatch(1);
        ExecutorService tinyPool = Executors.newFixedThreadPool(2);
        try (ServerSocket rawServer = new ServerSocket()) {
            rawServer.bind(new InetSocketAddress("127.0.0.1", 0));
            int port = rawServer.getLocalPort();
            Thread acceptThread = new Thread(() -> {
                try (Socket sock = rawServer.accept()) {
                    sock.getInputStream().read(new byte[1024]);
                    OutputStream out = sock.getOutputStream();
                    out.write(
                        ("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 5000\r\n\r\n{\"result\":{")
                            .getBytes(StandardCharsets.US_ASCII)
                    );
                    out.flush();
                    releaseSocket.await(5, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                    // closed by test
                }
            }, "qdrant-midbody-stall-test");
            acceptThread.setDaemon(true);
            acceptThread.start();

            try (
                AsyncQdrantClient client = new AsyncQdrantClient(
                    tinyPool,
                    null,
                    scheduler,
                    List.of("http://127.0.0.1:" + port),
                    QdrantHttpVersion.HTTP_1_1,
                    TimeValue.timeValueMillis(250),
                    TimeValue.timeValueSeconds(2),
                    16,
                    false,
                    false,
                    0,
                    false,
                    false,
                    true,
                    null,
                    "api-key",
                    "",
                    null,
                    null
                )
            ) {
                ExecutionException ex = expectThrows(
                    ExecutionException.class,
                    () -> searchGlobalSync(client, "products", "embedding", new float[] { 1f }, 5, null, QdrantQueryOptions.EMPTY)
                );
                assertThat(ex.getCause(), instanceOf(TimeoutException.class));
                assertThat(client.inFlightRequests(), equalTo(0));
            } finally {
                releaseSocket.countDown();
                acceptThread.join(2000);
            }
        } finally {
            tinyPool.shutdownNow();
        }
    }

    private static KnnHitList searchGlobalSync(
        AsyncQdrantClient client,
        String col,
        String field,
        float[] vec,
        int k,
        String filter,
        QdrantQueryOptions opts
    ) throws Exception {
        CompletableFuture<KnnHitList> future = new CompletableFuture<>();
        client.searchGlobal(col, field, vec, "ext_id", k, filter, DistanceMetric.COSINE, opts, futureListener(future));
        return future.get(5, TimeUnit.SECONDS);
    }

    private static KnnHitList searchShardSync(
        AsyncQdrantClient client,
        int shardId,
        String col,
        String field,
        float[] vec,
        int k,
        String filter,
        QdrantQueryOptions opts
    ) throws Exception {
        CompletableFuture<KnnHitList> future = new CompletableFuture<>();
        client.searchShard(shardId, col, field, vec, "ext_id", k, filter, DistanceMetric.COSINE, opts, futureListener(future));
        return future.get(5, TimeUnit.SECONDS);
    }

    private static ActionListener<KnnHitList> futureListener(CompletableFuture<KnnHitList> future) {
        return new ActionListener<>() {
            @Override
            public void onResponse(KnnHitList hits) {
                future.complete(hits);
            }

            @Override
            public void onFailure(Exception e) {
                future.completeExceptionally(e);
            }
        };
    }
}
