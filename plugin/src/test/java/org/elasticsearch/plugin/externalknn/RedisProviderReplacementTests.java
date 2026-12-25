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

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugin.externalknn.driver.redis.MockRedisServer;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnService;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnSettings;
import org.elasticsearch.plugin.externalknn.model.KnnSearchRequest;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ExecutorBuilder;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class RedisProviderReplacementTests extends ESTestCase {
    private static final int PROVIDER_COUNT = 3;

    private static Settings providers(String group, int port) {
        Settings.Builder settings = Settings.builder();
        for (int i = 0; i < PROVIDER_COUNT; i++) {
            String prefix = "external_knn.providers." + group + i + ".";
            settings.put(prefix + "type", "redis")
                .put(prefix + "host", "127.0.0.1")
                .put(prefix + "port", port)
                .put(prefix + "timeout", "5s");
        }
        return settings.build();
    }

    public void testReplacementAtLimitAndRecoveryAfterRepeatedSwap() throws Exception {
        checkReplacement(6, true);
    }

    public void testReplacementWithSpareWorkers() throws Exception {
        checkReplacement(9, false);
    }

    public void testReplacingIdleGenerationWhilePriorDrainsReclaimsSelectorSlots() throws Exception {
        var registry = ExternalKnnPlugin.defaultDriverRegistry();
        Settings settings = Settings.builder().put("external_knn.max_worker_threads", 6).build();
        var plugin = new ExternalKnnPlugin(settings);
        var pool = new TestThreadPool("knn-idle-swap-test", plugin.getExecutorBuilders(settings).toArray(ExecutorBuilder<?>[]::new));
        CountDownLatch oldArrived = new CountDownLatch(PROVIDER_COUNT);
        CountDownLatch releaseOld = new CountDownLatch(1);
        try (var server = new MockRedisServer(args -> {
            if (oldArrived.getCount() > 0) {
                oldArrived.countDown();
                try {
                    releaseOld.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 42 }, new float[] { 0.1f });
        })) {
            ClusterSettings updates = new ClusterSettings(settings, Set.copyOf(ExternalKnnSettings.getSettings(registry)));
            ClusterService cs = mock(ClusterService.class);
            when(cs.getClusterSettings()).thenReturn(updates);
            when(cs.state()).thenReturn(ClusterState.EMPTY_STATE);
            try (var service = new ExternalKnnService(settings, cs, pool, registry)) {
                // Generation 1 ("old0..2") holds 3/6 selector slots with active in-flight requests.
                updates.applySettings(providers("old", server.port()));
                var oldPending = new ArrayList<CompletableFuture<ExternalKnnService.PartitionResult>>();
                for (int i = 0; i < PROVIDER_COUNT; i++) {
                    oldPending.add(search(service, "old" + i));
                }
                assertTrue("All 3 old requests must reach Redis", oldArrived.await(3, TimeUnit.SECONDS));

                // Generation 2 ("mid0..2") takes the remaining 3/6 slots, completes its searches, and becomes IDLE.
                updates.applySettings(providers("mid", server.port()));
                for (int i = 0; i < PROVIDER_COUNT; i++) {
                    assertArrayEquals(new long[] { 42 }, search(service, "mid" + i).get(3, TimeUnit.SECONDS).scoreQuery().ids());
                }

                // Replace idle Generation 2 -> Generation 3 ("third0..2") while Generation 1 is STILL draining!
                // Phase 1 must immediately retire idle mid0..2 so third0..2 reclaims their 3 selector slots cleanly.
                updates.applySettings(providers("third", server.port()));
                for (int i = 0; i < PROVIDER_COUNT; i++) {
                    assertArrayEquals(new long[] { 42 }, search(service, "third" + i).get(3, TimeUnit.SECONDS).scoreQuery().ids());
                }

                releaseOld.countDown();
                for (var result : oldPending) {
                    assertArrayEquals(new long[] { 42 }, result.get(3, TimeUnit.SECONDS).scoreQuery().ids());
                }
            }
        } finally {
            releaseOld.countDown();
            ThreadPool.terminate(pool, 5, TimeUnit.SECONDS);
        }
    }

    private static CompletableFuture<ExternalKnnService.PartitionResult> search(ExternalKnnService service, String name) throws Exception {
        var result = new CompletableFuture<ExternalKnnService.PartitionResult>();
        service.searchAndPartitionWithDiagnostics(
            service.resolveProvider(name),
            new KnnSearchRequest("idx", "vec", new float[] { 1f }, "ext_id", 5, null, null, null),
            null,
            ActionListener.wrap(result::complete, result::completeExceptionally)
        );
        return result;
    }

    private void checkReplacement(int workers, boolean repeat) throws Exception {
        var registry = ExternalKnnPlugin.defaultDriverRegistry();
        Settings settings = Settings.builder().put("external_knn.max_worker_threads", workers).build();
        var plugin = new ExternalKnnPlugin(settings);
        var pool = new TestThreadPool("knn-swap-test", plugin.getExecutorBuilders(settings).toArray(ExecutorBuilder<?>[]::new));
        var selectors = (ThreadPoolExecutor) pool.executor(ExternalKnnService.SELECTOR_EXECUTOR_NAME);
        CountDownLatch arrived = new CountDownLatch(2 * PROVIDER_COUNT);
        CountDownLatch sendReplies = new CountDownLatch(1);
        try (var server = new MockRedisServer(args -> {
            arrived.countDown();
            try {
                sendReplies.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 42 }, new float[] { 0.1f });
        })) {
            ClusterSettings updates = new ClusterSettings(settings, Set.copyOf(ExternalKnnSettings.getSettings(registry)));
            ClusterService cs = mock(ClusterService.class);
            when(cs.getClusterSettings()).thenReturn(updates);
            when(cs.state()).thenReturn(ClusterState.EMPTY_STATE);
            try (var service = new ExternalKnnService(settings, cs, pool, registry)) {
                var pending = new ArrayList<CompletableFuture<ExternalKnnService.PartitionResult>>();
                // Hold every reply until all old and new selectors have issued their requests.
                for (String group : List.of("old", "new")) {
                    updates.applySettings(providers(group, server.port()));
                    for (int i = 0; i < PROVIDER_COUNT; i++) {
                        pending.add(search(service, group + i));
                    }
                }
                assertTrue("All six requests should reach Redis", arrived.await(3, TimeUnit.SECONDS));
                if (repeat) {
                    // Another replacement fills the registry while both earlier generations drain.
                    updates.applySettings(providers("third", server.port()));
                    var excess = search(service, "third0");
                    ExecutionException failure = expectThrows(ExecutionException.class, () -> excess.get(1, TimeUnit.SECONDS));
                    assertTrue(failure.getCause() instanceof RejectedExecutionException);
                    assertTrue(selectors.getQueue().isEmpty());
                }
                sendReplies.countDown();
                for (var result : pending) {
                    assertArrayEquals(new long[] { 42 }, result.get(3, TimeUnit.SECONDS).scoreQuery().ids());
                }
                assertBusy(() -> assertEquals(repeat ? 0 : PROVIDER_COUNT, selectors.getActiveCount()));
                // A rejected loop start must be retryable once old selectors exit.
                String current = repeat ? "third0" : "new0";
                assertArrayEquals(new long[] { 42 }, search(service, current).get(3, TimeUnit.SECONDS).scoreQuery().ids());
            }
        } finally {
            sendReplies.countDown();
            ThreadPool.terminate(pool, 5, TimeUnit.SECONDS);
        }
    }
}
