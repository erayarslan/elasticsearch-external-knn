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
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.plugin.externalknn.driver.redis.RedisHybridPolicy;
import org.elasticsearch.plugin.externalknn.driver.redis.RedisQueryOptions;
import org.elasticsearch.plugin.externalknn.driver.vespa.VespaKnnDriver;
import org.elasticsearch.plugin.externalknn.driver.vespa.VespaQueryOptions;
import org.elasticsearch.plugin.externalknn.driver.vespa.VespaTargetHitsMode;
import org.elasticsearch.plugin.externalknn.driver.vespa.VespaVectorEncoding;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnService;
import org.elasticsearch.plugin.externalknn.es.ExternalKnnQueryBuilder;
import org.elasticsearch.plugin.externalknn.es.ExternalScoreQueryBuilder;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.ExecutionMode;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.model.KnnSearchRequest;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;
import org.elasticsearch.plugin.externalknn.model.ScoreNormalization;
import org.elasticsearch.plugin.externalknn.model.ScoreSemantics;
import org.elasticsearch.plugin.externalknn.model.ShardContext;
import org.elasticsearch.plugin.externalknn.spi.DriverCapabilities;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryValidationException;
import org.elasticsearch.plugin.externalknn.spi.DriverRegistry;
import org.elasticsearch.plugin.externalknn.spi.KnnDriver;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;

public class ExternalKnnQueryBuilderTests extends ESTestCase {

    private static final DriverRegistry REGISTRY = ExternalKnnPlugin.defaultDriverRegistry();

    public void testXContentAndStreamRoundTripWithRedisAndVespaOptions() throws Exception {
        ExternalKnnQueryBuilder redisQuery = new ExternalKnnQueryBuilder(
            "redis_fast",
            "idx:products:shard_{shard_id}",
            "embedding",
            new float[] { 0.1f, 0.2f, 0.3f },
            "ext_id",
            50,
            "catalog",
            "@category:{audio}",
            DistanceMetric.COSINE,
            false,
            ExecutionMode.SHARD,
            new RedisQueryOptions(128, RedisHybridPolicy.ADHOC_BF, "doc:"),
            null
        ).boost(2.0f).queryName("redis_clause");

        ExternalKnnQueryBuilder redisJsonRoundTrip = roundTripXContent(redisQuery);
        assertThat(redisJsonRoundTrip, equalTo(redisQuery));
        assertThat(redisJsonRoundTrip.hashCode(), equalTo(redisQuery.hashCode()));

        ExternalKnnQueryBuilder redisStreamRoundTrip = roundTripStream(redisQuery);
        assertThat(redisStreamRoundTrip, equalTo(redisQuery));

        ExternalKnnQueryBuilder vespaQuery = new ExternalKnnQueryBuilder(
            "vespa_prod",
            "products",
            "embedding",
            new float[] { 0.4f, 0.5f },
            "ext_id",
            100,
            "catalog",
            "es_shard_id = {shard_id} and in_stock = true",
            null,
            true,
            ExecutionMode.SHARD,
            new VespaQueryOptions(
                "semantic_hnsw",
                "q_vec",
                200,
                true,
                "id_only",
                true,
                VespaTargetHitsMode.TOTAL_TARGET_HITS,
                ScoreNormalization.SIGMOID,
                VespaVectorEncoding.HEX,
                false
            ),
            null
        );

        ExternalKnnQueryBuilder vespaJsonRoundTrip = roundTripXContent(vespaQuery);
        assertThat(vespaJsonRoundTrip, equalTo(vespaQuery));
        assertThat(vespaJsonRoundTrip.hashCode(), equalTo(vespaQuery.hashCode()));

        ExternalKnnQueryBuilder vespaStreamRoundTrip = roundTripStream(vespaQuery);
        assertThat(vespaStreamRoundTrip, equalTo(vespaQuery));
    }

    public void testRejectsMultipleDriverOptionBlocksAndUnknownBlocks() {
        String dualBlocksJson = """
            {
              "index": "products",
              "field": "embedding",
              "vector": [0.1, 0.2],
              "redis": { "ef_runtime": 64 },
              "vespa": { "ranking_profile": "semantic" }
            }
            """;
        ParsingException dualEx = expectThrows(ParsingException.class, () -> parseJson(dualBlocksJson));
        assertThat(dualEx.getMessage(), containsString("multiple driver option blocks"));

        String unknownBlockJson = """
            {
              "index": "products",
              "field": "embedding",
              "vector": [0.1, 0.2],
              "qdrant": { "hnsw_ef": 64 }
            }
            """;
        ParsingException unknownEx = expectThrows(ParsingException.class, () -> parseJson(unknownBlockJson));
        assertThat(unknownEx.getMessage(), containsString("unknown driver option block"));
    }

    public void testRejectsShardPlaceholderInCoordinatorMode() {
        expectThrows(
            IllegalArgumentException.class,
            () -> new ExternalKnnQueryBuilder(
                "redis_fast",
                "idx_shard_{shard_id}",
                "embedding",
                new float[] { 1f },
                "ext_id",
                10,
                null,
                null,
                null,
                true,
                ExecutionMode.COORDINATOR,
                null,
                null
            )
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new ExternalKnnQueryBuilder(
                "vespa_prod",
                "products",
                "embedding",
                new float[] { 1f },
                "ext_id",
                10,
                null,
                "es_shard_id = {shard_id}",
                null,
                true,
                ExecutionMode.COORDINATOR,
                null,
                null
            )
        );
    }

    public void testDoRewriteRejectsProviderMismatchAndUnknownProviderFast() {
        KnnDriver fakeVespa = new StubDriver("vespa_prod", "vespa", VespaKnnDriver.CAPABILITIES, true);
        ExternalKnnService service = new ExternalKnnService(
            REGISTRY,
            Map.of("vespa_prod", fakeVespa),
            "vespa_prod",
            () -> ClusterState.EMPTY_STATE,
            null
        );

        QueryRewriteContext ctx = new CapturingRewriteContext();

        // Unknown provider name fails fast with DriverQueryValidationException (HTTP 400)
        ExternalKnnQueryBuilder unknownProv = new ExternalKnnQueryBuilder(
            "does_not_exist",
            "products",
            "embedding",
            new float[] { 1f },
            "ext_id",
            10,
            null,
            null,
            null,
            true,
            null,
            null,
            () -> service
        );
        expectThrows(DriverQueryValidationException.class, () -> unknownProv.rewrite(ctx));

        // Redis options block sent to Vespa provider fails fast with DriverQueryValidationException
        ExternalKnnQueryBuilder wrongOpts = new ExternalKnnQueryBuilder(
            "vespa_prod",
            "products",
            "embedding",
            new float[] { 1f },
            "ext_id",
            10,
            null,
            null,
            null,
            true,
            null,
            new RedisQueryOptions(64, null, null),
            () -> service
        );
        DriverQueryValidationException mismatch = expectThrows(DriverQueryValidationException.class, () -> wrongOpts.rewrite(ctx));
        assertThat(mismatch.getMessage(), containsString("does not match provider"));

        // Explicit metric sent to Vespa driver fails fast
        ExternalKnnQueryBuilder metricOnVespa = new ExternalKnnQueryBuilder(
            "vespa_prod",
            "products",
            "embedding",
            new float[] { 1f },
            "ext_id",
            10,
            null,
            null,
            DistanceMetric.L2,
            true,
            null,
            null,
            () -> service
        );
        expectThrows(DriverQueryValidationException.class, () -> metricOnVespa.rewrite(ctx));
    }

    public void testDoRewritePass1ToPass2SurvivesDynamicModeFlipAndStampsShardProvider() throws Exception {
        AtomicInteger globalCalls = new AtomicInteger(0);
        KnnDriver fakeRedis = new StubDriver("redis_fast", "redis", new DriverCapabilities(ScoreSemantics.DISTANCE, true, true, true), false) {
            @Override
            public void searchGlobal(KnnSearchRequest request, ActionListener<KnnHitList> listener) {
                globalCalls.incrementAndGet();
                listener.onResponse(new KnnHitList(new long[] { 42L }, new float[] { 0.9f }, 1));
            }
        };
        ExternalKnnService service = new ExternalKnnService(
            REGISTRY,
            Map.of("redis_fast", fakeRedis),
            null, // sole provider auto-selected!
            () -> ClusterState.EMPTY_STATE,
            null
        );
        service.setExecutionMode(ExecutionMode.COORDINATOR);

        CapturingRewriteContext ctx = new CapturingRewriteContext();
        ExternalKnnQueryBuilder q1 = new ExternalKnnQueryBuilder(
            null,
            "idx",
            "emb",
            new float[] { 1f, 0f },
            "ext_id",
            5,
            null,
            null,
            null,
            true,
            null,
            null,
            () -> service
        );
        ExternalKnnQueryBuilder q2 = new ExternalKnnQueryBuilder(
            null,
            "idx",
            "emb",
            new float[] { 0f, 1f },
            "ext_id",
            5,
            null,
            null,
            null,
            true,
            null,
            null,
            () -> service
        );

        // Pass 1 for q1 latches COORDINATOR mode on this QueryRewriteContext
        QueryBuilder pass1Q1 = q1.rewrite(ctx);
        assertThat(pass1Q1, instanceOf(ExternalKnnQueryBuilder.class));
        assertThat(((ExternalKnnQueryBuilder) pass1Q1).executionMode(), equalTo(ExecutionMode.COORDINATOR));
        assertThat(((ExternalKnnQueryBuilder) pass1Q1).provider(), equalTo("redis_fast"));

        // Flip cluster execution_mode to SHARD mid-flight before q2 and Pass 2!
        service.setExecutionMode(ExecutionMode.SHARD);

        // q2 in same request still uses latched COORDINATOR mode
        QueryBuilder pass1Q2 = q2.rewrite(ctx);
        assertThat(((ExternalKnnQueryBuilder) pass1Q2).executionMode(), equalTo(ExecutionMode.COORDINATOR));

        // Execute async actions
        ctx.runAsyncActions();
        assertThat(globalCalls.get(), equalTo(2));

        // Pass 2 completes cleanly into ExternalScoreQueryBuilder even though cluster mode is now SHARD
        QueryBuilder pass2Q1 = pass1Q1.rewrite(ctx);
        assertThat(pass2Q1, instanceOf(ExternalScoreQueryBuilder.class));
        assertThat(((ExternalScoreQueryBuilder) pass2Q1).ids(), equalTo(new long[] { 42L }));

        // Fresh request now picks up SHARD mode and stamps concrete provider + SHARD
        CapturingRewriteContext shardCtx = new CapturingRewriteContext();
        QueryBuilder shardRewritten = q1.rewrite(shardCtx);
        assertThat(shardRewritten, instanceOf(ExternalKnnQueryBuilder.class));
        ExternalKnnQueryBuilder stamped = (ExternalKnnQueryBuilder) shardRewritten;
        assertThat(stamped.executionMode(), equalTo(ExecutionMode.SHARD));
        assertThat(stamped.provider(), equalTo("redis_fast"));
        assertThat(shardCtx.actions.size(), equalTo(0));
    }

    public void testClauseCapEnforcedAcrossCoordinatorAndShardClauses() {
        KnnDriver fakeRedis = new StubDriver("redis_fast", "redis", new DriverCapabilities(ScoreSemantics.DISTANCE, true, true, true), false);
        ExternalKnnService service = new ExternalKnnService(
            REGISTRY,
            Map.of("redis_fast", fakeRedis),
            "redis_fast",
            () -> ClusterState.EMPTY_STATE,
            null
        );

        CapturingRewriteContext ctx = new CapturingRewriteContext();
        BoolQueryBuilder bool = new BoolQueryBuilder();
        for (int i = 0; i <= QueryValidation.MAX_CLAUSES_PER_REQUEST; i++) {
            bool.should(
                new ExternalKnnQueryBuilder(
                    "redis_fast",
                    "idx_" + i,
                    "emb",
                    new float[] { 1f },
                    "ext_id",
                    5,
                    null,
                    null,
                    null,
                    true,
                    (i % 2 == 0) ? ExecutionMode.COORDINATOR : ExecutionMode.SHARD,
                    null,
                    () -> service
                )
            );
        }
        IllegalArgumentException ex = expectThrows(IllegalArgumentException.class, () -> bool.rewrite(ctx));
        assertThat(ex.getMessage(), containsString("exceeded maximum distinct clauses"));
    }

    private static ExternalKnnQueryBuilder parseJson(String json) throws Exception {
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            assertThat(parser.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
            return ExternalKnnQueryBuilder.fromXContent(parser, REGISTRY, null);
        }
    }

    private static ExternalKnnQueryBuilder roundTripXContent(ExternalKnnQueryBuilder original) throws Exception {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            original.toXContent(builder, org.elasticsearch.xcontent.ToXContent.EMPTY_PARAMS);
            String json = BytesReference.bytes(builder).utf8ToString();
            try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
                assertThat(parser.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
                assertThat(parser.nextToken(), equalTo(XContentParser.Token.FIELD_NAME));
                assertThat(parser.currentName(), equalTo(ExternalKnnQueryBuilder.NAME));
                assertThat(parser.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
                ExternalKnnQueryBuilder parsed = ExternalKnnQueryBuilder.fromXContent(parser, REGISTRY, null);
                assertThat(parsed, notNullValue());
                return parsed;
            }
        }
    }

    private static ExternalKnnQueryBuilder roundTripStream(ExternalKnnQueryBuilder original) throws Exception {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            original.writeTo(out);
            return new ExternalKnnQueryBuilder(out.bytes().streamInput(), REGISTRY, null);
        }
    }

    private static final class CapturingRewriteContext extends QueryRewriteContext {
        final List<BiConsumer<org.elasticsearch.client.internal.Client, ActionListener<?>>> actions = new ArrayList<>();

        CapturingRewriteContext() {
            super(XContentParserConfiguration.EMPTY, null, System::currentTimeMillis);
        }

        @Override
        public void registerAsyncAction(BiConsumer<org.elasticsearch.client.internal.Client, ActionListener<?>> asyncAction) {
            actions.add(asyncAction);
        }

        void runAsyncActions() {
            for (var action : actions) {
                action.accept(null, ActionListener.wrap(r -> {}, e -> {
                    throw new RuntimeException(e);
                }));
            }
        }
    }

    private static class StubDriver implements KnnDriver {
        private final String name;
        private final String type;
        private final DriverCapabilities caps;
        private final boolean rejectMetric;

        StubDriver(String name, String type, DriverCapabilities caps, boolean rejectMetric) {
            this.name = name;
            this.type = type;
            this.caps = caps;
            this.rejectMetric = rejectMetric;
        }

        @Override
        public String providerName() {
            return name;
        }

        @Override
        public String type() {
            return type;
        }

        @Override
        public DriverCapabilities capabilities() {
            return caps;
        }

        @Override
        public long timeoutNanos() {
            return 1_000_000_000L;
        }

        @Override
        public void validateRequest(KnnSearchRequest request, boolean shardMode) {
            if (rejectMetric && request.distanceMetric() != null) {
                throw new DriverQueryValidationException("Vespa rejects explicit metric");
            }
        }

        @Override
        public void searchGlobal(KnnSearchRequest request, ActionListener<KnnHitList> listener) {
            listener.onResponse(KnnHitList.EMPTY);
        }

        @Override
        public void searchShard(ShardContext shard, KnnSearchRequest request, ActionListener<KnnHitList> listener) {
            listener.onResponse(KnnHitList.EMPTY);
        }

        @Override
        public void updateDynamicSettings(Settings mergedProviderSettings) {}

        @Override
        public void reloadCredentials(Settings secureSettings) {}

        @Override
        public void close() {}
    }
}
