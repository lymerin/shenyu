/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.shenyu.plugin.divide;

import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.dto.RuleData;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.dto.convert.rule.concurrency.AdaptiveConcurrencyConfig;
import org.apache.shenyu.common.dto.convert.rule.concurrency.AdaptiveConcurrencyConfig.Mode;
import org.apache.shenyu.common.dto.convert.rule.impl.DivideRuleHandle;
import org.apache.shenyu.common.enums.LoadBalanceEnum;
import org.apache.shenyu.common.enums.RetryEnum;
import org.apache.shenyu.common.enums.RpcTypeEnum;
import org.apache.shenyu.common.utils.GsonUtils;
import org.apache.shenyu.loadbalancer.cache.UpstreamCacheManager;
import org.apache.shenyu.loadbalancer.entity.Upstream;
import org.apache.shenyu.plugin.api.ShenyuPluginChain;
import org.apache.shenyu.plugin.api.context.ShenyuContext;
import org.apache.shenyu.plugin.api.result.DefaultShenyuResult;
import org.apache.shenyu.plugin.api.result.ShenyuResult;
import org.apache.shenyu.plugin.api.utils.SpringBeanUtils;
import org.apache.shenyu.plugin.base.circuitbreaker.UpstreamCircuitBreaker;
import org.apache.shenyu.plugin.base.concurrency.AdaptiveConcurrencyPermit;
import org.apache.shenyu.plugin.base.concurrency.AdaptiveConcurrencyRegistry;
import org.apache.shenyu.plugin.base.utils.CacheKeyUtils;
import org.apache.shenyu.plugin.divide.handler.DividePluginDataHandler;
import org.apache.shenyu.plugin.httpclient.AbstractHttpClientPlugin;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Integration tests covering {@link DividePlugin}, {@link DividePluginDataHandler},
 * {@link UpstreamCircuitBreaker}, and {@link AdaptiveConcurrencyRegistry}.
 */
public final class DivideAdaptiveConcurrencyTest {

    private static final String SELECTOR_ID = "sel-adaptive-7930";

    private static final String RULE_NAME = "rule-adaptive-7930";

    private DividePluginDataHandler dataHandler;

    private DividePlugin dividePlugin;

    private SelectorData selectorData;

    private RuleData ruleData;

    private Upstream upstream;

    private String breakerKey;

    @BeforeEach
    void setUp() {
        ConfigurableApplicationContext context = mock(ConfigurableApplicationContext.class);
        when(context.getBean(ShenyuResult.class)).thenReturn(new DefaultShenyuResult());
        SpringBeanUtils.getInstance().setApplicationContext(context);

        dataHandler = new DividePluginDataHandler();
        dividePlugin = new DividePlugin();
        selectorData = SelectorData.builder().id(SELECTOR_ID).name("s").continued(true).build();
        upstream = Upstream.builder().url("127.0.0.1:18080").protocol("http://").weight(100).status(true).build();
        UpstreamCacheManager.getInstance().submit(SELECTOR_ID, List.of(upstream));
        breakerKey = UpstreamCircuitBreaker.buildKey(SELECTOR_ID, upstream);
        UpstreamCircuitBreaker.getInstance().reset(breakerKey);
        AdaptiveConcurrencyRegistry.getInstance().clear();
    }

    @AfterEach
    void tearDown() {
        if (Objects.nonNull(ruleData)) {
            dataHandler.removeRule(ruleData);
        }
        dataHandler.removeSelector(selectorData);
        UpstreamCircuitBreaker.getInstance().reset(breakerKey);
        AdaptiveConcurrencyRegistry.getInstance().clear();
    }

    @Test
    void testLocalConcurrencyRejectionDoesNotTripOrResetCircuitBreaker() {
        DivideRuleHandle handle = new DivideRuleHandle();
        handle.setLoadBalance(LoadBalanceEnum.ADAPTIVE.getName());
        handle.setRetry(0);
        AdaptiveConcurrencyConfig cfg = new AdaptiveConcurrencyConfig();
        cfg.setMode(Mode.ENFORCE.name());
        cfg.setGroup("divide-cb-test");
        cfg.setMinLimit(1);
        cfg.setMaxLimit(5);
        cfg.setInitialLimit(1);
        handle.setAdaptiveConcurrency(cfg);

        ruleData = RuleData.builder()
                .id("r-cb")
                .selectorId(SELECTOR_ID)
                .name(RULE_NAME)
                .handle(GsonUtils.getInstance().toJson(handle))
                .build();
        dataHandler.handlerRule(ruleData);
        assertNotNull(AdaptiveConcurrencyRegistry.getInstance().findBinding(CacheKeyUtils.INST.getKey(ruleData)));

        // Record 2 prior upstream failures (one shy of tripping default threshold = 3).
        UpstreamCircuitBreaker.getInstance().recordFailure(breakerKey);
        UpstreamCircuitBreaker.getInstance().recordFailure(breakerKey);

        Sinks.One<String> hold = Sinks.one();
        AbstractHttpClientPlugin<String> httpClient = new AbstractHttpClientPlugin<>(Constants.BYTES_PER_MB) {
            @Override
            protected Mono<String> doRequest(final ServerWebExchange exchange, final String httpMethod,
                                             final URI uri, final Flux<DataBuffer> body) {
                exchange.getResponse().setStatusCode(HttpStatus.OK);
                return hold.asMono();
            }

            @Override
            public int getOrder() {
                return 210;
            }

            @Override
            public String named() {
                return "testHttp";
            }
        };
        ShenyuPluginChain downstreamChain = exchange -> {
            exchange.getAttributes().put(Constants.HTTP_URI, URI.create("http://127.0.0.1:18080/api"));
            return httpClient.execute(exchange, ex -> Mono.empty());
        };

        // Hold the 1 available permit.
        final MockServerWebExchange inFlight = createExchange("/api");
        final Disposable active = dividePlugin.doExecute(inFlight, downstreamChain, selectorData, ruleData).subscribe();

        // Trigger 5 consecutive local rejections -> must neither trip breaker nor reset its 2 failures!
        for (int i = 0; i < 5; i++) {
            MockServerWebExchange rejected = createExchange("/api");
            dividePlugin.doExecute(rejected, downstreamChain, selectorData, ruleData).block(Duration.ofSeconds(3));
            assertEquals(HttpStatus.SERVICE_UNAVAILABLE, rejected.getResponse().getStatusCode());
            assertEquals(Boolean.TRUE, rejected.getAttribute(AdaptiveConcurrencyPermit.REJECTED_ATTRIBUTE));
            assertFalse(UpstreamCircuitBreaker.getInstance().isBlocking(breakerKey),
                    "Local concurrency rejection must not trip circuit breaker");
        }

        // One real upstream failure now trips the breaker (proving local rejections did NOT reset failure count).
        UpstreamCircuitBreaker.getInstance().recordFailure(breakerKey);
        assertEquals(true, UpstreamCircuitBreaker.getInstance().isBlocking(breakerKey));

        hold.tryEmitValue("ok");
        active.dispose();

        // Rule removal evicts registry binding completely.
        dataHandler.removeRule(ruleData);
        assertNull(AdaptiveConcurrencyRegistry.getInstance().findBinding(CacheKeyUtils.INST.getKey(ruleData)));
        assertEquals(0, AdaptiveConcurrencyRegistry.getInstance().activeGroupCount());
    }

    @Test
    void testInitialUpstreamFailureRecordedWhenFailoverAttemptIsLocallyRejected() {
        Upstream upstreamB = Upstream.builder().url("127.0.0.1:18081").protocol("http://").weight(100).status(true).build();
        String breakerKeyB = UpstreamCircuitBreaker.buildKey(SELECTOR_ID, upstreamB);
        UpstreamCircuitBreaker.getInstance().reset(breakerKeyB);

        ruleData = buildAdaptiveRule("r-cb-failover", RULE_NAME, Mode.ENFORCE, "divide-failover-cb-test", 1, RetryEnum.FAILOVER.getName());
        dataHandler.handlerRule(ruleData);
        RuleData occupyRule = buildAdaptiveRule("r-cb-occupy", "rule-occupy", Mode.OBSERVE, "divide-failover-cb-test", 0, RetryEnum.CURRENT.getName());
        dataHandler.handlerRule(occupyRule);

        // Two prior failures on upstream A (one shy of tripping default threshold = 3).
        UpstreamCircuitBreaker.getInstance().recordFailure(breakerKey);
        UpstreamCircuitBreaker.getInstance().recordFailure(breakerKey);

        final Sinks.One<String> observeHold = Sinks.one();
        final AtomicReference<Disposable> observeSub = new AtomicReference<>();
        AbstractHttpClientPlugin<String> httpClient = new StubHttpClientPlugin((client, uri) -> {
            if (uri.getPort() == 18082) {
                return observeHold.asMono();
            }
            if (uri.getPort() == 18080) {
                // Add upstream B before failing A, and occupy the group's single permit via OBSERVE rule.
                UpstreamCacheManager.getInstance().submit(SELECTOR_ID, List.of(upstream, upstreamB));
                MockServerWebExchange occupant = createExchange("/occupy");
                occupant.getAttributes().put(Constants.HTTP_URI, URI.create("http://127.0.0.1:18082/occupy"));
                occupant.getAttributes().put(AdaptiveConcurrencyPermit.BINDING_ATTRIBUTE,
                        AdaptiveConcurrencyRegistry.getInstance().findBinding(CacheKeyUtils.INST.getKey(occupyRule)));
                observeSub.set(client.execute(occupant, ex -> Mono.empty()).subscribe());
                return Mono.error(new IOException("upstream A failed"));
            }
            return Mono.just("ok-b");
        });
        ShenyuPluginChain downstreamChain = exchange -> {
            exchange.getAttributes().put(Constants.HTTP_URI,
                    URI.create(exchange.getAttribute(Constants.HTTP_DOMAIN) + "/api"));
            return httpClient.execute(exchange, ex -> Mono.empty());
        };

        try {
            MockServerWebExchange failoverEx = createExchange("/api");
            dividePlugin.doExecute(failoverEx, downstreamChain, selectorData, ruleData).block(Duration.ofSeconds(3));
            assertEquals(HttpStatus.SERVICE_UNAVAILABLE, failoverEx.getResponse().getStatusCode());
            assertEquals(Boolean.TRUE, failoverEx.getAttribute(AdaptiveConcurrencyPermit.REJECTED_ATTRIBUTE));
            assertEquals(Boolean.TRUE, failoverEx.getAttribute(AdaptiveConcurrencyPermit.INITIAL_UPSTREAM_FAILED_ATTRIBUTE));
            assertTrue(UpstreamCircuitBreaker.getInstance().isBlocking(breakerKey),
                    "Upstream A's initial failure must trip circuit breaker even when failover to B is locally rejected");
            assertFalse(UpstreamCircuitBreaker.getInstance().isBlocking(breakerKeyB),
                    "Locally rejected failover target B must not be penalized by circuit breaker");
        } finally {
            observeHold.tryEmitValue("done");
            if (Objects.nonNull(observeSub.get())) {
                observeSub.get().dispose();
            }
            dataHandler.removeRule(occupyRule);
            UpstreamCircuitBreaker.getInstance().reset(breakerKeyB);
        }
    }

    private RuleData buildAdaptiveRule(final String id, final String name, final Mode mode,
                                     final String group, final int retry, final String retryStrategy) {
        DivideRuleHandle handle = new DivideRuleHandle();
        handle.setLoadBalance(LoadBalanceEnum.RANDOM.getName());
        handle.setRetry(retry);
        handle.setRetryStrategy(retryStrategy);
        AdaptiveConcurrencyConfig cfg = new AdaptiveConcurrencyConfig();
        cfg.setMode(mode.name());
        cfg.setGroup(group);
        cfg.setMinLimit(1);
        cfg.setMaxLimit(5);
        cfg.setInitialLimit(1);
        handle.setAdaptiveConcurrency(cfg);
        return RuleData.builder()
                .id(id)
                .selectorId(SELECTOR_ID)
                .name(name)
                .handle(GsonUtils.getInstance().toJson(handle))
                .build();
    }

    private static MockServerWebExchange createExchange(final String path) {
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get(path));
        ShenyuContext ctx = new ShenyuContext();
        ctx.setPath(path);
        ctx.setRpcType(RpcTypeEnum.HTTP.getName());
        exchange.getAttributes().put(Constants.CONTEXT, ctx);
        return exchange;
    }

    private static final class StubHttpClientPlugin extends AbstractHttpClientPlugin<String> {

        private final BiFunction<AbstractHttpClientPlugin<String>, URI, Mono<String>> handler;

        private StubHttpClientPlugin(final BiFunction<AbstractHttpClientPlugin<String>, URI, Mono<String>> handler) {
            super(Constants.BYTES_PER_MB);
            this.handler = handler;
        }

        @Override
        protected Mono<String> doRequest(final ServerWebExchange exchange, final String httpMethod,
                                         final URI uri, final Flux<DataBuffer> body) {
            exchange.getResponse().setStatusCode(HttpStatus.OK);
            return handler.apply(this, uri);
        }

        @Override
        public int getOrder() {
            return 210;
        }

        @Override
        public String named() {
            return "testFailoverHttp";
        }
    }
}
