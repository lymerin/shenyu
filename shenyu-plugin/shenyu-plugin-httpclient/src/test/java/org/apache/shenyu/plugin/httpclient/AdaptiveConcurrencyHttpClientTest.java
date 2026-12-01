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

package org.apache.shenyu.plugin.httpclient;

import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.dto.convert.rule.concurrency.AdaptiveConcurrencyConfig;
import org.apache.shenyu.common.dto.convert.rule.concurrency.AdaptiveConcurrencyConfig.Mode;
import org.apache.shenyu.common.enums.RetryEnum;
import org.apache.shenyu.plugin.api.context.ShenyuContext;
import org.apache.shenyu.plugin.api.result.DefaultShenyuResult;
import org.apache.shenyu.plugin.api.result.ShenyuResult;
import org.apache.shenyu.plugin.api.utils.SpringBeanUtils;
import org.apache.shenyu.plugin.base.circuitbreaker.UpstreamCircuitBreaker;
import org.apache.shenyu.plugin.base.concurrency.AdaptiveConcurrencyPermit;
import org.apache.shenyu.plugin.base.concurrency.AdaptiveConcurrencyRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.netty.DisposableServer;
import reactor.netty.http.client.HttpClient;
import reactor.netty.http.server.HttpServer;

import java.net.URI;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Reactive and loopback HTTP tests for adaptive upstream concurrency control in {@link AbstractHttpClientPlugin},
 * {@link NettyHttpClientPlugin}, and {@link WebClientPlugin}.
 */
public final class AdaptiveConcurrencyHttpClientTest {

    private AdaptiveConcurrencyRegistry registry;

    private AtomicLong clock;

    @BeforeEach
    void setUp() {
        ConfigurableApplicationContext context = mock(ConfigurableApplicationContext.class);
        when(context.getBean(ShenyuResult.class)).thenReturn(new DefaultShenyuResult());
        SpringBeanUtils.getInstance().setApplicationContext(context);
        clock = new AtomicLong(1_000_000L);
        registry = AdaptiveConcurrencyRegistry.create(clock::get, false);
    }

    @AfterEach
    void tearDown() {
        registry.close();
    }

    @Test
    void testEnforceModeRejectsExcessAndDoesNotRetryRejection() {
        AdaptiveConcurrencyConfig cfg = config(Mode.ENFORCE, "g-enforce", 1, 10, 1, 503);
        registry.bindRule("r1", "s1", cfg);
        AdaptiveConcurrencyRegistry.RuleBinding binding = registry.findBinding("r1");

        Sinks.One<String> hold = Sinks.one();
        AtomicInteger upstreamCalls = new AtomicInteger();
        StubHttpClientPlugin plugin = new StubHttpClientPlugin(exchange -> {
            upstreamCalls.incrementAndGet();
            exchange.getResponse().setStatusCode(HttpStatus.OK);
            return hold.asMono();
        });

        final MockServerWebExchange first = createExchange("http://127.0.0.1:8080/a", binding);
        final Disposable sub1 = plugin.execute(first, ex -> Mono.empty()).subscribe();
        assertEquals(1, binding.limiter().getInFlight());
        assertEquals(1, upstreamCalls.get());

        // Second request with retry=2 and FAILOVER must be rejected immediately with 503 and zero retries.
        MockServerWebExchange second = createExchange("http://127.0.0.1:8080/b", binding);
        second.getAttributes().put(Constants.HTTP_RETRY, 2);
        second.getAttributes().put(Constants.RETRY_STRATEGY, RetryEnum.FAILOVER.getName());
        plugin.execute(second, ex -> Mono.empty()).block(Duration.ofSeconds(3));

        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, second.getResponse().getStatusCode());
        assertEquals(Boolean.TRUE, second.getAttribute(AdaptiveConcurrencyPermit.REJECTED_ATTRIBUTE));
        assertEquals(1, upstreamCalls.get(), "Rejected request must not invoke upstream or trigger retries");
        assertEquals(1L, binding.limiter().snapshot().rejected());

        hold.tryEmitValue("ok");
        sub1.dispose();
        assertEquals(0, binding.limiter().getInFlight());
    }

    @Test
    void testEnforceModeSupportsCustom429StatusAndObserveNeverRejects() {
        AdaptiveConcurrencyConfig cfg = config(Mode.ENFORCE, "g-429", 1, 5, 1, 429);
        registry.bindRule("r-enforce", "s1", cfg);
        AdaptiveConcurrencyConfig obs = config(Mode.OBSERVE, "g-429", 1, 5, 1, 429);
        registry.bindRule("r-observe", "s1", obs);

        Sinks.One<String> hold = Sinks.one();
        StubHttpClientPlugin plugin = new StubHttpClientPlugin(exchange -> {
            exchange.getResponse().setStatusCode(HttpStatus.OK);
            return hold.asMono();
        });

        final MockServerWebExchange first = createExchange("http://127.0.0.1:8080/1", registry.findBinding("r-enforce"));
        final Disposable sub1 = plugin.execute(first, ex -> Mono.empty()).subscribe();

        // OBSERVE rule sharing the same group admits even when inFlight == limit.
        final MockServerWebExchange observed = createExchange("http://127.0.0.1:8080/2", registry.findBinding("r-observe"));
        final Disposable sub2 = plugin.execute(observed, ex -> Mono.empty()).subscribe();
        assertEquals(2, registry.findBinding("r-enforce").limiter().getInFlight());
        assertEquals(1L, registry.findBinding("r-enforce").limiter().snapshot().wouldReject());

        // ENFORCE rule rejects with configured 429.
        MockServerWebExchange rejected = createExchange("http://127.0.0.1:8080/3", registry.findBinding("r-enforce"));
        plugin.execute(rejected, ex -> Mono.empty()).block(Duration.ofSeconds(3));
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, rejected.getResponse().getStatusCode());

        hold.tryEmitValue("done");
        sub1.dispose();
        sub2.dispose();
        assertEquals(0, registry.findBinding("r-enforce").limiter().getInFlight());
    }

    @Test
    void testCancellationAndLocalErrorsReleasePermitWithoutPollutingSamples() {
        AdaptiveConcurrencyConfig cfg = config(Mode.ENFORCE, "g-cancel", 2, 10, 4, 503);
        cfg.setMinSamples(1);
        registry.bindRule("r1", "s1", cfg);
        AdaptiveConcurrencyRegistry.RuleBinding binding = registry.findBinding("r1");

        // Pre-header cancellation releases permit and records no sample.
        Sinks.One<String> never = Sinks.one();
        StubHttpClientPlugin hanging = new StubHttpClientPlugin(exchange -> never.asMono());
        MockServerWebExchange cancelled = createExchange("http://127.0.0.1:8080/cancel", binding);
        Disposable sub = hanging.execute(cancelled, ex -> Mono.empty()).subscribe();
        assertEquals(1, binding.limiter().getInFlight());
        sub.dispose();
        assertEquals(0, binding.limiter().getInFlight());
        assertEquals(0L, binding.limiter().getBaseRttNanos());

        // Local gateway validation error (ResponseStatusException) releases permit and does not trigger drop contraction.
        StubHttpClientPlugin localError = new StubHttpClientPlugin(
                exchange -> Mono.error(new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "unknown poolGroup")));
        MockServerWebExchange badPool = createExchange("http://127.0.0.1:8080/bad-pool", binding);
        localError.execute(badPool, ex -> Mono.empty()).onErrorComplete().block(Duration.ofSeconds(3));
        clock.addAndGet(2_000_000_000L);
        localError.execute(createExchange("http://127.0.0.1:8080/bad-pool2", binding), ex -> Mono.empty())
                .onErrorComplete().block(Duration.ofSeconds(3));
        assertEquals(0, binding.limiter().getInFlight());
        assertEquals(4, binding.limiter().getLimit(), "Local gateway errors must not contract upstream limit");
    }

    @Test
    void testAcceptEventStreamRequestEnforcesAdmissionUntilResponseHeaderClassifiesStreaming() {
        AdaptiveConcurrencyConfig cfg = config(Mode.ENFORCE, "g-stream", 1, 10, 1, 503);
        cfg.setMinSamples(1);
        registry.bindRule("r1", "s1", cfg);
        AdaptiveConcurrencyRegistry.RuleBinding binding = registry.findBinding("r1");

        // Request with Accept: text/event-stream still goes through admission and is rejected when at limit.
        final Sinks.One<String> jsonHold = Sinks.one();
        final StubHttpClientPlugin jsonPlugin = new StubHttpClientPlugin(exchange -> {
            exchange.getResponse().setStatusCode(HttpStatus.OK);
            exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
            clock.addAndGet(5_000_000L);
            return jsonHold.asMono();
        });
        MockServerWebExchange sseAcceptJson = MockServerWebExchange.from(
                MockServerHttpRequest.get("/events-json").header(HttpHeaders.ACCEPT, MediaType.TEXT_EVENT_STREAM_VALUE));
        attachContext(sseAcceptJson, "http://127.0.0.1:8080/events-json", binding);
        final Disposable firstSub = jsonPlugin.execute(sseAcceptJson, ex -> Mono.empty()).subscribe();
        assertEquals(1, binding.limiter().getInFlight(),
                "Accept: text/event-stream header alone must not bypass occupancy");

        MockServerWebExchange secondSseHeader = MockServerWebExchange.from(
                MockServerHttpRequest.get("/events-rejected").header(HttpHeaders.ACCEPT, MediaType.TEXT_EVENT_STREAM_VALUE));
        attachContext(secondSseHeader, "http://127.0.0.1:8080/events-rejected", binding);
        jsonPlugin.execute(secondSseHeader, ex -> Mono.empty()).block(Duration.ofSeconds(3));
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, secondSseHeader.getResponse().getStatusCode());
        assertEquals(1L, binding.limiter().snapshot().rejected());

        jsonHold.tryEmitValue("ok");
        firstSub.dispose();
        assertEquals(0, binding.limiter().getInFlight());

        // Advance past sampling interval and complete one more JSON request with Accept: text/event-stream to roll the window.
        final StubHttpClientPlugin fastJsonPlugin = new StubHttpClientPlugin(exchange -> Mono.fromSupplier(() -> {
            exchange.getResponse().setStatusCode(HttpStatus.OK);
            exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
            clock.addAndGet(5_000_000L);
            return "ok";
        }));
        clock.addAndGet(1_100_000_000L);
        MockServerWebExchange rollJson = MockServerWebExchange.from(
                MockServerHttpRequest.get("/events-roll").header(HttpHeaders.ACCEPT, MediaType.TEXT_EVENT_STREAM_VALUE));
        attachContext(rollJson, "http://127.0.0.1:8080/events-roll", binding);
        fastJsonPlugin.execute(rollJson, ex -> Mono.empty()).block(Duration.ofSeconds(3));
        assertEquals(5_000_000L, binding.limiter().getBaseRttNanos(),
                "Non-streaming JSON response with Accept: text/event-stream must still record RTT");

        // SSE response releases permit immediately at header arrival without polluting RTT baseline.
        final Sinks.Empty<Void> bodyHold = Sinks.empty();
        StubHttpClientPlugin ssePlugin = new StubHttpClientPlugin(exchange -> Mono.fromSupplier(() -> {
            exchange.getResponse().setStatusCode(HttpStatus.OK);
            exchange.getResponse().getHeaders().setContentType(MediaType.TEXT_EVENT_STREAM);
            clock.addAndGet(50_000_000L);
            return "ok";
        }));
        final MockServerWebExchange sseResponse = MockServerWebExchange.from(
                MockServerHttpRequest.get("/surprise-sse").header(HttpHeaders.ACCEPT, MediaType.TEXT_EVENT_STREAM_VALUE));
        attachContext(sseResponse, "http://127.0.0.1:8080/surprise-sse", binding);
        final Disposable sseSub = ssePlugin.execute(sseResponse, ex -> bodyHold.asMono()).subscribe();
        assertEquals(0, binding.limiter().getInFlight(), "SSE response must release permit immediately at headers");
        assertEquals(5_000_000L, binding.limiter().getBaseRttNanos(), "SSE response must not alter RTT baseline");
        bodyHold.tryEmitEmpty();
        sseSub.dispose();
    }

    @Test
    void testHalfOpenProbeBypassesEnforceRejection() {
        AdaptiveConcurrencyConfig cfg = config(Mode.ENFORCE, "g-probe", 1, 10, 1, 503);
        registry.bindRule("r1", "s1", cfg);
        AdaptiveConcurrencyRegistry.RuleBinding binding = registry.findBinding("r1");

        Sinks.One<String> hold = Sinks.one();
        StubHttpClientPlugin plugin = new StubHttpClientPlugin(exchange -> {
            exchange.getResponse().setStatusCode(HttpStatus.OK);
            return hold.asMono();
        });
        final MockServerWebExchange regular = createExchange("http://127.0.0.1:8080/a", binding);
        final Disposable regularSub = plugin.execute(regular, ex -> Mono.empty()).subscribe();
        assertEquals(1, binding.limiter().getInFlight());

        // Half-open recovery probe must still be admitted even when limit == inFlight.
        MockServerWebExchange probe = createExchange("http://127.0.0.1:8080/probe", binding);
        probe.getAttributes().put(UpstreamCircuitBreaker.HALF_OPEN_PROBE, Boolean.TRUE);
        StubHttpClientPlugin probePlugin = new StubHttpClientPlugin(exchange -> {
            exchange.getResponse().setStatusCode(HttpStatus.OK);
            return Mono.just("ok");
        });
        probePlugin.execute(probe, ex -> Mono.empty()).block(Duration.ofSeconds(3));
        assertEquals(HttpStatus.OK, probe.getResponse().getStatusCode());

        hold.tryEmitValue("done");
        regularSub.dispose();
        assertEquals(0, binding.limiter().getInFlight());
    }

    @Test
    void testWildcardAcceptHeadersDoNotBypassEnforcement() {
        AdaptiveConcurrencyConfig cfg = config(Mode.ENFORCE, "g-wildcard", 1, 10, 1, 503);
        registry.bindRule("r-wild", "s1", cfg);
        AdaptiveConcurrencyRegistry.RuleBinding binding = registry.findBinding("r-wild");

        Sinks.One<String> hold = Sinks.one();
        StubHttpClientPlugin plugin = new StubHttpClientPlugin(exchange -> {
            exchange.getResponse().setStatusCode(HttpStatus.OK);
            return hold.asMono();
        });
        final MockServerWebExchange first = createExchange("http://127.0.0.1:8080/a", binding);
        final Disposable firstSub = plugin.execute(first, ex -> Mono.empty()).subscribe();
        assertEquals(1, binding.limiter().getInFlight());

        // Accept: */* and Accept: text/* must be enforced, not treated as SSE.
        MockServerWebExchange allAccept = MockServerWebExchange.from(
                MockServerHttpRequest.get("/b").header(HttpHeaders.ACCEPT, MediaType.ALL_VALUE));
        attachContext(allAccept, "http://127.0.0.1:8080/b", binding);
        plugin.execute(allAccept, ex -> Mono.empty()).block(Duration.ofSeconds(3));
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, allAccept.getResponse().getStatusCode());

        MockServerWebExchange textWildcard = MockServerWebExchange.from(
                MockServerHttpRequest.get("/c").header(HttpHeaders.ACCEPT, "text/*"));
        attachContext(textWildcard, "http://127.0.0.1:8080/c", binding);
        plugin.execute(textWildcard, ex -> Mono.empty()).block(Duration.ofSeconds(3));
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, textWildcard.getResponse().getStatusCode());

        assertEquals(2L, binding.limiter().snapshot().rejected());
        hold.tryEmitValue("done");
        firstSub.dispose();
        assertEquals(0, binding.limiter().getInFlight());
    }

    @Test
    void testBodyErrorAfter200HeadersRecordsDropInsteadOfSuccess() {
        AdaptiveConcurrencyConfig cfg = config(Mode.ENFORCE, "g-body-err", 2, 10, 6, 503);
        cfg.setMinSamples(2);
        registry.bindRule("r-body-err", "s1", cfg);
        AdaptiveConcurrencyRegistry.RuleBinding binding = registry.findBinding("r-body-err");

        StubHttpClientPlugin plugin = new StubHttpClientPlugin(exchange -> {
            exchange.getResponse().setStatusCode(HttpStatus.OK);
            clock.addAndGet(5_000_000L);
            return Mono.just("headers-ok");
        });

        for (int i = 0; i < 3; i++) {
            MockServerWebExchange ex = createExchange("http://127.0.0.1:8080/body-fail", binding);
            plugin.execute(ex, ignored -> Mono.error(new java.io.IOException("upstream reset mid-body")))
                    .onErrorComplete()
                    .block(Duration.ofSeconds(3));
        }
        clock.addAndGet(1_100_000_000L);
        MockServerWebExchange trigger = createExchange("http://127.0.0.1:8080/body-fail", binding);
        plugin.execute(trigger, ignored -> Mono.error(new java.io.IOException("upstream reset mid-body")))
                .onErrorComplete()
                .block(Duration.ofSeconds(3));

        assertEquals(0, binding.limiter().getInFlight());
        assertTrue(binding.limiter().getLimit() < 6,
                "Mid-body upstream failures after 200 headers must contract limit, got: " + binding.limiter().getLimit());
    }

    @Test
    void testDownstreamLocalErrorAfter200HeadersDoesNotPenalizeUpstream() {
        AdaptiveConcurrencyConfig cfg = config(Mode.ENFORCE, "g-local-downstream", 2, 10, 8, 503);
        cfg.setMinSamples(2);
        registry.bindRule("r-local-ds", "s1", cfg);
        AdaptiveConcurrencyRegistry.RuleBinding binding = registry.findBinding("r-local-ds");

        StubHttpClientPlugin plugin = new StubHttpClientPlugin(exchange -> {
            exchange.getResponse().setStatusCode(HttpStatus.OK);
            clock.addAndGet(5_000_000L);
            return Mono.just("headers-ok");
        });

        for (int i = 0; i < 3; i++) {
            MockServerWebExchange ex = createExchange("http://127.0.0.1:8080/local-400", binding);
            plugin.execute(ex, ignored -> Mono.error(new ResponseStatusException(HttpStatus.BAD_REQUEST, "local plugin error")))
                    .onErrorComplete()
                    .block(Duration.ofSeconds(3));
        }
        clock.addAndGet(1_100_000_000L);
        MockServerWebExchange trigger = createExchange("http://127.0.0.1:8080/local-400", binding);
        plugin.execute(trigger, ignored -> Mono.error(new ResponseStatusException(HttpStatus.BAD_REQUEST, "local plugin error")))
                .onErrorComplete()
                .block(Duration.ofSeconds(3));

        assertEquals(0, binding.limiter().getInFlight());
        assertEquals(8, binding.limiter().getLimit(),
                "Local downstream ResponseStatusException must not count as an upstream drop");
    }

    @Test
    void testRealLoopbackNettyAndWebClientReleasePermitsCleanly() throws InterruptedException {
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .handle((req, res) -> res.status(200)
                        .header(HttpHeaders.CONTENT_TYPE, MediaType.TEXT_PLAIN_VALUE)
                        .sendString(Mono.just("hello-world")))
                .bindNow();
        try {
            AdaptiveConcurrencyConfig cfg = config(Mode.ENFORCE, "g-loopback", 2, 10, 4, 503);
            registry.bindRule("r-loop", "s1", cfg);
            AdaptiveConcurrencyRegistry.RuleBinding binding = registry.findBinding("r-loop");
            String url = "http://127.0.0.1:" + server.port() + "/ping";

            // 1. Real NettyHttpClientPlugin
            NettyHttpClientPlugin nettyPlugin = new NettyHttpClientPlugin(HttpClient.create(), Constants.BYTES_PER_MB);
            MockServerWebExchange nettyEx = createExchange(url, binding);
            nettyPlugin.execute(nettyEx, ex -> {
                reactor.netty.Connection conn = ex.getAttribute(Constants.CLIENT_RESPONSE_CONN_ATTR);
                assertNotNull(conn);
                return conn.inbound().receive().then();
            }).block(Duration.ofSeconds(5));
            assertEquals(HttpStatus.OK, nettyEx.getResponse().getStatusCode());
            assertEquals(0, binding.limiter().getInFlight());
            assertTrue(binding.limiter().snapshot().admitted() >= 1L);

            // 2. Real WebClientPlugin (without HttpRouteDeadline) + body subscription & drain
            WebClientPlugin webClientPlugin = new WebClientPlugin(WebClient.create(), Constants.BYTES_PER_MB);
            MockServerWebExchange webEx = createExchange(url, binding);
            CountDownLatch bodyFinished = new CountDownLatch(1);
            webClientPlugin.execute(webEx, ex -> {
                ResponseEntity<Flux<DataBuffer>> entity = ex.getAttribute(Constants.CLIENT_RESPONSE_ATTR);
                assertNotNull(entity);
                assertNotNull(entity.getBody());
                return entity.getBody()
                        .doOnNext(DataBufferUtils::release)
                        .doFinally(s -> bodyFinished.countDown())
                        .then();
            }).block(Duration.ofSeconds(5));
            assertTrue(bodyFinished.await(5, TimeUnit.SECONDS));
            assertEquals(0, binding.limiter().getInFlight());
            assertEquals(2L, binding.limiter().snapshot().admitted());
        } finally {
            server.disposeNow(Duration.ofSeconds(5));
        }
    }

    private static AdaptiveConcurrencyConfig config(final Mode mode, final String group,
                                                    final int min, final int max, final int initial, final int status) {
        AdaptiveConcurrencyConfig cfg = new AdaptiveConcurrencyConfig();
        cfg.setMode(mode.name());
        cfg.setGroup(group);
        cfg.setMinLimit(min);
        cfg.setMaxLimit(max);
        cfg.setInitialLimit(initial);
        cfg.setRejectStatusCode(status);
        return cfg;
    }

    private static MockServerWebExchange createExchange(final String uri,
                                                        final AdaptiveConcurrencyRegistry.RuleBinding binding) {
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get(uri));
        attachContext(exchange, uri, binding);
        return exchange;
    }

    private static void attachContext(final MockServerWebExchange exchange, final String uri,
                                      final AdaptiveConcurrencyRegistry.RuleBinding binding) {
        ShenyuContext ctx = new ShenyuContext();
        ctx.setPath("/test");
        exchange.getAttributes().put(Constants.CONTEXT, ctx);
        exchange.getAttributes().put(Constants.HTTP_URI, URI.create(uri));
        exchange.getAttributes().put(Constants.HTTP_TIME_OUT, 3000L);
        exchange.getAttributes().put(Constants.HTTP_RETRY, 0);
        if (Objects.nonNull(binding)) {
            exchange.getAttributes().put(AdaptiveConcurrencyPermit.BINDING_ATTRIBUTE, binding);
        }
    }

    private static final class StubHttpClientPlugin extends AbstractHttpClientPlugin<String> {

        private final Function<ServerWebExchange, Mono<String>> handler;

        private StubHttpClientPlugin(final Function<ServerWebExchange, Mono<String>> handler) {
            super(Constants.BYTES_PER_MB);
            this.handler = handler;
        }

        @Override
        protected Mono<String> doRequest(final ServerWebExchange exchange, final String httpMethod,
                                         final URI uri, final Flux<DataBuffer> body) {
            return handler.apply(exchange);
        }

        @Override
        public int getOrder() {
            return 210;
        }

        @Override
        public String named() {
            return "stubHttpClient";
        }
    }
}
