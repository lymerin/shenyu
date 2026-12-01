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
import org.apache.shenyu.plugin.api.context.ShenyuContext;
import org.apache.shenyu.plugin.api.result.DefaultShenyuResult;
import org.apache.shenyu.plugin.api.result.ShenyuResult;
import org.apache.shenyu.plugin.api.utils.SpringBeanUtils;
import org.apache.shenyu.plugin.base.concurrency.AdaptiveConcurrencyPermit;
import org.apache.shenyu.plugin.base.concurrency.AdaptiveConcurrencyRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.netty.Connection;
import reactor.netty.DisposableServer;
import reactor.netty.http.client.HttpClient;
import reactor.netty.http.server.HttpServer;
import reactor.netty.resources.ConnectionProvider;

import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Opt-in #7650 reproducible benchmark comparing bounded HTTP connection pool, static concurrency
 * limit, observe-only adaptive control, and enforced Vegas adaptive concurrency control against a
 * controlled loopback upstream that transitions healthy -> congested/slow -> recovering.
 *
 * <p>Run with:
 * {@code ./mvnw -pl shenyu-plugin/shenyu-plugin-httpclient -am test -Dtest=AdaptiveConcurrencyBenchmark -Dshenyu.adaptive.concurrency.benchmark=true -Dsurefire.failIfNoSpecifiedTests=false}</p>
 */
public final class AdaptiveConcurrencyBenchmark {

    private static final int WORKERS = 32;

    private static final int POOL_MAX_CONNECTIONS = 64;

    private static final int POOL_MAX_PENDING = 128;

    private static final int UPSTREAM_CAPACITY = 8;

    private static final long HEALTHY_SERVICE_MS = 5L;

    private static final long DEGRADED_SERVICE_MS = 40L;

    private static final long PHASE_MILLIS = 3000L;

    private static final long NANOS_PER_MILLI = 1_000_000L;

    @Test
    @EnabledIfSystemProperty(named = "shenyu.adaptive.concurrency.benchmark", matches = "true")
    void compareBoundedPoolStaticAndAdaptiveConcurrency() {
        ConfigurableApplicationContext context = mock(ConfigurableApplicationContext.class);
        when(context.getBean(ShenyuResult.class)).thenReturn(new DefaultShenyuResult());
        SpringBeanUtils.getInstance().setApplicationContext(context);

        AtomicLong serviceTimeMs = new AtomicLong(HEALTHY_SERVICE_MS);
        Semaphore upstreamSlots = new Semaphore(UPSTREAM_CAPACITY);
        AtomicInteger upstreamActive = new AtomicInteger();
        AtomicInteger upstreamMaxQueue = new AtomicInteger();
        AtomicInteger upstreamWaiting = new AtomicInteger();

        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .handle((req, res) -> Mono.defer(() -> {
                    int waiting = upstreamWaiting.incrementAndGet();
                    upstreamMaxQueue.accumulateAndGet(waiting, Math::max);
                    return Mono.fromCallable(() -> {
                        upstreamSlots.acquire();
                        upstreamWaiting.decrementAndGet();
                        upstreamActive.incrementAndGet();
                        Thread.sleep(serviceTimeMs.get());
                        return "ok";
                    }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                            .doFinally(s -> {
                                upstreamActive.decrementAndGet();
                                upstreamSlots.release();
                            })
                            .flatMap(body -> res.status(200)
                                    .header(HttpHeaders.CONTENT_TYPE, MediaType.TEXT_PLAIN_VALUE)
                                    .sendString(Mono.just(body)).then());
                }))
                .bindNow();

        try {
            // Warmup JVM and connection pool briefly.
            runScenario("warmup", server.port(), serviceTimeMs, upstreamMaxQueue, null, null);
            System.out.printf("scenario,ok_count,ok_rps,rejected_count,reject_pct,ok_p50_ms,ok_p99_ms,all_p99_ms,"
                    + "max_upstream_waiters,final_limit,heap_used_mb,cpu_ms%n");

            // 1. Bounded HTTP connection pool only (disabled adaptive concurrency).
            printResult(runScenario("bounded_pool_only", server.port(), serviceTimeMs, upstreamMaxQueue, null, null));

            // 2. Static concurrency limit (min == max == 8).
            AdaptiveConcurrencyConfig staticCfg = cfg(Mode.ENFORCE, "bench-static", 8, 8, 8);
            printResult(runScenario("static_limit_8", server.port(), serviceTimeMs, upstreamMaxQueue, "r-static", staticCfg));

            // 3. Adaptive observe-only mode (no rejection, verifies routing parity & overhead).
            AdaptiveConcurrencyConfig observeCfg = cfg(Mode.OBSERVE, "bench-observe", 4, 40, 16);
            printResult(runScenario("adaptive_observe", server.port(), serviceTimeMs, upstreamMaxQueue, "r-obs", observeCfg));

            // 4. Adaptive Vegas enforce mode (dynamic tightening during slow phase + recovery).
            AdaptiveConcurrencyConfig enforceCfg = cfg(Mode.ENFORCE, "bench-enforce", 4, 40, 16);
            printResult(runScenario("adaptive_vegas_enforce", server.port(), serviceTimeMs, upstreamMaxQueue, "r-enf", enforceCfg));
        } finally {
            server.disposeNow(Duration.ofSeconds(5));
        }
    }

    private static Result runScenario(final String name, final int port, final AtomicLong serviceTimeMs,
                                      final AtomicInteger upstreamMaxQueue, final String ruleKey,
                                      final AdaptiveConcurrencyConfig config) {
        upstreamMaxQueue.set(0);
        serviceTimeMs.set(HEALTHY_SERVICE_MS);
        ConnectionProvider provider = ConnectionProvider.builder("bench-" + name + "-" + System.nanoTime())
                .maxConnections(POOL_MAX_CONNECTIONS)
                .pendingAcquireMaxCount(POOL_MAX_PENDING)
                .pendingAcquireTimeout(Duration.ofSeconds(2))
                .build();
        HttpClient client = HttpClient.create(provider).disableRetry(true);
        NettyHttpClientPlugin plugin = new NettyHttpClientPlugin(client, Constants.BYTES_PER_MB);
        AdaptiveConcurrencyRegistry registry = AdaptiveConcurrencyRegistry.create(System::nanoTime, false);
        AdaptiveConcurrencyRegistry.RuleBinding binding = null;
        if (Objects.nonNull(ruleKey) && Objects.nonNull(config)) {
            registry.bindRule(ruleKey, "bench-sel", config);
            binding = registry.findBinding(ruleKey);
        }

        ExecutorService workers = Executors.newFixedThreadPool(WORKERS);
        CountDownLatch start = new CountDownLatch(1);
        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicLong okCount = new AtomicLong();
        AtomicLong rejectedCount = new AtomicLong();
        AtomicLong errorCount = new AtomicLong();
        List<Long> okLatenciesNanos = Collections.synchronizedList(new ArrayList<>(4096));
        List<Long> allLatenciesNanos = Collections.synchronizedList(new ArrayList<>(4096));
        String targetUrl = "http://127.0.0.1:" + port + "/work";

        long cpuBefore = processCpuMillis();
        long wallStart = System.nanoTime();
        List<Future<?>> futures = new ArrayList<>(WORKERS);
        final AdaptiveConcurrencyRegistry.RuleBinding activeBinding = binding;
        try {
            for (int i = 0; i < WORKERS; i++) {
                futures.add(workers.submit(() -> runWorker(plugin, targetUrl, activeBinding, start, stop,
                        okCount, rejectedCount, errorCount, okLatenciesNanos, allLatenciesNanos)));
            }
            start.countDown();
            // Phase 1: Healthy (3s) -> Phase 2: Slow/Congested (3s) -> Phase 3: Recovering (3s).
            Thread.sleep(PHASE_MILLIS);
            serviceTimeMs.set(DEGRADED_SERVICE_MS);
            Thread.sleep(PHASE_MILLIS);
            serviceTimeMs.set(HEALTHY_SERVICE_MS);
            Thread.sleep(PHASE_MILLIS);
            stop.set(true);
            for (Future<?> future : futures) {
                future.get(15, TimeUnit.SECONDS);
            }
        } catch (Exception ex) {
            throw new IllegalStateException("Benchmark failed for " + name, ex);
        } finally {
            stop.set(true);
            workers.shutdownNow();
            provider.disposeLater().block(Duration.ofSeconds(5));
        }

        double durationSeconds = Math.max(0.001d, (System.nanoTime() - wallStart) / 1_000_000_000.0d);
        long cpuDelta = Math.max(0L, processCpuMillis() - cpuBefore);
        double heapMb = (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) / (1024.0d * 1024.0d);
        int finalLimit = Objects.nonNull(binding) ? binding.limiter().getLimit() : -1;
        registry.close();
        return new Result(name, okCount.get(), okCount.get() / durationSeconds, rejectedCount.get(),
                errorCount.get(), percentileMs(okLatenciesNanos, 0.50d), percentileMs(okLatenciesNanos, 0.99d),
                percentileMs(allLatenciesNanos, 0.99d), upstreamMaxQueue.get(), finalLimit, heapMb, cpuDelta);
    }

    private static void runWorker(final NettyHttpClientPlugin plugin, final String targetUrl,
                                  final AdaptiveConcurrencyRegistry.RuleBinding binding,
                                  final CountDownLatch start, final AtomicBoolean stop,
                                  final AtomicLong okCount, final AtomicLong rejectedCount, final AtomicLong errorCount,
                                  final List<Long> okLatencies, final List<Long> allLatencies) {
        try {
            start.await();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return;
        }
        while (!stop.get()) {
            MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get(targetUrl));
            ShenyuContext ctx = new ShenyuContext();
            ctx.setPath("/work");
            exchange.getAttributes().put(Constants.CONTEXT, ctx);
            exchange.getAttributes().put(Constants.HTTP_URI, URI.create(targetUrl));
            exchange.getAttributes().put(Constants.HTTP_TIME_OUT, 2000L);
            exchange.getAttributes().put(Constants.HTTP_RETRY, 0);
            if (Objects.nonNull(binding)) {
                exchange.getAttributes().put(AdaptiveConcurrencyPermit.BINDING_ATTRIBUTE, binding);
            }
            long t0 = System.nanoTime();
            try {
                plugin.execute(exchange, ex -> {
                    Connection conn = ex.getAttribute(Constants.CLIENT_RESPONSE_CONN_ATTR);
                    return Objects.isNull(conn) ? Mono.empty() : conn.inbound().receive().then();
                }).block(Duration.ofSeconds(3));
                long elapsed = System.nanoTime() - t0;
                allLatencies.add(elapsed);
                if (Boolean.TRUE.equals(exchange.getAttribute(AdaptiveConcurrencyPermit.REJECTED_ATTRIBUTE))) {
                    rejectedCount.incrementAndGet();
                } else if (HttpStatus.OK.equals(exchange.getResponse().getStatusCode())) {
                    okCount.incrementAndGet();
                    okLatencies.add(elapsed);
                } else {
                    errorCount.incrementAndGet();
                }
            } catch (RuntimeException ignored) {
                errorCount.incrementAndGet();
            }
        }
    }

    private static AdaptiveConcurrencyConfig cfg(final Mode mode, final String group,
                                                 final int min, final int max, final int initial) {
        AdaptiveConcurrencyConfig cfg = new AdaptiveConcurrencyConfig();
        cfg.setMode(mode.name());
        cfg.setGroup(group);
        cfg.setMinLimit(min);
        cfg.setMaxLimit(max);
        cfg.setInitialLimit(initial);
        cfg.setSamplingIntervalMillis(500L);
        cfg.setMinSamples(15);
        return cfg;
    }

    private static double percentileMs(final List<Long> samples, final double p) {
        if (samples.isEmpty()) {
            return 0.0d;
        }
        List<Long> copy = new ArrayList<>(samples);
        Collections.sort(copy);
        int idx = Math.min(copy.size() - 1, (int) Math.floor(p * (copy.size() - 1)));
        return copy.get(idx) / (double) NANOS_PER_MILLI;
    }

    private static long processCpuMillis() {
        OperatingSystemMXBean bean = ManagementFactory.getOperatingSystemMXBean();
        if (bean instanceof com.sun.management.OperatingSystemMXBean sunBean) {
            return Math.max(0L, sunBean.getProcessCpuTime() / NANOS_PER_MILLI);
        }
        return 0L;
    }

    private static void printResult(final Result r) {
        long total = Math.max(1L, r.okCount() + r.rejectedCount() + r.errorCount());
        double rejectPct = (100.0d * r.rejectedCount()) / total;
        System.out.printf("%s,%d,%.1f,%d,%.1f%%,%.2f,%.2f,%.2f,%d,%d,%.1f,%d%n",
                r.name(), r.okCount(), r.okRps(), r.rejectedCount(), rejectPct,
                r.okP50Ms(), r.okP99Ms(), r.allP99Ms(), r.maxUpstreamWaiters(), r.finalLimit(), r.heapUsedMb(), r.cpuMs());
    }

    private record Result(
            String name,
            long okCount,
            double okRps,
            long rejectedCount,
            long errorCount,
            double okP50Ms,
            double okP99Ms,
            double allP99Ms,
            int maxUpstreamWaiters,
            int finalLimit,
            double heapUsedMb,
            long cpuMs) {
    }
}
