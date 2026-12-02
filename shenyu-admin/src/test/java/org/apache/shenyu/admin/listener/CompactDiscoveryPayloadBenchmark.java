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

package org.apache.shenyu.admin.listener;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.management.ThreadMXBean;
import org.apache.shenyu.admin.config.properties.HttpSyncProperties;
import org.apache.shenyu.admin.listener.http.HttpLongPollingDataChangedListener;
import org.apache.shenyu.admin.model.result.ShenyuAdminResult;
import org.apache.shenyu.admin.service.DiscoveryUpstreamService;
import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.dto.ConfigData;
import org.apache.shenyu.common.dto.DiscoverySyncData;
import org.apache.shenyu.common.dto.DiscoverySyncPayload;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.dto.WebsocketData;
import org.apache.shenyu.common.dto.WebsocketSyncFrameV2;
import org.apache.shenyu.common.enums.ConfigGroupEnum;
import org.apache.shenyu.common.enums.DataEventTypeEnum;
import org.apache.shenyu.common.utils.GsonUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.slf4j.LoggerFactory;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TimeZone;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Opt-in multi-channel benchmark comparing legacy full {@link DiscoverySyncData} and compact
 * {@link DiscoverySyncPayload} across WebSocket V1/V2/DELETE, HTTP long-polling fetch, and
 * registry path sync.
 *
 * <p>Measures JSON bytes, Gzip bytes, end-to-end serialize/deserialize/apply wall time, thread CPU
 * time, thread allocated bytes, JVM GC counts/ms, and full-window concurrent in-memory upstream
 * lookup p50/p99/max latency during snapshot application. Wire-size measurement (UTF-8 and GZIP)
 * runs outside the timed execution loop so compression overhead never contaminates CPU, wall, or
 * allocation figures. See {@code docs/compact-gateway-sync-dtos.md} for commands and measurement
 * boundaries.
 */
@EnabledIfSystemProperty(named = "shenyu.compact.discovery.benchmark", matches = "true")
public final class CompactDiscoveryPayloadBenchmark {

    private static final String NAMESPACE = Constants.SYS_DEFAULT_NAMESPACE_ID;

    private static final int UPSTREAMS_PER_SELECTOR = 10;

    private static final int SMALL_PROPS_CHARS = 35;

    private static final int LARGE_PROPS_CHARS = 512;

    private static final double NANOS_PER_MILLI = 1_000_000.0;

    private static final double PERCENTILE_50 = 0.50;

    private static final double PERCENTILE_99 = 0.99;

    private static final int DEFAULT_WARMUP = 3;

    private static final int DEFAULT_ITERATIONS = 5;

    private static final int DEFAULT_SAMPLES = 3;

    private static final int WEIGHT_DEFAULT = 50;

    private final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();

    private final ObjectMapper objectMapper = new ObjectMapper().setTimeZone(TimeZone.getDefault());

    private final int warmup = Integer.getInteger("shenyu.benchmark.warmup", DEFAULT_WARMUP);

    private final int iterations = Integer.getInteger("shenyu.benchmark.iterations", DEFAULT_ITERATIONS);

    private final int samples = Integer.getInteger("shenyu.benchmark.samples", DEFAULT_SAMPLES);

    private HttpLongPollingDataChangedListener httpListener;

    @Test
    public void benchmark() throws Exception {
        assertTrue(threads.isThreadAllocatedMemorySupported());
        assertTrue(threads.isCurrentThreadCpuTimeSupported());
        threads.setThreadAllocatedMemoryEnabled(true);
        threads.setThreadCpuTimeEnabled(true);

        Logger root = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
        Level previousLevel = root.getLevel();
        root.setLevel(Level.WARN);

        HttpSyncProperties properties = new HttpSyncProperties();
        properties.setCompactDiscoveryPayload(true);
        httpListener = new HttpLongPollingDataChangedListener(properties);
        DiscoveryUpstreamService discoveryUpstreamService = mock(DiscoveryUpstreamService.class);
        ReflectionTestUtils.setField(httpListener, "discoveryUpstreamService", discoveryUpstreamService);

        List<String> csv = new ArrayList<>();
        csv.add("channel,upstreams,selectors,props_chars,variant,sample,iterations,json_bytes,gzip_bytes,"
                + "wall_ms_per_iter,cpu_ms_per_iter,alloc_bytes_per_iter,gc_count,gc_ms,"
                + "lookup_p50_ns,lookup_p99_ns,lookup_max_ns");

        try {
            for (int upstreams : List.of(1000, 10000)) {
                for (int propsChars : List.of(SMALL_PROPS_CHARS, LARGE_PROPS_CHARS)) {
                    List<DiscoverySyncData> fixture = buildFixture(upstreams, propsChars);
                    when(discoveryUpstreamService.listAllByNamespaceId(NAMESPACE)).thenReturn(fixture);
                    httpListener.updateDiscoveryUpstreamDataCache(NAMESPACE);
                    for (Channel channel : Channel.values()) {
                        compareChannel(channel, fixture, upstreams, propsChars, csv);
                    }
                }
            }
            Path output = Path.of(System.getProperty("shenyu.benchmark.output",
                    "target/compact-discovery-payload-benchmark.csv"));
            Files.createDirectories(output.toAbsolutePath().getParent());
            Files.write(output, csv);
            LoggerFactory.getLogger(getClass()).warn(
                    "Compact Discovery benchmark finished: JDK={}, OS={} {}, processors={}, maxHeap={}, jvmArgs={}, tz={}, csv={}",
                    System.getProperty("java.runtime.version"),
                    System.getProperty("os.name"),
                    System.getProperty("os.arch"),
                    Runtime.getRuntime().availableProcessors(),
                    Runtime.getRuntime().maxMemory(),
                    ManagementFactory.getRuntimeMXBean().getInputArguments(),
                    TimeZone.getDefault().getID(),
                    output.toAbsolutePath());
        } finally {
            httpListener.destroy();
            root.setLevel(previousLevel);
        }
    }

    private void compareChannel(final Channel channel, final List<DiscoverySyncData> fixture,
                                final int upstreams, final int propsChars,
                                final List<String> csv) throws Exception {
        for (int i = 0; i < warmup; i++) {
            runOnce(channel, fixture, false, new ConcurrentHashMap<>());
            runOnce(channel, fixture, true, new ConcurrentHashMap<>());
        }
        for (int sample = 1; sample <= samples; sample++) {
            boolean compactFirst = (sample % 2) == 0;
            if (compactFirst) {
                recordSample(channel, fixture, upstreams, propsChars, true, sample, csv);
                recordSample(channel, fixture, upstreams, propsChars, false, sample, csv);
            } else {
                recordSample(channel, fixture, upstreams, propsChars, false, sample, csv);
                recordSample(channel, fixture, upstreams, propsChars, true, sample, csv);
            }
        }
    }

    private void recordSample(final Channel channel, final List<DiscoverySyncData> fixture,
                              final int upstreams, final int propsChars,
                              final boolean compact, final int sample,
                              final List<String> csv) throws Exception {
        ConcurrentHashMap<String, List<DiscoveryUpstreamData>> gatewayCache = new ConcurrentHashMap<>();
        List<DiscoveryUpstreamData> seedPlaceholder = Collections.singletonList(
                DiscoveryUpstreamData.builder().url("seed:0").build());
        for (DiscoverySyncData item : fixture) {
            gatewayCache.put(item.getSelectorId(),
                    channel == Channel.WEBSOCKET_V1_DELETE ? item.getUpstreamDataList() : seedPlaceholder);
        }
        List<String> selectorIds = fixture.stream().map(DiscoverySyncData::getSelectorId).collect(Collectors.toList());

        System.gc();
        LookupProbe probe = new LookupProbe(gatewayCache, selectorIds);
        Thread lookupThread = new Thread(probe, "compact-discovery-lookup-probe");
        lookupThread.setDaemon(true);
        lookupThread.start();
        probe.awaitStarted();

        final long wallDelta;
        final long allocDelta;
        final long cpuDelta;
        final long gcCountDelta;
        final long gcTimeDelta;
        List<String> lastWireMessages = null;
        try {
            final long tid = Thread.currentThread().getId();
            final long gcCountBefore = totalGcCount();
            final long gcTimeBefore = totalGcTimeMs();
            final long cpuBefore = threads.getCurrentThreadCpuTime();
            final long allocBefore = threads.getThreadAllocatedBytes(tid);
            final long wallBefore = System.nanoTime();

            for (int i = 0; i < iterations; i++) {
                if (channel == Channel.WEBSOCKET_V1_DELETE) {
                    for (DiscoverySyncData item : fixture) {
                        gatewayCache.put(item.getSelectorId(), item.getUpstreamDataList());
                    }
                }
                lastWireMessages = runOnce(channel, fixture, compact, gatewayCache);
            }

            wallDelta = System.nanoTime() - wallBefore;
            allocDelta = threads.getThreadAllocatedBytes(tid) - allocBefore;
            cpuDelta = threads.getCurrentThreadCpuTime() - cpuBefore;
            gcCountDelta = totalGcCount() - gcCountBefore;
            gcTimeDelta = totalGcTimeMs() - gcTimeBefore;
        } finally {
            probe.stop();
            lookupThread.join();
        }

        assertNotNull(lastWireMessages);
        verifyPostState(channel, fixture, gatewayCache);
        WireMetrics wireMetrics = measureWireMessages(lastWireMessages);

        String row = String.format(Locale.ROOT,
                "%s,%d,%d,%d,%s,%d,%d,%d,%d,%.3f,%.3f,%d,%d,%d,%d,%d,%d",
                channel.label,
                upstreams,
                fixture.size(),
                propsChars,
                compact ? "compact" : "legacy",
                sample,
                iterations,
                wireMetrics.jsonBytes,
                wireMetrics.gzipBytes,
                (wallDelta / (double) iterations) / NANOS_PER_MILLI,
                (cpuDelta / (double) iterations) / NANOS_PER_MILLI,
                allocDelta / iterations,
                gcCountDelta,
                gcTimeDelta,
                probe.percentileNs(PERCENTILE_50),
                probe.percentileNs(PERCENTILE_99),
                probe.maxNs());
        csv.add(row);
    }

    private List<String> runOnce(final Channel channel, final List<DiscoverySyncData> fixture,
                                 final boolean compact,
                                 final ConcurrentHashMap<String, List<DiscoveryUpstreamData>> gatewayCache) throws IOException {
        switch (channel) {
            case WEBSOCKET_V1_UPDATE:
                return Collections.singletonList(runWebsocketV1Update(fixture, compact, gatewayCache));
            case WEBSOCKET_V2_MYSELF:
                return Collections.singletonList(runWebsocketV2Myself(fixture, compact, gatewayCache));
            case WEBSOCKET_V1_DELETE:
                return Collections.singletonList(runWebsocketV1Delete(fixture, compact, gatewayCache));
            case HTTP_FETCH:
                return Collections.singletonList(runHttpFetch(compact, gatewayCache));
            case REGISTRY_PATH:
                return runRegistryPath(fixture, compact, gatewayCache);
            default:
                throw new IllegalStateException("Unsupported channel: " + channel);
        }
    }

    private String runWebsocketV1Update(final List<DiscoverySyncData> fixture, final boolean compact,
                                        final ConcurrentHashMap<String, List<DiscoveryUpstreamData>> gatewayCache) {
        Object payload = compact
                ? fixture.stream().map(DiscoverySyncPayload::from).collect(Collectors.toList())
                : fixture;
        WebsocketData<?> frame = new WebsocketData<>(
                ConfigGroupEnum.DISCOVER_UPSTREAM.name(), DataEventTypeEnum.UPDATE.name(), (List<?>) payload);
        String json = GsonUtils.getInstance().toJson(frame);

        JsonObject root = JsonParser.parseString(json).getAsJsonObject();
        List<DiscoverySyncData> decoded = GsonUtils.getInstance().fromList(
                root.get("data").toString(), DiscoverySyncData.class);
        applyUpdate(decoded, gatewayCache);
        return json;
    }

    private String runWebsocketV2Myself(final List<DiscoverySyncData> fixture, final boolean compact,
                                        final ConcurrentHashMap<String, List<DiscoveryUpstreamData>> gatewayCache) {
        Object payload = compact
                ? fixture.stream().map(DiscoverySyncPayload::from).collect(Collectors.toList())
                : fixture;
        WebsocketData<?> data = new WebsocketData<>(
                ConfigGroupEnum.DISCOVER_UPSTREAM.name(), DataEventTypeEnum.MYSELF.name(), (List<?>) payload);
        WebsocketSyncFrameV2 frame = new WebsocketSyncFrameV2("sync-1", 0, GsonUtils.getGson().toJsonTree(data));
        String json = GsonUtils.getInstance().toJson(frame);

        JsonObject root = JsonParser.parseString(json).getAsJsonObject();
        JsonObject inner = root.getAsJsonObject("payload");
        List<DiscoverySyncData> decoded = GsonUtils.getInstance().fromList(
                inner.get("data").toString(), DiscoverySyncData.class);
        applyUpdate(decoded, gatewayCache);
        return json;
    }

    private String runWebsocketV1Delete(final List<DiscoverySyncData> fixture, final boolean compact,
                                        final ConcurrentHashMap<String, List<DiscoveryUpstreamData>> gatewayCache) {
        Object payload = compact
                ? fixture.stream().map(DiscoverySyncPayload::forDelete).collect(Collectors.toList())
                : fixture;
        WebsocketData<?> frame = new WebsocketData<>(
                ConfigGroupEnum.DISCOVER_UPSTREAM.name(), DataEventTypeEnum.DELETE.name(), (List<?>) payload);
        String json = GsonUtils.getInstance().toJson(frame);

        JsonObject root = JsonParser.parseString(json).getAsJsonObject();
        List<DiscoverySyncData> decoded = GsonUtils.getInstance().fromList(
                root.get("data").toString(), DiscoverySyncData.class);
        for (DiscoverySyncData item : decoded) {
            gatewayCache.remove(item.getSelectorId());
        }
        return json;
    }

    private String runHttpFetch(final boolean compact,
                                final ConcurrentHashMap<String, List<DiscoveryUpstreamData>> gatewayCache) throws IOException {
        ConfigData<?> configData = httpListener.fetchDiscoveryConfig(NAMESPACE, compact);
        Map<String, ConfigData<?>> body = new HashMap<>(2);
        body.put(ConfigGroupEnum.DISCOVER_UPSTREAM.name(), configData);
        String json = objectMapper.writeValueAsString(ShenyuAdminResult.success(body));

        JsonObject root = JsonParser.parseString(json).getAsJsonObject();
        JsonElement groupData = root.getAsJsonObject("data")
                .getAsJsonObject(ConfigGroupEnum.DISCOVER_UPSTREAM.name())
                .get("data");
        List<DiscoverySyncData> decoded = GsonUtils.getInstance().fromList(
                groupData.toString(), DiscoverySyncData.class);
        applyUpdate(decoded, gatewayCache);
        return json;
    }

    private List<String> runRegistryPath(final List<DiscoverySyncData> fixture, final boolean compact,
                                         final ConcurrentHashMap<String, List<DiscoveryUpstreamData>> gatewayCache) {
        List<String> written = new ArrayList<>(fixture.size());
        AbstractPathDataChangedListener listener = new AbstractPathDataChangedListener() {
            @Override
            public void createOrUpdate(final String pluginPath, final Object data) {
                written.add(GsonUtils.getInstance().toJson(data));
            }

            @Override
            public void deleteNode(final String pluginPath) {
            }

            @Override
            public void deletePathRecursive(final String selectorParentPath) {
            }
        };
        listener.setCompactDiscoveryPayload(compact);
        listener.onDiscoveryUpstreamChanged(fixture, DataEventTypeEnum.UPDATE);

        for (String nodeJson : written) {
            DiscoverySyncData decoded = GsonUtils.getInstance().fromJson(nodeJson, DiscoverySyncData.class);
            gatewayCache.put(decoded.getSelectorId(), decoded.getUpstreamDataList());
        }
        return written;
    }

    private static void applyUpdate(final List<DiscoverySyncData> decoded,
                                    final ConcurrentHashMap<String, List<DiscoveryUpstreamData>> gatewayCache) {
        for (DiscoverySyncData item : decoded) {
            gatewayCache.put(item.getSelectorId(), item.getUpstreamDataList());
        }
    }

    private static void verifyPostState(final Channel channel, final List<DiscoverySyncData> fixture,
                                        final ConcurrentHashMap<String, List<DiscoveryUpstreamData>> gatewayCache) {
        if (channel == Channel.WEBSOCKET_V1_DELETE) {
            assertTrue(gatewayCache.isEmpty());
            return;
        }
        assertEquals(fixture.size(), gatewayCache.size());
        for (DiscoverySyncData expected : fixture) {
            List<DiscoveryUpstreamData> actual = gatewayCache.get(expected.getSelectorId());
            assertNotNull(actual);
            List<DiscoveryUpstreamData> expectedUpstreams = expected.getUpstreamDataList();
            assertEquals(expectedUpstreams.size(), actual.size());
            for (int i = 0; i < expectedUpstreams.size(); i++) {
                DiscoveryUpstreamData exp = expectedUpstreams.get(i);
                DiscoveryUpstreamData act = actual.get(i);
                assertEquals(exp.getProtocol(), act.getProtocol());
                assertEquals(exp.getUrl(), act.getUrl());
                assertEquals(exp.getStatus(), act.getStatus());
                assertEquals(exp.getWeight(), act.getWeight());
                assertEquals(exp.getProps(), act.getProps());
                assertEquals(exp.getDateCreated(), act.getDateCreated());
            }
        }
    }

    private static List<DiscoverySyncData> buildFixture(final int totalUpstreams, final int propsChars) {
        int selectorCount = Math.max(1, totalUpstreams / UPSTREAMS_PER_SELECTOR);
        String props = buildProps(propsChars);
        Timestamp created = Timestamp.valueOf("2026-01-02 03:04:05");
        Timestamp updated = Timestamp.valueOf("2026-01-02 04:05:06");
        List<DiscoverySyncData> selectors = new ArrayList<>(selectorCount);
        for (int s = 0; s < selectorCount; s++) {
            String selectorId = String.format(Locale.ROOT, "selector-%05d", s);
            String handlerId = String.format(Locale.ROOT, "handler-%05d", s);
            List<DiscoveryUpstreamData> upstreams = new ArrayList<>(UPSTREAMS_PER_SELECTOR);
            for (int u = 0; u < UPSTREAMS_PER_SELECTOR; u++) {
                int index = s * UPSTREAMS_PER_SELECTOR + u;
                upstreams.add(DiscoveryUpstreamData.builder()
                        .id(String.format(Locale.ROOT, "18000000000000%05d", index))
                        .discoveryHandlerId(handlerId)
                        .protocol("http://")
                        .url(String.format(Locale.ROOT, "10.24.%d.%d:8080", (index / 250) % 250, (index % 250) + 1))
                        .status(0)
                        .weight(WEIGHT_DEFAULT)
                        .props(props)
                        .namespaceId(NAMESPACE)
                        .dateCreated(new Timestamp(created.getTime()))
                        .dateUpdated(new Timestamp(updated.getTime()))
                        .build());
            }
            DiscoverySyncData syncData = new DiscoverySyncData();
            syncData.setDiscoveryHandlerId(handlerId);
            syncData.setSelectorId(selectorId);
            syncData.setSelectorName("svc-" + selectorId);
            syncData.setPluginName("divide");
            syncData.setNamespaceId(NAMESPACE);
            syncData.setUpstreamDataList(upstreams);
            selectors.add(syncData);
        }
        return Collections.unmodifiableList(selectors);
    }

    private static String buildProps(final int targetChars) {
        String base = "{\"warmupTime\":\"10\",\"status\":\"true\"}";
        if (targetChars <= base.length()) {
            return base;
        }
        String prefix = "{\"warmupTime\":\"10\",\"status\":\"true\",\"meta\":\"";
        String suffix = "\"}";
        int paddingLength = Math.max(0, targetChars - prefix.length() - suffix.length());
        char[] pad = new char[paddingLength];
        Arrays.fill(pad, 'a');
        return prefix + new String(pad) + suffix;
    }

    private static WireMetrics measureWireMessages(final List<String> messages) throws IOException {
        long rawTotal = 0;
        long gzipTotal = 0;
        for (String message : messages) {
            byte[] raw = message.getBytes(StandardCharsets.UTF_8);
            ByteArrayOutputStream compressed = new ByteArrayOutputStream(raw.length / 2 + 64);
            try (GZIPOutputStream gzip = new GZIPOutputStream(compressed)) {
                gzip.write(raw);
            }
            rawTotal += raw.length;
            gzipTotal += compressed.size();
        }
        return new WireMetrics(rawTotal, gzipTotal);
    }

    private static long totalGcCount() {
        long count = 0;
        for (GarbageCollectorMXBean bean : ManagementFactory.getGarbageCollectorMXBeans()) {
            long c = bean.getCollectionCount();
            if (c > 0) {
                count += c;
            }
        }
        return count;
    }

    private static long totalGcTimeMs() {
        long time = 0;
        for (GarbageCollectorMXBean bean : ManagementFactory.getGarbageCollectorMXBeans()) {
            long t = bean.getCollectionTime();
            if (t > 0) {
                time += t;
            }
        }
        return time;
    }

    private enum Channel {
        WEBSOCKET_V1_UPDATE("websocket-v1-update"),
        WEBSOCKET_V2_MYSELF("websocket-v2-myself"),
        WEBSOCKET_V1_DELETE("websocket-v1-delete"),
        HTTP_FETCH("http-fetch"),
        REGISTRY_PATH("registry-path");

        private final String label;

        Channel(final String label) {
            this.label = label;
        }
    }

    private static final class WireMetrics {

        private final long jsonBytes;

        private final long gzipBytes;

        private WireMetrics(final long jsonBytes, final long gzipBytes) {
            this.jsonBytes = jsonBytes;
            this.gzipBytes = gzipBytes;
        }
    }

    /**
     * Zero-allocation concurrent lookup probe backed by a multi-tier latency histogram so every
     * observation across the entire sync/apply window (including GC pauses) is retained.
     */
    private static final class LookupProbe implements Runnable {

        private static final int TIER_BUCKETS = 1000;

        private static final long TIER1_STEP_NS = 100L;

        private static final long TIER1_LIMIT_NS = TIER_BUCKETS * TIER1_STEP_NS;

        private static final long TIER2_STEP_NS = 10_000L;

        private static final long TIER2_LIMIT_NS = TIER1_LIMIT_NS + TIER_BUCKETS * TIER2_STEP_NS;

        private static final long TIER3_STEP_NS = 1_000_000L;

        private static final long TIER3_LIMIT_NS = TIER2_LIMIT_NS + TIER_BUCKETS * TIER3_STEP_NS;

        private final ConcurrentHashMap<String, List<DiscoveryUpstreamData>> cache;

        private final List<String> keys;

        private final AtomicBoolean running = new AtomicBoolean(true);

        private final CountDownLatch started = new CountDownLatch(1);

        private final long[] tier1 = new long[TIER_BUCKETS];

        private final long[] tier2 = new long[TIER_BUCKETS];

        private final long[] tier3 = new long[TIER_BUCKETS];

        private long overflowCount;

        private long totalCount;

        private long maxObservedNs;

        private LookupProbe(final ConcurrentHashMap<String, List<DiscoveryUpstreamData>> cache, final List<String> keys) {
            this.cache = cache;
            this.keys = keys;
        }

        @Override
        public void run() {
            int size = keys.size();
            int cursor = 0;
            started.countDown();
            while (running.get()) {
                String key = keys.get(cursor);
                cursor = (cursor + 1) % size;
                long start = System.nanoTime();
                List<DiscoveryUpstreamData> upstreams = cache.get(key);
                if (Objects.nonNull(upstreams) && !upstreams.isEmpty()) {
                    upstreams.get(cursor % upstreams.size()).getUrl();
                }
                record(System.nanoTime() - start);
            }
        }

        private void record(final long elapsedNs) {
            long ns = Math.max(0L, elapsedNs);
            totalCount++;
            if (ns > maxObservedNs) {
                maxObservedNs = ns;
            }
            if (ns < TIER1_LIMIT_NS) {
                tier1[(int) (ns / TIER1_STEP_NS)]++;
            } else if (ns < TIER2_LIMIT_NS) {
                tier2[(int) ((ns - TIER1_LIMIT_NS) / TIER2_STEP_NS)]++;
            } else if (ns < TIER3_LIMIT_NS) {
                tier3[(int) ((ns - TIER2_LIMIT_NS) / TIER3_STEP_NS)]++;
            } else {
                overflowCount++;
            }
        }

        private void awaitStarted() throws InterruptedException {
            started.await();
        }

        private void stop() {
            running.set(false);
        }

        private long maxNs() {
            return maxObservedNs;
        }

        private long percentileNs(final double ratio) {
            if (totalCount == 0) {
                return 0;
            }
            long target = Math.max(1L, (long) Math.ceil(ratio * totalCount));
            long cumulative = 0;
            for (int i = 0; i < TIER_BUCKETS; i++) {
                cumulative += tier1[i];
                if (cumulative >= target) {
                    return (i + 1L) * TIER1_STEP_NS;
                }
            }
            for (int i = 0; i < TIER_BUCKETS; i++) {
                cumulative += tier2[i];
                if (cumulative >= target) {
                    return TIER1_LIMIT_NS + (i + 1L) * TIER2_STEP_NS;
                }
            }
            for (int i = 0; i < TIER_BUCKETS; i++) {
                cumulative += tier3[i];
                if (cumulative >= target) {
                    return TIER2_LIMIT_NS + (i + 1L) * TIER3_STEP_NS;
                }
            }
            return overflowCount > 0 ? maxObservedNs : TIER3_LIMIT_NS;
        }
    }
}
