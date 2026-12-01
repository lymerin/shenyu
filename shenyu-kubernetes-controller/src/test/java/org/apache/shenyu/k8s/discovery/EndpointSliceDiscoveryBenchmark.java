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

package org.apache.shenyu.k8s.discovery;

import com.sun.management.ThreadMXBean;
import io.kubernetes.client.informer.SharedIndexInformer;
import io.kubernetes.client.informer.cache.Cache;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.models.CoreV1EndpointPort;
import io.kubernetes.client.openapi.models.DiscoveryV1EndpointPort;
import io.kubernetes.client.openapi.models.V1Endpoint;
import io.kubernetes.client.openapi.models.V1EndpointAddress;
import io.kubernetes.client.openapi.models.V1EndpointConditions;
import io.kubernetes.client.openapi.models.V1EndpointSlice;
import io.kubernetes.client.openapi.models.V1EndpointSubset;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1ObjectReference;
import org.apache.shenyu.common.config.ShenyuConfig;
import org.apache.shenyu.common.dto.DiscoverySyncData;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.enums.PluginEnum;
import org.apache.shenyu.k8s.repository.ShenyuCacheRepository;
import org.apache.shenyu.loadbalancer.cache.UpstreamCacheManager;
import org.apache.shenyu.plugin.base.cache.BaseDataCache;
import org.apache.shenyu.plugin.base.cache.CommonDiscoveryUpstreamDataSubscriber;
import org.apache.shenyu.plugin.base.cache.CommonPluginDataSubscriber;
import org.apache.shenyu.plugin.divide.handler.DivideUpstreamDataHandler;
import org.apache.shenyu.plugin.global.subsciber.MetaDataCacheSubscriber;
import org.apache.shenyu.sync.data.api.MetaDataSubscriber;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Opt-in scale benchmark for large Kubernetes Services (1,000 and 5,000 endpoints across 10 and 50
 * EndpointSlices), measuring single-Pod update latency, CPU time, allocation, and zero-churn
 * relist/resplit behavior compared against legacy {@code core/v1} {@link V1Endpoints}.
 *
 * <p>Run locally with:
 * {@code ./mvnw -pl shenyu-kubernetes-controller -am test -Dtest=EndpointSliceDiscoveryBenchmark
 * -Dsurefire.failIfNoSpecifiedTests=false -Dshenyu.k8s.discovery.benchmark=true}
 */
@EnabledIfSystemProperty(named = "shenyu.k8s.discovery.benchmark", matches = "true")
public final class EndpointSliceDiscoveryBenchmark {

    private static final String NAMESPACE = "bench-ns";

    private static final String SERVICE = "bench-svc";

    private static final int ENDPOINTS_PER_SLICE = 100;

    private final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();

    private final int warmup = Integer.getInteger("shenyu.benchmark.warmup", 20);

    private final int iterations = Integer.getInteger("shenyu.benchmark.iterations", 100);

    @Test
    public void benchmarkLargeServiceDiscovery() throws IOException {
        assertTrue(threads.isThreadAllocatedMemorySupported());
        assertTrue(threads.isCurrentThreadCpuTimeSupported());
        assertTrue(warmup > 0 && iterations > 0);
        threads.setThreadAllocatedMemoryEnabled(true);
        threads.setThreadCpuTimeEnabled(true);

        List<String> rows = new ArrayList<>();
        rows.add("variant,endpoints,slices,iterations,p50_us,p99_us,avg_cpu_us,avg_alloc_kb,downstream_writes");
        for (int totalEndpoints : List.of(1000, 5000)) {
            int sliceCount = totalEndpoints / ENDPOINTS_PER_SLICE;
            rows.add(measureEndpointSliceSinglePodUpdate(totalEndpoints, sliceCount));
            rows.add(measureLegacyEndpointsSinglePodUpdate(totalEndpoints, sliceCount));
            rows.add(measureEndpointSliceRelistAndResplitZeroChurn(totalEndpoints, sliceCount));
        }

        String csv = String.join(System.lineSeparator(), rows) + System.lineSeparator();
        String outputPath = System.getProperty("shenyu.benchmark.output");
        if (Objects.nonNull(outputPath) && !outputPath.isBlank()) {
            Files.writeString(Path.of(outputPath), csv);
        }
        System.out.print(csv);
    }

    private String measureEndpointSliceSinglePodUpdate(final int totalEndpoints, final int sliceCount) {
        Cache<V1EndpointSlice> cache = new Cache<>();
        EndpointSliceDiscovery discovery = new EndpointSliceDiscovery(mockSliceInformer(cache));
        List<V1EndpointSlice> slices = buildSlices(sliceCount, ENDPOINTS_PER_SLICE);
        for (V1EndpointSlice slice : slices) {
            cache.add(slice);
        }

        // Pre-build per-iteration updates so latency, CPU, and allocation exclude fixture setup.
        V1EndpointSlice baseSlice0 = slices.get(0);
        for (int i = 0; i < warmup; i++) {
            cache.update(mutateFirstEndpoint(baseSlice0, i));
            assertEquals(totalEndpoints, discovery.resolve(NAMESPACE, SERVICE, null).routableEndpoints().size());
        }
        List<V1EndpointSlice> updates = new ArrayList<>(iterations);
        for (int i = 0; i < iterations; i++) {
            updates.add(mutateFirstEndpoint(baseSlice0, warmup + i));
        }

        long[] latenciesNs = new long[iterations];
        int[] resolvedCounts = new int[iterations];
        long cpuBefore = threads.getCurrentThreadCpuTime();
        long allocBefore = threads.getThreadAllocatedBytes(Thread.currentThread().getId());
        for (int i = 0; i < iterations; i++) {
            long start = System.nanoTime();
            cache.update(updates.get(i));
            ServiceEndpointSnapshot snapshot = discovery.resolve(NAMESPACE, SERVICE, null);
            latenciesNs[i] = System.nanoTime() - start;
            resolvedCounts[i] = snapshot.routableEndpoints().size();
        }
        long cpuTotal = threads.getCurrentThreadCpuTime() - cpuBefore;
        long allocTotal = threads.getThreadAllocatedBytes(Thread.currentThread().getId()) - allocBefore;
        for (int count : resolvedCounts) {
            assertEquals(totalEndpoints, count);
        }
        return formatRow("endpointslice_single_pod_update", totalEndpoints, sliceCount, latenciesNs, cpuTotal, allocTotal, "N/A");
    }

    private String measureLegacyEndpointsSinglePodUpdate(final int totalEndpoints, final int sliceCount) {
        Cache<V1Endpoints> cache = new Cache<>();
        LegacyEndpointsDiscovery discovery = new LegacyEndpointsDiscovery(new Lister<>(cache));
        cache.add(buildLegacyEndpoints(totalEndpoints, 0));

        for (int i = 0; i < warmup; i++) {
            cache.update(buildLegacyEndpoints(totalEndpoints, i));
            assertEquals(totalEndpoints, discovery.resolve(NAMESPACE, SERVICE, null).routableEndpoints().size());
        }
        List<V1Endpoints> updates = new ArrayList<>(iterations);
        for (int i = 0; i < iterations; i++) {
            updates.add(buildLegacyEndpoints(totalEndpoints, warmup + i));
        }

        long[] latenciesNs = new long[iterations];
        int[] resolvedCounts = new int[iterations];
        long cpuBefore = threads.getCurrentThreadCpuTime();
        long allocBefore = threads.getThreadAllocatedBytes(Thread.currentThread().getId());
        for (int i = 0; i < iterations; i++) {
            long start = System.nanoTime();
            cache.update(updates.get(i));
            ServiceEndpointSnapshot snapshot = discovery.resolve(NAMESPACE, SERVICE, null);
            latenciesNs[i] = System.nanoTime() - start;
            resolvedCounts[i] = snapshot.routableEndpoints().size();
        }
        long cpuTotal = threads.getCurrentThreadCpuTime() - cpuBefore;
        long allocTotal = threads.getThreadAllocatedBytes(Thread.currentThread().getId()) - allocBefore;
        for (int count : resolvedCounts) {
            assertEquals(totalEndpoints, count);
        }
        return formatRow("legacy_endpoints_single_pod_update", totalEndpoints, sliceCount, latenciesNs, cpuTotal, allocTotal, "N/A");
    }

    private String measureEndpointSliceRelistAndResplitZeroChurn(final int totalEndpoints, final int sliceCount) {
        final String selectorId = "bench-zero-churn-" + totalEndpoints;
        Cache<V1EndpointSlice> cache = new Cache<>();
        EndpointSliceDiscovery discovery = new EndpointSliceDiscovery(mockSliceInformer(cache));
        List<V1EndpointSlice> originalSlices = buildSlices(sliceCount, ENDPOINTS_PER_SLICE);
        List<V1EndpointSlice> resplitSlices = buildSlices(sliceCount * 2, ENDPOINTS_PER_SLICE / 2);
        Collections.reverse(resplitSlices);
        cache.replace(originalSlices, "rv-init");

        AtomicInteger downstreamWrites = new AtomicInteger();
        CommonDiscoveryUpstreamDataSubscriber delegate =
                new CommonDiscoveryUpstreamDataSubscriber(List.of(new DivideUpstreamDataHandler()));
        CommonDiscoveryUpstreamDataSubscriber countingSubscriber = new CommonDiscoveryUpstreamDataSubscriber(List.of()) {
            @Override
            public void onSubscribe(final DiscoverySyncData discoverySyncData) {
                downstreamWrites.incrementAndGet();
                delegate.onSubscribe(discoverySyncData);
            }
        };
        ShenyuCacheRepository repository = new ShenyuCacheRepository(
                new CommonPluginDataSubscriber(List.of(),
                        new ShenyuConfig.SelectorMatchCache(),
                        new ShenyuConfig.RuleMatchCache()),
                countingSubscriber,
                mock(MetaDataSubscriber.class),
                mock(MetaDataCacheSubscriber.class));
        SelectorData selector = SelectorData.builder()
                .id(selectorId)
                .pluginId(String.valueOf(PluginEnum.DIVIDE.getCode()))
                .pluginName(PluginEnum.DIVIDE.getName())
                .name(selectorId)
                .enabled(true)
                .handle("[]")
                .build();

        try {
            ServiceEndpointSnapshot initial = discovery.resolve(NAMESPACE, SERVICE, null);
            repository.saveOrUpdateSelectorData(selector, toDiscoveryUpstreams(initial.endpoints()));
            assertEquals(1, downstreamWrites.get());
            downstreamWrites.set(0);

            for (int i = 0; i < warmup; i++) {
                cache.replace((i % 2 == 0) ? resplitSlices : originalSlices, "rv-w-" + i);
                ServiceEndpointSnapshot snap = discovery.resolve(NAMESPACE, SERVICE, null);
                repository.saveOrUpdateSelectorData(selector, toDiscoveryUpstreams(snap.endpoints()));
            }
            assertEquals(0, downstreamWrites.get());

            long[] latenciesNs = new long[iterations];
            long cpuBefore = threads.getCurrentThreadCpuTime();
            long allocBefore = threads.getThreadAllocatedBytes(Thread.currentThread().getId());
            for (int i = 0; i < iterations; i++) {
                List<V1EndpointSlice> batch = (i % 2 == 0) ? resplitSlices : originalSlices;
                long start = System.nanoTime();
                cache.replace(batch, "rv-i-" + i);
                ServiceEndpointSnapshot snap = discovery.resolve(NAMESPACE, SERVICE, null);
                repository.saveOrUpdateSelectorData(selector, toDiscoveryUpstreams(snap.endpoints()));
                latenciesNs[i] = System.nanoTime() - start;
            }
            long cpuTotal = threads.getCurrentThreadCpuTime() - cpuBefore;
            long allocTotal = threads.getThreadAllocatedBytes(Thread.currentThread().getId()) - allocBefore;
            assertEquals(0, downstreamWrites.get());
            return formatRow("endpointslice_relist_resplit_zero_churn", totalEndpoints, sliceCount,
                    latenciesNs, cpuTotal, allocTotal, String.valueOf(downstreamWrites.get()));
        } finally {
            UpstreamCacheManager.getInstance().removeByKey(selectorId);
            BaseDataCache.getInstance().removeSelectData(
                    SelectorData.builder().pluginName(PluginEnum.DIVIDE.getName()).id(selectorId).build());
        }
    }

    private String formatRow(final String variant,
                             final int endpoints,
                             final int slices,
                             final long[] latenciesNs,
                             final long cpuTotalNs,
                             final long allocTotalBytes,
                             final String downstreamWrites) {
        long[] sorted = Arrays.copyOf(latenciesNs, latenciesNs.length);
        Arrays.sort(sorted);
        double p50Us = sorted[sorted.length / 2] / 1_000.0;
        double p99Us = sorted[(int) Math.min(sorted.length - 1, Math.ceil(sorted.length * 0.99) - 1)] / 1_000.0;
        double avgCpuUs = (cpuTotalNs / (double) iterations) / 1_000.0;
        double avgAllocKb = (allocTotalBytes / (double) iterations) / 1024.0;
        return String.format(Locale.ROOT, "%s,%d,%d,%d,%.1f,%.1f,%.1f,%.1f,%s",
                variant, endpoints, slices, iterations, p50Us, p99Us, avgCpuUs, avgAllocKb, downstreamWrites);
    }

    private static List<DiscoveryUpstreamData> toDiscoveryUpstreams(final List<ResolvedEndpoint> endpoints) {
        List<DiscoveryUpstreamData> result = new ArrayList<>(endpoints.size());
        for (ResolvedEndpoint endpoint : endpoints) {
            result.add(DiscoveryUpstreamConverter.toDiscoveryUpstream(endpoint, "http://", 100));
        }
        return result;
    }

    private static List<V1EndpointSlice> buildSlices(final int sliceCount, final int endpointsPerSlice) {
        List<V1EndpointSlice> slices = new ArrayList<>(sliceCount);
        int seq = 0;
        for (int s = 0; s < sliceCount; s++) {
            List<V1Endpoint> endpoints = new ArrayList<>(endpointsPerSlice);
            for (int e = 0; e < endpointsPerSlice; e++) {
                endpoints.add(new V1Endpoint()
                        .addresses(List.of(ipv4(seq)))
                        .targetRef(new V1ObjectReference().kind("Pod").uid("uid-" + seq))
                        .conditions(new V1EndpointConditions().ready(true).serving(true).terminating(false)));
                seq++;
            }
            slices.add(new V1EndpointSlice()
                    .metadata(new V1ObjectMeta()
                            .namespace(NAMESPACE)
                            .name(SERVICE + "-s" + sliceCount + "-" + s)
                            .labels(Map.of(EndpointSliceAggregator.SERVICE_NAME_LABEL, SERVICE)))
                    .addressType("IPv4")
                    .ports(List.of(new DiscoveryV1EndpointPort().name("http").port(8080).protocol("TCP")))
                    .endpoints(endpoints));
        }
        return slices;
    }

    private static V1EndpointSlice mutateFirstEndpoint(final V1EndpointSlice slice, final int generation) {
        List<V1Endpoint> updated = new ArrayList<>(slice.getEndpoints());
        updated.set(0, new V1Endpoint()
                .addresses(List.of("10.0.0.0"))
                .targetRef(new V1ObjectReference().kind("Pod").uid("uid-gen-" + generation))
                .conditions(new V1EndpointConditions().ready(true).serving(true).terminating(false)));
        return new V1EndpointSlice()
                .metadata(slice.getMetadata())
                .addressType(slice.getAddressType())
                .ports(slice.getPorts())
                .endpoints(updated);
    }

    private static V1Endpoints buildLegacyEndpoints(final int totalEndpoints, final int generation) {
        List<V1EndpointAddress> addresses = new ArrayList<>(totalEndpoints);
        for (int seq = 0; seq < totalEndpoints; seq++) {
            String uid = (seq == 0) ? "uid-gen-" + generation : "uid-" + seq;
            addresses.add(new V1EndpointAddress()
                    .ip(ipv4(seq))
                    .targetRef(new V1ObjectReference().kind("Pod").uid(uid)));
        }
        return new V1Endpoints()
                .metadata(new V1ObjectMeta().namespace(NAMESPACE).name(SERVICE))
                .subsets(List.of(new V1EndpointSubset()
                        .ports(List.of(new CoreV1EndpointPort().name("http").port(8080).protocol("TCP")))
                        .addresses(addresses)));
    }

    private static String ipv4(final int seq) {
        return "10." + ((seq >> 16) & 255) + "." + ((seq >> 8) & 255) + "." + (seq & 255);
    }

    @SuppressWarnings("unchecked")
    private static SharedIndexInformer<V1EndpointSlice> mockSliceInformer(final Cache<V1EndpointSlice> cache) {
        SharedIndexInformer<V1EndpointSlice> informer = mock(SharedIndexInformer.class);
        when(informer.getIndexer()).thenReturn(cache);
        when(informer.hasSynced()).thenReturn(true);
        doAnswer(inv -> {
            cache.addIndexers(inv.getArgument(0));
            return null;
        }).when(informer).addIndexers(any());
        return informer;
    }
}
