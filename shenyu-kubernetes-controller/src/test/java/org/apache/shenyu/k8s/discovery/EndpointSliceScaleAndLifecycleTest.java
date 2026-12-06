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

import com.google.gson.JsonParser;
import io.kubernetes.client.custom.IntOrString;
import io.kubernetes.client.extended.controller.reconciler.Request;
import io.kubernetes.client.extended.controller.reconciler.Result;
import io.kubernetes.client.informer.SharedIndexInformer;
import io.kubernetes.client.informer.cache.Cache;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.models.DiscoveryV1EndpointPort;
import io.kubernetes.client.openapi.models.V1Endpoint;
import io.kubernetes.client.openapi.models.V1EndpointConditions;
import io.kubernetes.client.openapi.models.V1EndpointSlice;
import io.kubernetes.client.openapi.models.V1Ingress;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1ObjectReference;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServiceBackendPort;
import io.kubernetes.client.openapi.models.V1ServiceBuilder;
import io.kubernetes.client.openapi.models.V1ServicePortBuilder;
import io.kubernetes.client.util.generic.dynamic.DynamicKubernetesObject;
import org.apache.shenyu.common.config.ShenyuConfig;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.enums.PluginEnum;
import org.apache.shenyu.k8s.cache.IngressSelectorCache;
import org.apache.shenyu.k8s.cache.ServiceIngressCache;
import org.apache.shenyu.k8s.common.IngressBackendPort;
import org.apache.shenyu.k8s.common.IngressConfiguration;
import org.apache.shenyu.k8s.common.ServiceIngressRelation;
import org.apache.shenyu.k8s.common.ShenyuMemoryConfig;
import org.apache.shenyu.k8s.parser.HttpRouteParser;
import org.apache.shenyu.k8s.reconciler.EndpointsReconciler;
import org.apache.shenyu.k8s.repository.ShenyuCacheRepository;
import org.apache.shenyu.loadbalancer.cache.UpstreamCacheManager;
import org.apache.shenyu.loadbalancer.entity.Upstream;
import org.apache.shenyu.plugin.base.cache.BaseDataCache;
import org.apache.shenyu.plugin.base.cache.CommonDiscoveryUpstreamDataSubscriber;
import org.apache.shenyu.plugin.base.cache.CommonPluginDataSubscriber;
import org.apache.shenyu.plugin.base.circuitbreaker.UpstreamCircuitBreaker;
import org.apache.shenyu.plugin.divide.handler.DivideUpstreamDataHandler;
import org.apache.shenyu.plugin.global.subsciber.MetaDataCacheSubscriber;
import org.apache.shenyu.sync.data.api.MetaDataSubscriber;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Acceptance verification for large multi-slice Services (1,000-5,000 endpoints across 10-50 slices),
 * multi-Service secondary-index isolation, slice resplit/relist zero-churn, and end-to-end rolling
 * update lifecycle across both Gateway API and Ingress paths.
 */
public final class EndpointSliceScaleAndLifecycleTest {

    private static final String NAMESPACE = "scale-ns";

    private static final String RESPLIT_SELECTOR_ID = "k8s-scale-resplit-selector";

    private static final String INGRESS_SELECTOR_ID = "k8s-scale-ingress-lifecycle-selector";

    private static final String INGRESS_NAME = "rolling-ing";

    private static final String ROLLING_SVC = "rolling-svc";

    private String gatewaySelectorId;

    @AfterEach
    public void tearDown() {
        cleanupSelector(RESPLIT_SELECTOR_ID);
        cleanupSelector(INGRESS_SELECTOR_ID);
        if (Objects.nonNull(gatewaySelectorId)) {
            cleanupSelector(gatewaySelectorId);
            gatewaySelectorId = null;
        }
        ServiceIngressCache.getInstance().removeAllIngressName(NAMESPACE, ROLLING_SVC);
        IngressSelectorCache.getInstance().remove(NAMESPACE, INGRESS_NAME, PluginEnum.DIVIDE.getName());
    }

    @Test
    public void testLargeServiceAggregation1000And5000EndpointsAcrossSlices() {
        Cache<V1EndpointSlice> cache1k = new Cache<>();
        EndpointSliceDiscovery discovery1k = new EndpointSliceDiscovery(mockSliceInformer(cache1k, true));
        for (V1EndpointSlice slice : buildIpv4Slices("svc-1k", 10, 100, 8080, 0)) {
            cache1k.add(slice);
        }
        V1Service svc1k = buildService("svc-1k", List.of("IPv4"), "http", 80, "http");
        ServiceEndpointSnapshot snap1k = discovery1k.resolve(NAMESPACE, "svc-1k", svc1k);
        Assertions.assertTrue(snap1k.isSynced());
        Assertions.assertEquals(1000, snap1k.routableEndpoints().size());
        Assertions.assertEquals("10.0.0.0:8080", snap1k.routableEndpoints().get(0).authority());
        Assertions.assertEquals("uid-0", snap1k.routableEndpoints().get(0).targetUid());

        Cache<V1EndpointSlice> cache5k = new Cache<>();
        SharedIndexInformer<V1EndpointSlice> informer5k = mockSliceInformer(cache5k, true);
        EndpointSliceDiscovery discovery5kPrimary = new EndpointSliceDiscovery(informer5k);
        for (V1EndpointSlice slice : buildIpv4Slices("svc-5k", 25, 100, 8080, 0)) {
            cache5k.add(slice);
        }
        for (V1EndpointSlice slice : buildIpv6Slices("svc-5k", 25, 100, 8443)) {
            cache5k.add(slice);
        }
        V1Service dualStackSvc = buildService("svc-5k", List.of("IPv4", "IPv6"), "http", 80, "http");
        ServiceEndpointSnapshot primarySnap5k = discovery5kPrimary.resolve(NAMESPACE, "svc-5k", dualStackSvc);
        Assertions.assertEquals(2500, primarySnap5k.routableEndpoints().size());
        Assertions.assertEquals(EndpointAddressFamily.IPV4, primarySnap5k.routableEndpoints().get(0).addressFamily());

        EndpointSliceDiscovery discovery5kAll = new EndpointSliceDiscovery(informer5k, KubernetesIpFamilyPolicy.ALL);
        ServiceEndpointSnapshot snap5k = discovery5kAll.resolve(NAMESPACE, "svc-5k", dualStackSvc);
        Assertions.assertEquals(5000, snap5k.routableEndpoints().size());
        List<ResolvedEndpoint> matchedHttp = snap5k.selectRoutableForPort(
                dualStackSvc, IngressBackendPort.from(new V1ServiceBackendPort().number(80)), "TCP");
        Assertions.assertEquals(5000, matchedHttp.size());
        Assertions.assertEquals(EndpointAddressFamily.IPV4, matchedHttp.get(0).addressFamily());
        Assertions.assertEquals(8080, matchedHttp.get(0).port());
        Assertions.assertEquals(EndpointAddressFamily.IPV6, matchedHttp.get(2500).addressFamily());
        Assertions.assertEquals(8443, matchedHttp.get(2500).port());
        Assertions.assertTrue(matchedHttp.get(2500).authority().startsWith("[fd00:"));
    }

    @Test
    public void testMultiServiceIndexIsolationOnSingleSliceUpdate() {
        Cache<V1EndpointSlice> cache = new Cache<>();
        EndpointSliceDiscovery discovery = new EndpointSliceDiscovery(mockSliceInformer(cache, true));
        List<V1EndpointSlice> initialSlices = new ArrayList<>(50);
        for (int svcIdx = 0; svcIdx < 50; svcIdx++) {
            String svcName = "svc-" + svcIdx;
            V1EndpointSlice slice = buildIpv4Slices(svcName, 1, 100, 8080, svcIdx * 100).get(0);
            initialSlices.add(slice);
            cache.add(slice);
        }

        ServiceEndpointSnapshot beforeSvc0 = discovery.resolve(NAMESPACE, "svc-0", null);
        ServiceEndpointSnapshot beforeSvc49 = discovery.resolve(NAMESPACE, "svc-49", null);
        Assertions.assertEquals(100, beforeSvc0.routableEndpoints().size());
        Assertions.assertEquals(100, beforeSvc49.routableEndpoints().size());

        List<String> notified = new ArrayList<>();
        EndpointSliceEventHandler handler = new EndpointSliceEventHandler((ns, svc) -> notified.add(ns + "/" + svc));
        for (V1EndpointSlice slice : initialSlices) {
            handler.onAdd(slice);
        }
        notified.clear();

        V1EndpointSlice oldSvc25 = initialSlices.get(25);
        List<V1Endpoint> updatedEndpoints = new ArrayList<>(oldSvc25.getEndpoints());
        updatedEndpoints.set(0, endpoint("10.9.9.9", "uid-replacement", true, true, false));
        V1EndpointSlice newSvc25 = slice("svc-25-slice-0", "svc-25", "IPv4", 8080, updatedEndpoints);
        cache.update(newSvc25);
        handler.onUpdate(oldSvc25, newSvc25);

        Assertions.assertEquals(List.of(NAMESPACE + "/svc-25"), notified);
        ServiceEndpointSnapshot afterSvc25 = discovery.resolve(NAMESPACE, "svc-25", null);
        Assertions.assertTrue(afterSvc25.routableEndpoints().stream()
                .anyMatch(ep -> "10.9.9.9:8080".equals(ep.authority()) && "uid-replacement".equals(ep.targetUid())));
        Assertions.assertEquals(beforeSvc0.routableEndpoints(), discovery.resolve(NAMESPACE, "svc-0", null).routableEndpoints());
        Assertions.assertEquals(beforeSvc49.routableEndpoints(), discovery.resolve(NAMESPACE, "svc-49", null).routableEndpoints());
    }

    @Test
    public void testSliceResplitAndRelistProduceZeroDownstreamChurn() {
        Cache<V1EndpointSlice> cache = new Cache<>();
        EndpointSliceDiscovery discovery = new EndpointSliceDiscovery(mockSliceInformer(cache, true));
        List<V1EndpointSlice> tenSlices = buildIpv4Slices("resplit-svc", 10, 100, 8080, 0);
        for (V1EndpointSlice slice : tenSlices) {
            cache.add(slice);
        }

        CommonDiscoveryUpstreamDataSubscriber discoverySubscriber = spy(
                new CommonDiscoveryUpstreamDataSubscriber(List.of(new DivideUpstreamDataHandler())));
        ShenyuCacheRepository repository = newRepository(discoverySubscriber);
        SelectorData selector = SelectorData.builder()
                .id(RESPLIT_SELECTOR_ID)
                .pluginId(String.valueOf(PluginEnum.DIVIDE.getCode()))
                .pluginName(PluginEnum.DIVIDE.getName())
                .name("resplit-selector")
                .enabled(true)
                .handle("[]")
                .build();

        ServiceEndpointSnapshot initialSnap = discovery.resolve(NAMESPACE, "resplit-svc", null);
        repository.saveOrUpdateSelectorData(selector, toDiscoveryUpstreams(initialSnap.endpoints()));
        verify(discoverySubscriber, times(1)).onSubscribe(any());
        Assertions.assertEquals(1000,
                UpstreamCacheManager.getInstance().findUpstreamListBySelectorId(RESPLIT_SELECTOR_ID).size());

        // Resplit the exact same 1,000 endpoints from 10x100 slices into 20x50 differently named slices in reverse order.
        List<V1EndpointSlice> twentySlices = buildIpv4Slices("resplit-svc", 20, 50, 8080, 0);
        List<V1EndpointSlice> shuffled = new ArrayList<>(twentySlices);
        Collections.reverse(shuffled);
        cache.replace(shuffled, "rv-resplit");

        ServiceEndpointSnapshot afterResplit = discovery.resolve(NAMESPACE, "resplit-svc", null);
        Assertions.assertEquals(initialSnap.endpoints(), afterResplit.endpoints());
        repository.saveOrUpdateSelectorData(selector, toDiscoveryUpstreams(afterResplit.endpoints()));
        verify(discoverySubscriber, times(1)).onSubscribe(any());

        // Simulate a full Informer relist with equivalent slices -> still zero downstream writes.
        cache.replace(twentySlices, "rv-relist");
        ServiceEndpointSnapshot afterRelist = discovery.resolve(NAMESPACE, "resplit-svc", null);
        repository.saveOrUpdateSelectorData(selector, toDiscoveryUpstreams(afterRelist.endpoints()));
        verify(discoverySubscriber, times(1)).onSubscribe(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGatewayApiAndIngressRollingUpdateLifecycleEndToEnd() {
        Cache<V1EndpointSlice> sliceCache = new Cache<>();
        SharedIndexInformer<V1EndpointSlice> sliceInformer = mockSliceInformer(sliceCache, true);
        final EndpointSliceDiscovery discovery = new EndpointSliceDiscovery(sliceInformer);

        Cache<V1Service> serviceCache = new Cache<>();
        V1Service service = buildService(ROLLING_SVC, List.of("IPv4"), "http", 80, "http");
        serviceCache.add(service);

        CommonDiscoveryUpstreamDataSubscriber discoverySubscriber = spy(
                new CommonDiscoveryUpstreamDataSubscriber(List.of(new DivideUpstreamDataHandler())));
        ShenyuCacheRepository repository = newRepository(discoverySubscriber);
        final HttpRouteParser httpRouteParser = new HttpRouteParser(
                discovery, new Lister<>(serviceCache), new Lister<>(new Cache<>()));
        final DynamicKubernetesObject route = httpRoute(NAMESPACE, "rolling-route", ROLLING_SVC, 80);
        final EndpointsReconciler ingressReconciler = setupIngressReconciler(serviceCache, discovery, repository);

        // Phase 1: Both pods ready -> both routable on Gateway API and Ingress.
        sliceCache.add(slice("rolling-slice", ROLLING_SVC, "IPv4", 8080, List.of(
                endpoint("10.0.0.1", "uid-1", true, true, false),
                endpoint("10.0.0.2", "uid-2", true, true, false))));
        applyGatewayAndIngress(httpRouteParser, route, ingressReconciler, repository);
        assertBothRoutable(List.of("10.0.0.1:8080", "10.0.0.2:8080"));
        final String oldBreakerKey = UpstreamCircuitBreaker.buildKey(
                gatewaySelectorId, findUpstream(gatewaySelectorId, "10.0.0.1:8080"));

        // Phase 2: Pod 1 enters draining (terminating=true, serving=true) -> excluded from new traffic; sibling untouched.
        sliceCache.update(slice("rolling-slice", ROLLING_SVC, "IPv4", 8080, List.of(
                endpoint("10.0.0.1", "uid-1", false, true, true),
                endpoint("10.0.0.2", "uid-2", true, true, false))));
        applyGatewayAndIngress(httpRouteParser, route, ingressReconciler, repository);
        assertBothRoutable(List.of("10.0.0.2:8080"));

        // Phase 3: Pod 1 stops serving (terminating=true, serving=false) -> still excluded.
        sliceCache.update(slice("rolling-slice", ROLLING_SVC, "IPv4", 8080, List.of(
                endpoint("10.0.0.1", "uid-1", false, false, true),
                endpoint("10.0.0.2", "uid-2", true, true, false))));
        applyGatewayAndIngress(httpRouteParser, route, ingressReconciler, repository);
        assertBothRoutable(List.of("10.0.0.2:8080"));

        // Phase 4: Pod 1 removed -> cleanly evicted, no tombstone resurrection.
        sliceCache.update(slice("rolling-slice", ROLLING_SVC, "IPv4", 8080, List.of(
                endpoint("10.0.0.2", "uid-2", true, true, false))));
        applyGatewayAndIngress(httpRouteParser, route, ingressReconciler, repository);
        assertBothRoutable(List.of("10.0.0.2:8080"));

        // Phase 5: Replacement Pod reuses 10.0.0.1 with new UID -> circuit breaker stays isolated from old Pod failures.
        UpstreamCircuitBreaker breaker = UpstreamCircuitBreaker.create(1, 60_000L);
        breaker.recordFailure(oldBreakerKey);
        Assertions.assertFalse(breaker.isRequestAllowed(oldBreakerKey));

        sliceCache.update(slice("rolling-slice", ROLLING_SVC, "IPv4", 8080, List.of(
                endpoint("10.0.0.1", "uid-3", true, true, false),
                endpoint("10.0.0.2", "uid-2", true, true, false))));
        applyGatewayAndIngress(httpRouteParser, route, ingressReconciler, repository);
        assertBothRoutable(List.of("10.0.0.1:8080", "10.0.0.2:8080"));

        Upstream newPodUpstream = findUpstream(gatewaySelectorId, "10.0.0.1:8080");
        Assertions.assertEquals("uid-3", newPodUpstream.getInstanceId());
        String newBreakerKey = UpstreamCircuitBreaker.buildKey(gatewaySelectorId, newPodUpstream);
        Assertions.assertNotEquals(oldBreakerKey, newBreakerKey);
        Assertions.assertTrue(breaker.isRequestAllowed(newBreakerKey));
        breaker.recordFailure(oldBreakerKey);
        Assertions.assertTrue(breaker.isRequestAllowed(newBreakerKey));

        // Phase 6: Unsynced informer defers reconciliation without wiping; once synced, scale-to-zero clears routes.
        when(sliceInformer.hasSynced()).thenReturn(false);
        Assertions.assertEquals(new Result(true), ingressReconciler.reconcile(new Request(NAMESPACE, ROLLING_SVC)));
        Assertions.assertEquals(2, routableUrls(INGRESS_SELECTOR_ID).size());

        when(sliceInformer.hasSynced()).thenReturn(true);
        sliceCache.update(slice("rolling-slice", ROLLING_SVC, "IPv4", 8080, List.of()));
        ShenyuMemoryConfig emptyGateway = applyGatewayAndIngress(httpRouteParser, route, ingressReconciler, repository);
        Assertions.assertFalse(emptyGateway.isAllBackendsResolved());
        Assertions.assertEquals(List.of("127.0.0.1:1"), routableUrls(gatewaySelectorId));
        Assertions.assertTrue(routableUrls(INGRESS_SELECTOR_ID).isEmpty());
    }

    @SuppressWarnings("unchecked")
    private EndpointsReconciler setupIngressReconciler(final Cache<V1Service> serviceCache,
                                                       final EndpointSliceDiscovery discovery,
                                                       final ShenyuCacheRepository repository) {
        SharedIndexInformer<V1Ingress> ingressInformer = mock(SharedIndexInformer.class);
        when(ingressInformer.getIndexer()).thenReturn(new Cache<>());
        SharedIndexInformer<V1Service> serviceInformer = mock(SharedIndexInformer.class);
        when(serviceInformer.getIndexer()).thenReturn(serviceCache);
        ServiceIngressCache.getInstance().putIngressName(NAMESPACE, ROLLING_SVC,
                new ServiceIngressRelation(NAMESPACE, INGRESS_NAME,
                        IngressBackendPort.from(new V1ServiceBackendPort().number(80))));
        IngressSelectorCache.getInstance().put(NAMESPACE, INGRESS_NAME, PluginEnum.DIVIDE.getName(), INGRESS_SELECTOR_ID);
        repository.saveOrUpdateSelectorData(SelectorData.builder()
                .id(INGRESS_SELECTOR_ID)
                .pluginId(String.valueOf(PluginEnum.DIVIDE.getCode()))
                .pluginName(PluginEnum.DIVIDE.getName())
                .name("rolling-ing-selector")
                .enabled(true)
                .handle("[]")
                .build());
        return new EndpointsReconciler(ingressInformer, serviceInformer, discovery, repository, mock(ApiClient.class));
    }

    private void assertBothRoutable(final List<String> expectedUrls) {
        Assertions.assertEquals(expectedUrls, routableUrls(gatewaySelectorId));
        Assertions.assertEquals(expectedUrls, routableUrls(INGRESS_SELECTOR_ID));
    }

    private ShenyuMemoryConfig applyGatewayAndIngress(final HttpRouteParser parser,
                                                      final DynamicKubernetesObject route,
                                                      final EndpointsReconciler ingressReconciler,
                                                      final ShenyuCacheRepository repository) {
        ShenyuMemoryConfig config = parser.parse(route, List.of());
        IngressConfiguration routeConfig = config.getRouteConfigList().get(0);
        gatewaySelectorId = routeConfig.getSelectorData().getId();
        repository.saveOrUpdateSelectorData(routeConfig.getSelectorData(), routeConfig.getDiscoveryUpstreams());
        Assertions.assertEquals(new Result(false), ingressReconciler.reconcile(new Request(NAMESPACE, ROLLING_SVC)));
        return config;
    }

    private static List<String> routableUrls(final String selectorId) {
        List<Upstream> upstreams = UpstreamCacheManager.getInstance().findUpstreamListBySelectorId(selectorId);
        if (Objects.isNull(upstreams)) {
            return List.of();
        }
        return upstreams.stream().map(Upstream::getUrl).sorted().toList();
    }

    private static Upstream findUpstream(final String selectorId, final String url) {
        return UpstreamCacheManager.getInstance().findUpstreamListBySelectorId(selectorId).stream()
                .filter(u -> url.equals(u.getUrl()))
                .findFirst()
                .orElseThrow();
    }

    private static List<DiscoveryUpstreamData> toDiscoveryUpstreams(final List<ResolvedEndpoint> endpoints) {
        return endpoints.stream()
                .map(ep -> DiscoveryUpstreamConverter.toDiscoveryUpstream(ep, "http://", 100))
                .toList();
    }

    private static ShenyuCacheRepository newRepository(final CommonDiscoveryUpstreamDataSubscriber discoverySubscriber) {
        return new ShenyuCacheRepository(
                new CommonPluginDataSubscriber(List.of(),
                        new ShenyuConfig.SelectorMatchCache(),
                        new ShenyuConfig.RuleMatchCache()),
                discoverySubscriber,
                mock(MetaDataSubscriber.class),
                mock(MetaDataCacheSubscriber.class));
    }

    private static void cleanupSelector(final String selectorId) {
        UpstreamCacheManager.getInstance().removeByKey(selectorId);
        BaseDataCache.getInstance().removeSelectData(
                SelectorData.builder().pluginName(PluginEnum.DIVIDE.getName()).id(selectorId).build());
    }

    @SuppressWarnings("unchecked")
    private static SharedIndexInformer<V1EndpointSlice> mockSliceInformer(final Cache<V1EndpointSlice> cache,
                                                                          final boolean synced) {
        SharedIndexInformer<V1EndpointSlice> informer = mock(SharedIndexInformer.class);
        when(informer.getIndexer()).thenReturn(cache);
        when(informer.hasSynced()).thenReturn(synced);
        doAnswer(inv -> {
            cache.addIndexers(inv.getArgument(0));
            return null;
        }).when(informer).addIndexers(any());
        return informer;
    }

    private static List<V1EndpointSlice> buildIpv4Slices(final String serviceName,
                                                         final int sliceCount,
                                                         final int endpointsPerSlice,
                                                         final int port,
                                                         final int idOffset) {
        List<V1EndpointSlice> slices = new ArrayList<>(sliceCount);
        int idx = 0;
        for (int s = 0; s < sliceCount; s++) {
            List<V1Endpoint> endpoints = new ArrayList<>(endpointsPerSlice);
            for (int e = 0; e < endpointsPerSlice; e++) {
                int seq = idOffset + idx;
                String ip = "10." + ((seq >> 16) & 255) + "." + ((seq >> 8) & 255) + "." + (seq & 255);
                endpoints.add(endpoint(ip, "uid-" + seq, true, true, false));
                idx++;
            }
            slices.add(slice(serviceName + "-slice-" + s, serviceName, "IPv4", port, endpoints));
        }
        return slices;
    }

    private static List<V1EndpointSlice> buildIpv6Slices(final String serviceName,
                                                         final int sliceCount,
                                                         final int endpointsPerSlice,
                                                         final int port) {
        List<V1EndpointSlice> slices = new ArrayList<>(sliceCount);
        int idx = 0;
        for (int s = 0; s < sliceCount; s++) {
            List<V1Endpoint> endpoints = new ArrayList<>(endpointsPerSlice);
            for (int e = 0; e < endpointsPerSlice; e++) {
                String ip = String.format("fd00:0000:0000:0000::%x:%x", (idx >> 8) + 1, (idx & 255) + 1);
                endpoints.add(endpoint(ip, "uid-v6-" + idx, true, true, false));
                idx++;
            }
            slices.add(slice(serviceName + "-v6-slice-" + s, serviceName, "IPv6", port, endpoints));
        }
        return slices;
    }

    private static V1EndpointSlice slice(final String sliceName,
                                         final String serviceName,
                                         final String addressType,
                                         final int port,
                                         final List<V1Endpoint> endpoints) {
        return new V1EndpointSlice()
                .metadata(new V1ObjectMeta()
                        .namespace(NAMESPACE)
                        .name(sliceName)
                        .labels(Map.of(EndpointSliceAggregator.SERVICE_NAME_LABEL, serviceName)))
                .addressType(addressType)
                .ports(List.of(new DiscoveryV1EndpointPort().name("http").port(port).protocol("TCP")))
                .endpoints(endpoints);
    }

    private static V1Endpoint endpoint(final String ip,
                                       final String uid,
                                       final boolean ready,
                                       final boolean serving,
                                       final boolean terminating) {
        return new V1Endpoint()
                .addresses(List.of(ip))
                .targetRef(new V1ObjectReference().kind("Pod").uid(uid))
                .conditions(new V1EndpointConditions().ready(ready).serving(serving).terminating(terminating));
    }

    private static V1Service buildService(final String serviceName,
                                          final List<String> ipFamilies,
                                          final String portName,
                                          final int port,
                                          final String targetPort) {
        return new V1ServiceBuilder()
                .withNewMetadata().withNamespace(NAMESPACE).withName(serviceName).endMetadata()
                .withNewSpec()
                .withIpFamilies(ipFamilies)
                .withPorts(new V1ServicePortBuilder()
                        .withName(portName)
                        .withPort(port)
                        .withProtocol("TCP")
                        .withTargetPort(new IntOrString(targetPort))
                        .build())
                .endSpec()
                .build();
    }

    private static DynamicKubernetesObject httpRoute(final String namespace,
                                                     final String name,
                                                     final String serviceName,
                                                     final int port) {
        String json = "{\"apiVersion\":\"gateway.networking.k8s.io/v1\",\"kind\":\"HTTPRoute\","
                + "\"metadata\":{\"namespace\":\"" + namespace + "\",\"name\":\"" + name + "\"},"
                + "\"spec\":{\"rules\":[{\"matches\":[{\"path\":{\"type\":\"PathPrefix\",\"value\":\"/\"}}],"
                + "\"backendRefs\":[{\"name\":\"" + serviceName + "\",\"port\":" + port + "}]}]}}";
        return new DynamicKubernetesObject(JsonParser.parseString(json).getAsJsonObject());
    }
}
