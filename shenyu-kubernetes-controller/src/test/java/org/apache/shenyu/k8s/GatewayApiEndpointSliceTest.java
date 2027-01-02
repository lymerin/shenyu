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

package org.apache.shenyu.k8s;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.kubernetes.client.custom.IntOrString;
import io.kubernetes.client.extended.controller.reconciler.Request;
import io.kubernetes.client.extended.workqueue.RateLimitingQueue;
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
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServicePort;
import io.kubernetes.client.openapi.models.V1ServiceSpec;
import io.kubernetes.client.util.generic.dynamic.DynamicKubernetesObject;
import org.apache.shenyu.common.config.ShenyuConfig;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.enums.PluginEnum;
import org.apache.shenyu.k8s.common.IngressConfiguration;
import org.apache.shenyu.k8s.common.PublishedUpstream;
import org.apache.shenyu.k8s.common.ShenyuMemoryConfig;
import org.apache.shenyu.k8s.discovery.ServiceEndpointDiscovery;
import org.apache.shenyu.k8s.parser.HttpRouteParser;
import org.apache.shenyu.k8s.reconciler.HttpRouteEndpointSliceHandler;
import org.apache.shenyu.k8s.repository.ShenyuCacheRepository;
import org.apache.shenyu.loadbalancer.cache.UpstreamCacheManager;
import org.apache.shenyu.loadbalancer.entity.Upstream;
import org.apache.shenyu.plugin.base.cache.BaseDataCache;
import org.apache.shenyu.plugin.base.cache.CommonDiscoveryUpstreamDataSubscriber;
import org.apache.shenyu.plugin.base.cache.CommonPluginDataSubscriber;
import org.apache.shenyu.plugin.base.circuitbreaker.UpstreamCircuitBreaker;
import org.apache.shenyu.plugin.divide.handler.DividePluginDataHandler;
import org.apache.shenyu.plugin.divide.handler.DivideUpstreamDataHandler;
import org.apache.shenyu.plugin.global.subsciber.MetaDataCacheSubscriber;
import org.apache.shenyu.sync.data.api.MetaDataSubscriber;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.context.ApplicationEventPublisher;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Integration-level controller tests connecting {@link HttpRouteParser}, {@link ServiceEndpointDiscovery},
 * {@link ShenyuCacheRepository}, {@link UpstreamCacheManager}, and {@link UpstreamCircuitBreaker}.
 */
public final class GatewayApiEndpointSliceTest {

    private static final String NAMESPACE = "gw-test-ns";

    private static final String SVC_PRIMARY = "svc-primary";

    private static final String SVC_CANARY = "svc-canary";

    private static final String SERVICE_LABEL = "kubernetes.io/service-name";

    private static final String PORT_NAME = "http";

    private static final int PORT_80 = 80;

    private static final int PORT_8080 = 8080;

    private static final int PORT_8081 = 8081;

    private static final String FAIL_TARGET_URL = "127.0.0.1:1";

    private String lastSelectorId;

    @AfterEach
    public void tearDown() {
        if (Objects.nonNull(lastSelectorId)) {
            UpstreamCacheManager.getInstance().removeByKey(lastSelectorId);
            UpstreamCircuitBreaker.getInstance().resetSelector(lastSelectorId);
            lastSelectorId = null;
        }
        BaseDataCache.getInstance().removeSelectDataByPluginName(PluginEnum.DIVIDE.getName());
    }

    @Test
    public void testLastSliceAndServiceDeletedDoesNotFallBackToEndpoints() {
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        Cache<V1Endpoints> endpointsCache = new Cache<>();
        endpointsCache.add(new V1Endpoints()
                .metadata(new V1ObjectMeta().namespace(NAMESPACE).name(SVC_PRIMARY))
                .subsets(List.of(new V1EndpointSubset()
                        .ports(List.of(new CoreV1EndpointPort().name(PORT_NAME).port(PORT_8080).protocol("TCP")))
                        .addresses(List.of(new V1EndpointAddress().ip("10.0.0.9"))))));
        Cache<V1Service> serviceCache = new Cache<>();
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(endpointsCache)),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        ShenyuMemoryConfig config = parser.parse(routeWithBackend(SVC_PRIMARY, PORT_80, 1), List.of());

        Assertions.assertFalse(config.isAllBackendsResolved());
        Assertions.assertEquals("BackendNotFound", config.getUnresolvedReason());
        Assertions.assertEquals(List.of(FAIL_TARGET_URL),
                config.getRouteConfigList().get(0).getUpstreams().stream().map(PublishedUpstream::url).toList());
    }

    @Test
    public void testExcludedEndpointsDoNotDiluteAdmittedBackendWeightRatio() {
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        sliceCache.add(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(
                endpoint("10.0.0.1", true, false, "p1"),
                endpoint("10.0.0.2", true, false, "p2"),
                endpoint("10.0.0.3", false, false, "p3"),
                endpoint("10.0.0.4", false, true, "p4"))));
        sliceCache.add(slice("canary-a", SVC_CANARY, PORT_8080, List.of(
                endpoint("10.1.0.1", true, false, "c1"),
                endpoint("10.1.0.2", true, false, "c2"))));
        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(namedService(SVC_PRIMARY, "uid-p"));
        serviceCache.add(namedService(SVC_CANARY, "uid-c"));
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(new Cache<>())),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        DynamicKubernetesObject route = routeWithBackends(List.of(
                backendRef(SVC_PRIMARY, PORT_80, 1),
                backendRef(SVC_CANARY, PORT_80, 1)));
        ShenyuMemoryConfig config = parser.parse(route, List.of());

        Assertions.assertTrue(config.isAllBackendsResolved());
        List<PublishedUpstream> upstreams = config.getRouteConfigList().get(0).getUpstreams();
        int primaryAdmittedWeight = upstreams.stream()
                .filter(u -> u.url().startsWith("10.0.") && u.isAdmitted())
                .mapToInt(PublishedUpstream::weight).sum();
        int canaryAdmittedWeight = upstreams.stream()
                .filter(u -> u.url().startsWith("10.1.") && u.isAdmitted())
                .mapToInt(PublishedUpstream::weight).sum();
        Assertions.assertEquals(primaryAdmittedWeight, canaryAdmittedWeight);
        List<PublishedUpstream> excluded = upstreams.stream().filter(u -> !u.isAdmitted()).toList();
        Assertions.assertEquals(2, excluded.size());
        Assertions.assertTrue(excluded.stream().allMatch(u -> u.weight() == 0));
    }

    @Test
    public void testAllExcludedEndpointsUseFailTargetAndEmitExcludedAtZeroWeight() {
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        sliceCache.add(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(
                endpoint("10.0.0.1", false, false, "p1"),
                endpoint("10.0.0.2", false, true, "p2"))));
        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(namedService(SVC_PRIMARY, "uid-p"));
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(new Cache<>())),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        ShenyuMemoryConfig config = parser.parse(routeWithBackend(SVC_PRIMARY, PORT_80, 2), List.of());

        Assertions.assertFalse(config.isAllBackendsResolved());
        Assertions.assertEquals("BackendNotFound", config.getUnresolvedReason());
        List<PublishedUpstream> upstreams = config.getRouteConfigList().get(0).getUpstreams();
        // The fail target is the only positive-weight entry; GCD normalization reduces declared weight 2 to 1.
        Assertions.assertTrue(upstreams.stream().anyMatch(u -> FAIL_TARGET_URL.equals(u.url()) && u.weight() == 1));
        Assertions.assertTrue(upstreams.stream().anyMatch(u -> "10.0.0.1:8080".equals(u.url())
                && u.weight() == 0 && u.notReady() && !u.draining() && "p1".equals(u.instanceId())));
        Assertions.assertTrue(upstreams.stream().anyMatch(u -> "10.0.0.2:8080".equals(u.url())
                && u.weight() == 0 && u.draining() && !u.notReady() && "p2".equals(u.instanceId())));

        ShenyuMemoryConfig zeroWeightConfig = parser.parse(routeWithBackend(SVC_PRIMARY, PORT_80, 0), List.of());
        Assertions.assertTrue(zeroWeightConfig.getRouteConfigList().isEmpty());
    }

    @Test
    public void testUidChangeEvictsOldBreakerAndKeepsSiblingAndZeroWritesOnSliceSplitReorder() {
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        V1EndpointSlice initial = slice("primary-all", SVC_PRIMARY, PORT_8080, List.of(
                endpoint("10.0.0.1", true, false, "uid-old"),
                endpoint("10.0.0.2", true, false, "uid-sibling")));
        sliceCache.add(initial);
        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(namedService(SVC_PRIMARY, "uid-p"));
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(new Cache<>())),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        TestHarness harness = newHarness();
        DynamicKubernetesObject route = routeWithBackend(SVC_PRIMARY, PORT_80, 1);
        apply(harness.repository, parser.parse(route, List.of()));
        Upstream oldPod = findCached(lastSelectorId, "10.0.0.1:8080");
        final Upstream sibling = findCached(lastSelectorId, "10.0.0.2:8080");
        final String oldBreakerKey = openBreaker(lastSelectorId, oldPod);

        // Split and reorder the exact same endpoints across two slices -> zero downstream writes.
        sliceCache.delete(initial);
        sliceCache.add(slice("primary-b", SVC_PRIMARY, PORT_8080, List.of(endpoint("10.0.0.2", true, false, "uid-sibling"))));
        sliceCache.add(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(endpoint("10.0.0.1", true, false, "uid-old"))));
        Mockito.clearInvocations(harness.discoverySubscriber, harness.pluginSubscriber);
        apply(harness.repository, parser.parse(route, List.of()));
        Mockito.verify(harness.discoverySubscriber, Mockito.never()).onSubscribe(Mockito.any());
        Mockito.verify(harness.pluginSubscriber, Mockito.never()).onSelectorSubscribe(Mockito.any());

        // Replace UID on the same address and weight -> publishes, evicts old breaker, keeps sibling instance.
        sliceCache.update(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(endpoint("10.0.0.1", true, false, "uid-new"))));
        Mockito.clearInvocations(harness.discoverySubscriber, harness.pluginSubscriber);
        apply(harness.repository, parser.parse(route, List.of()));
        Mockito.verify(harness.discoverySubscriber, Mockito.times(1)).onSubscribe(Mockito.any());
        Assertions.assertFalse(UpstreamCircuitBreaker.getInstance().isBlocking(oldBreakerKey));
        Upstream newPod = findCached(lastSelectorId, "10.0.0.1:8080");
        Assertions.assertEquals("uid-new", newPod.getInstanceId());
        Assertions.assertSame(sibling, findCached(lastSelectorId, "10.0.0.2:8080"));
    }

    @Test
    public void testTransientNotReadyThenRecoveryPreservesBreakerForSameUid() {
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        sliceCache.add(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(
                endpoint("10.0.0.1", true, false, "uid-1"),
                endpoint("10.0.0.2", true, false, "uid-2"))));
        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(namedService(SVC_PRIMARY, "uid-p"));
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(new Cache<>())),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        TestHarness harness = newHarness();
        DynamicKubernetesObject route = routeWithBackend(SVC_PRIMARY, PORT_80, 1);
        apply(harness.repository, parser.parse(route, List.of()));
        final String breakerKey = openBreaker(lastSelectorId, findCached(lastSelectorId, "10.0.0.1:8080"));

        sliceCache.update(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(
                endpoint("10.0.0.1", false, false, "uid-1"),
                endpoint("10.0.0.2", true, false, "uid-2"))));
        apply(harness.repository, parser.parse(route, List.of()));
        Assertions.assertNull(findCached(lastSelectorId, "10.0.0.1:8080"));
        Assertions.assertTrue(UpstreamCircuitBreaker.getInstance().isBlocking(breakerKey),
                "notReady endpoint emitted at weight 0 must retain its breaker state");

        sliceCache.update(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(
                endpoint("10.0.0.1", true, false, "uid-1"),
                endpoint("10.0.0.2", true, false, "uid-2"))));
        apply(harness.repository, parser.parse(route, List.of()));
        Assertions.assertNotNull(findCached(lastSelectorId, "10.0.0.1:8080"));
        Assertions.assertTrue(UpstreamCircuitBreaker.getInstance().isBlocking(breakerKey));
    }

    @Test
    public void testPerSliceNamedTargetPortThroughHttpRouteParser() {
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        sliceCache.add(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(endpoint("10.0.0.1", true, false, "u1"))));
        sliceCache.add(slice("primary-b", SVC_PRIMARY, PORT_8081, List.of(endpoint("10.0.0.2", true, false, "u2"))));
        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(namedService(SVC_PRIMARY, "uid-p"));
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(new Cache<>())),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        ShenyuMemoryConfig config = parser.parse(routeWithBackend(SVC_PRIMARY, PORT_80, 1), List.of());

        Assertions.assertTrue(config.isAllBackendsResolved());
        Assertions.assertEquals(List.of("10.0.0.1:8080", "10.0.0.2:8081"),
                config.getRouteConfigList().get(0).getUpstreams().stream().map(PublishedUpstream::url).toList());
    }

    @Test
    public void testPortlessServiceHonorsExplicitPortAcrossSlices() {
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        sliceCache.add(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(endpoint("10.0.0.1", true, false, "u1"))));
        sliceCache.add(slice("primary-b", SVC_PRIMARY, 9090, List.of(endpoint("10.0.0.2", true, false, "u2"))));
        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(new V1Service().metadata(new V1ObjectMeta().namespace(NAMESPACE).name(SVC_PRIMARY).uid("uid-p")));
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(new Cache<>())),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        ShenyuMemoryConfig config = parser.parse(routeWithBackend(SVC_PRIMARY, PORT_8080, 1), List.of());

        Assertions.assertTrue(config.isAllBackendsResolved());
        Assertions.assertEquals(List.of("10.0.0.1:8080"),
                config.getRouteConfigList().get(0).getUpstreams().stream().map(PublishedUpstream::url).toList());
    }

    @Test
    public void testOmittedBackendRefPortRequiresSingleDeclaredServicePort() {
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        sliceCache.add(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(endpoint("10.0.0.1", true, false, "u1"))));
        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(new V1Service()
                .metadata(new V1ObjectMeta().namespace(NAMESPACE).name(SVC_PRIMARY).uid("uid-p"))
                .spec(new V1ServiceSpec().ports(List.of(
                        new V1ServicePort().name(PORT_NAME).protocol("TCP").port(PORT_80).targetPort(new IntOrString(PORT_8080)),
                        new V1ServicePort().name("dns").protocol("UDP").port(53).targetPort(new IntOrString(53))))));
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(new Cache<>())),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        JsonObject refWithoutPort = new JsonObject();
        refWithoutPort.addProperty("name", SVC_PRIMARY);
        ShenyuMemoryConfig config = parser.parse(routeWithBackends(List.of(refWithoutPort)), List.of());

        Assertions.assertFalse(config.isAllBackendsResolved());
        Assertions.assertEquals("BackendNotFound", config.getUnresolvedReason());
    }

    @Test
    public void testPortlessServiceRejectsMismatchedExplicitBackendPort() {
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        sliceCache.add(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(endpoint("10.0.0.1", true, false, "u1"))));
        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(new V1Service().metadata(new V1ObjectMeta().namespace(NAMESPACE).name(SVC_PRIMARY).uid("uid-p")));
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(new Cache<>())),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        ShenyuMemoryConfig config = parser.parse(routeWithBackend(SVC_PRIMARY, PORT_80, 1), List.of());

        Assertions.assertFalse(config.isAllBackendsResolved());
        Assertions.assertEquals("BackendNotFound", config.getUnresolvedReason());
    }

    @Test
    public void testPortlessServiceResolvesPortlessSliceWithExplicitPort() {
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        V1EndpointSlice portlessSlice = new V1EndpointSlice()
                .metadata(new V1ObjectMeta().namespace(NAMESPACE).name("primary-portless")
                        .labels(Map.of(SERVICE_LABEL, SVC_PRIMARY)))
                .addressType("IPv4")
                .ports(List.of())
                .endpoints(List.of(endpoint("10.0.0.1", true, false, "u1")));
        sliceCache.add(portlessSlice);
        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(new V1Service().metadata(new V1ObjectMeta().namespace(NAMESPACE).name(SVC_PRIMARY).uid("uid-p")));
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(new Cache<>())),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        ShenyuMemoryConfig config = parser.parse(routeWithBackend(SVC_PRIMARY, PORT_80, 1), List.of());

        Assertions.assertTrue(config.isAllBackendsResolved());
        Assertions.assertEquals(List.of("10.0.0.1:80"),
                config.getRouteConfigList().get(0).getUpstreams().stream().map(PublishedUpstream::url).toList());
    }

    @Test
    public void testNegativeAndNonNumericBackendWeightsDoNotReceiveTrafficOrThrow() {
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        sliceCache.add(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(endpoint("10.0.0.1", true, false, "p1"))));
        sliceCache.add(slice("canary-a", SVC_CANARY, PORT_8080, List.of(endpoint("10.1.0.1", true, false, "c1"))));
        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(namedService(SVC_PRIMARY, "uid-p"));
        serviceCache.add(namedService(SVC_CANARY, "uid-c"));
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(new Cache<>())),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        JsonObject invalidWeight = new JsonObject();
        invalidWeight.addProperty("name", SVC_CANARY);
        invalidWeight.addProperty("port", PORT_80);
        invalidWeight.addProperty("weight", "invalid");
        ShenyuMemoryConfig config = parser.parse(routeWithBackends(List.of(
                backendRef(SVC_PRIMARY, PORT_80, 1),
                backendRef(SVC_CANARY, PORT_80, -5),
                invalidWeight)), List.of());

        Assertions.assertTrue(config.isAllBackendsResolved());
        List<PublishedUpstream> upstreams = config.getRouteConfigList().get(0).getUpstreams();
        Assertions.assertEquals(List.of("10.0.0.1:8080"),
                upstreams.stream().map(PublishedUpstream::url).toList());
    }

    @Test
    public void testWhitespacePortNamesNormalizeConsistently() {
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        sliceCache.add(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(endpoint("10.0.0.1", true, false, "p1"))));
        V1EndpointSlice blankPortSlice = new V1EndpointSlice()
                .metadata(new V1ObjectMeta().namespace(NAMESPACE).name("canary-a")
                        .labels(Map.of(SERVICE_LABEL, SVC_CANARY)))
                .addressType("IPv4")
                .ports(List.of(new DiscoveryV1EndpointPort().port(PORT_8081).protocol("TCP")))
                .endpoints(List.of(endpoint("10.1.0.1", true, false, "c1")));
        sliceCache.add(blankPortSlice);
        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(new V1Service()
                .metadata(new V1ObjectMeta().namespace(NAMESPACE).name(SVC_PRIMARY).uid("uid-p"))
                .spec(new V1ServiceSpec().ports(List.of(
                        new V1ServicePort().name(" " + PORT_NAME + " ").protocol("TCP")
                                .port(PORT_80).targetPort(new IntOrString("web"))))));
        serviceCache.add(new V1Service()
                .metadata(new V1ObjectMeta().namespace(NAMESPACE).name(SVC_CANARY).uid("uid-c"))
                .spec(new V1ServiceSpec().ports(List.of(
                        new V1ServicePort().name("   ").protocol("TCP")
                                .port(PORT_80).targetPort(new IntOrString(PORT_8081))))));
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(new Cache<>())),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        ShenyuMemoryConfig config = parser.parse(routeWithBackends(List.of(
                backendRef(SVC_PRIMARY, PORT_80, 1),
                backendRef(SVC_CANARY, PORT_80, 1))), List.of());

        Assertions.assertTrue(config.isAllBackendsResolved());
        Assertions.assertEquals(List.of("10.0.0.1:8080", "10.1.0.1:8081"),
                config.getRouteConfigList().get(0).getUpstreams().stream().map(PublishedUpstream::url).toList());
    }

    @Test
    public void testMalformedExplicitPortRejectedAndInvalidWeightsSaturate() {
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        sliceCache.add(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(endpoint("10.0.0.1", true, false, "p1"))));
        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(namedService(SVC_PRIMARY, "uid-p"));
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(new Cache<>())),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        for (Object badPort : List.of("bad", 80.5, 65536)) {
            JsonObject ref = new JsonObject();
            ref.addProperty("name", SVC_PRIMARY);
            if (badPort instanceof String text) {
                ref.addProperty("port", text);
            } else {
                ref.addProperty("port", (Number) badPort);
            }
            ShenyuMemoryConfig config = parser.parse(routeWithBackends(List.of(ref)), List.of());
            Assertions.assertFalse(config.isAllBackendsResolved());
            Assertions.assertEquals("BackendNotFound", config.getUnresolvedReason());
        }

        JsonObject missingA = backendRef("missing-a", PORT_80, Integer.MAX_VALUE);
        JsonObject missingB = backendRef("missing-b", PORT_80, Integer.MAX_VALUE);
        ShenyuMemoryConfig overflowConfig = parser.parse(routeWithBackends(List.of(missingA, missingB)), List.of());
        Assertions.assertFalse(overflowConfig.isAllBackendsResolved());
        Assertions.assertEquals(List.of(FAIL_TARGET_URL),
                overflowConfig.getRouteConfigList().get(0).getUpstreams().stream().map(PublishedUpstream::url).toList());

        JsonObject hugeExponent = JsonParser.parseString(
                "{\"name\":\"svc-primary\",\"port\":1E500000000,\"weight\":1E500000000}").getAsJsonObject();
        ShenyuMemoryConfig hugeConfig = parser.parse(routeWithBackends(List.of(hugeExponent)), List.of());
        Assertions.assertFalse(hugeConfig.isAllBackendsResolved());
        Assertions.assertEquals("BackendNotFound", hugeConfig.getUnresolvedReason());

        sliceCache.add(slice("canary-a", SVC_CANARY, PORT_8080, List.of(endpoint("10.1.0.1", true, false, "c1"))));
        serviceCache.add(namedService(SVC_CANARY, "uid-c"));
        for (String rawWeight : List.of("1E500000000", "100E2147483647")) {
            JsonObject saturatedWeight = JsonParser.parseString(
                    "{\"name\":\"svc-primary\",\"port\":80,\"weight\":" + rawWeight + "}").getAsJsonObject();
            ShenyuMemoryConfig saturatedConfig = parser.parse(
                    routeWithBackends(List.of(saturatedWeight, backendRef(SVC_CANARY, PORT_80, 1))), List.of());
            Assertions.assertTrue(saturatedConfig.isAllBackendsResolved());
            List<PublishedUpstream> upstreams = saturatedConfig.getRouteConfigList().get(0).getUpstreams();
            Assertions.assertEquals(List.of("10.0.0.1:8080", "10.1.0.1:8080"),
                    upstreams.stream().map(PublishedUpstream::url).toList());
            Assertions.assertEquals(List.of(Integer.MAX_VALUE, 1),
                    upstreams.stream().map(PublishedUpstream::weight).toList());
        }

        JsonObject zeroExponentWeight = JsonParser.parseString(
                "{\"name\":\"svc-primary\",\"port\":80,\"weight\":0E500000000}").getAsJsonObject();
        ShenyuMemoryConfig zeroExponentConfig = parser.parse(
                routeWithBackends(List.of(zeroExponentWeight, backendRef(SVC_CANARY, PORT_80, 1))), List.of());
        Assertions.assertTrue(zeroExponentConfig.isAllBackendsResolved());
        Assertions.assertEquals(List.of("10.1.0.1:8080"),
                zeroExponentConfig.getRouteConfigList().get(0).getUpstreams().stream().map(PublishedUpstream::url).toList());
    }

    @Test
    public void testAllExcludedEndpointsPublishFailTargetToDataPlaneAndPreserveBreakerOnRecovery() {
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        sliceCache.add(slice("primary-a", SVC_PRIMARY, PORT_8080,
                List.of(endpoint("10.0.0.1", true, false, "uid-1"))));
        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(namedService(SVC_PRIMARY, "uid-p"));
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(new Cache<>())),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        TestHarness harness = newHarness();
        DynamicKubernetesObject route = routeWithBackend(SVC_PRIMARY, PORT_80, 1);
        apply(harness.repository, parser.parse(route, List.of()));
        final String breakerKey = openBreaker(lastSelectorId, findCached(lastSelectorId, "10.0.0.1:8080"));

        // Transition all endpoints to excluded states: only fail-target remains routable while breaker stays open.
        sliceCache.update(slice("primary-a", SVC_PRIMARY, PORT_8080, List.of(
                endpoint("10.0.0.1", false, false, "uid-1"),
                endpoint("10.0.0.2", false, true, "uid-2"))));
        apply(harness.repository, parser.parse(route, List.of()));
        List<Upstream> activeWhenExcluded = UpstreamCacheManager.getInstance().findUpstreamListBySelectorId(lastSelectorId);
        Assertions.assertEquals(List.of(FAIL_TARGET_URL), activeWhenExcluded.stream().map(Upstream::getUrl).toList());
        Assertions.assertTrue(UpstreamCircuitBreaker.getInstance().isBlocking(breakerKey));

        // Restore uid-1 to ready: fail-target is cleared and the existing breaker state survives.
        sliceCache.update(slice("primary-a", SVC_PRIMARY, PORT_8080,
                List.of(endpoint("10.0.0.1", true, false, "uid-1"))));
        apply(harness.repository, parser.parse(route, List.of()));
        List<Upstream> activeWhenRestored = UpstreamCacheManager.getInstance().findUpstreamListBySelectorId(lastSelectorId);
        Assertions.assertEquals(List.of("10.0.0.1:8080"), activeWhenRestored.stream().map(Upstream::getUrl).toList());
        Assertions.assertTrue(UpstreamCircuitBreaker.getInstance().isBlocking(breakerKey));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLateEndpointSliceSupersedesEndpointsFallbackAndRelabelMigratesIndex() {
        Cache<V1Endpoints> endpointsCache = new Cache<>();
        endpointsCache.add(new V1Endpoints()
                .metadata(new V1ObjectMeta().namespace(NAMESPACE).name(SVC_PRIMARY))
                .subsets(List.of(new V1EndpointSubset()
                        .ports(List.of(new CoreV1EndpointPort().name(PORT_NAME).port(PORT_8080).protocol("TCP")))
                        .addresses(List.of(new V1EndpointAddress().ip("10.0.0.9"))))));
        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(namedService(SVC_PRIMARY, "uid-p"));
        serviceCache.add(namedService(SVC_CANARY, "uid-c"));
        Cache<V1EndpointSlice> sliceCache = newSliceCache();
        HttpRouteParser parser = new HttpRouteParser(
                new ServiceEndpointDiscovery(sliceCache, new Lister<>(endpointsCache)),
                new Lister<>(serviceCache), new Lister<>(new Cache<>()));

        TestHarness harness = newHarness();
        DynamicKubernetesObject route = routeWithBackend(SVC_PRIMARY, PORT_80, 1);
        apply(harness.repository, parser.parse(route, List.of()));
        Assertions.assertNotNull(findCached(lastSelectorId, "10.0.0.9:8080"));

        // Late EndpointSlice arrives and overrides the legacy Endpoints fallback.
        V1EndpointSlice primarySlice = slice("shared-slice", SVC_PRIMARY, PORT_8080,
                List.of(endpoint("10.0.0.1", true, false, "p1")));
        sliceCache.add(primarySlice);
        apply(harness.repository, parser.parse(route, List.of()));
        Assertions.assertNull(findCached(lastSelectorId, "10.0.0.9:8080"));
        Assertions.assertNotNull(findCached(lastSelectorId, "10.0.0.1:8080"));

        // Relabel slice from primary to canary: both Service routes are enqueued and the index migrates.
        Cache<DynamicKubernetesObject> routeCache = new Cache<>();
        DynamicKubernetesObject canaryRoute = routeWithBackends(List.of(backendRef(SVC_CANARY, PORT_80, 1)));
        canaryRoute.getMetadata().setName("canary-route");
        routeCache.add(route);
        routeCache.add(canaryRoute);
        SharedIndexInformer<DynamicKubernetesObject> routeInformer = Mockito.mock(SharedIndexInformer.class);
        Mockito.when(routeInformer.getIndexer()).thenReturn(routeCache);
        Mockito.doAnswer(invocation -> {
            routeCache.addIndexers(invocation.getArgument(0));
            return null;
        }).when(routeInformer).addIndexers(Mockito.any());
        RateLimitingQueue<Request> queue = Mockito.mock(RateLimitingQueue.class);
        HttpRouteEndpointSliceHandler handler = new HttpRouteEndpointSliceHandler(routeInformer, queue);

        V1EndpointSlice canarySlice = slice("shared-slice", SVC_CANARY, PORT_8080,
                List.of(endpoint("10.0.0.1", true, false, "p1")));
        sliceCache.update(canarySlice);
        handler.onUpdate(primarySlice, canarySlice);

        Mockito.verify(queue).add(new Request(NAMESPACE, "test-route"));
        Mockito.verify(queue).add(new Request(NAMESPACE, "canary-route"));
        Assertions.assertTrue(sliceCache.byIndex(ServiceEndpointDiscovery.SERVICE_NAME_INDEX,
                NAMESPACE + "/" + SVC_PRIMARY).isEmpty());
        Assertions.assertEquals(1, sliceCache.byIndex(ServiceEndpointDiscovery.SERVICE_NAME_INDEX,
                NAMESPACE + "/" + SVC_CANARY).size());
    }

    private void apply(final ShenyuCacheRepository repository, final ShenyuMemoryConfig config) {
        IngressConfiguration routeConfig = config.getRouteConfigList().get(0);
        SelectorData selector = routeConfig.getSelectorData();
        lastSelectorId = selector.getId();
        repository.saveOrUpdateSelectorData(selector, routeConfig.getUpstreams());
    }

    private static Cache<V1EndpointSlice> newSliceCache() {
        Cache<V1EndpointSlice> cache = new Cache<>();
        cache.addIndexers(Map.of(ServiceEndpointDiscovery.SERVICE_NAME_INDEX,
                ServiceEndpointDiscovery::indexEndpointSliceByService));
        return cache;
    }

    private static V1Service namedService(final String name, final String uid) {
        return new V1Service()
                .metadata(new V1ObjectMeta().namespace(NAMESPACE).name(name).uid(uid))
                .spec(new V1ServiceSpec().ports(List.of(
                        new V1ServicePort().name(PORT_NAME).protocol("TCP").port(PORT_80).targetPort(new IntOrString("web")))));
    }

    private static V1Endpoint endpoint(final String ip, final boolean ready, final boolean terminating, final String uid) {
        return new V1Endpoint()
                .addresses(List.of(ip))
                .conditions(new V1EndpointConditions().ready(ready).terminating(terminating))
                .targetRef(new V1ObjectReference().kind("Pod").uid(uid));
    }

    private static V1EndpointSlice slice(final String name, final String serviceName, final int port,
                                         final List<V1Endpoint> endpoints) {
        return new V1EndpointSlice()
                .metadata(new V1ObjectMeta().namespace(NAMESPACE).name(name).labels(Map.of(SERVICE_LABEL, serviceName)))
                .addressType("IPv4")
                .ports(List.of(new DiscoveryV1EndpointPort().name(PORT_NAME).port(port).protocol("TCP")))
                .endpoints(endpoints);
    }

    private static DynamicKubernetesObject routeWithBackend(final String serviceName, final int port, final int weight) {
        return routeWithBackends(List.of(backendRef(serviceName, port, weight)));
    }

    private static JsonObject backendRef(final String serviceName, final int port, final int weight) {
        JsonObject ref = new JsonObject();
        ref.addProperty("name", serviceName);
        ref.addProperty("port", port);
        ref.addProperty("weight", weight);
        return ref;
    }

    private static DynamicKubernetesObject routeWithBackends(final List<JsonObject> refs) {
        JsonArray backendRefs = new JsonArray();
        refs.forEach(backendRefs::add);
        JsonObject path = new JsonObject();
        path.addProperty("type", "PathPrefix");
        path.addProperty("value", "/api");
        JsonObject match = new JsonObject();
        match.add("path", path);
        JsonArray matches = new JsonArray();
        matches.add(match);
        JsonObject rule = new JsonObject();
        rule.add("backendRefs", backendRefs);
        rule.add("matches", matches);
        JsonArray rules = new JsonArray();
        rules.add(rule);
        JsonObject spec = new JsonObject();
        spec.add("rules", rules);
        JsonObject metadata = new JsonObject();
        metadata.addProperty("namespace", NAMESPACE);
        metadata.addProperty("name", "test-route");
        JsonObject raw = new JsonObject();
        raw.addProperty("apiVersion", "gateway.networking.k8s.io/v1");
        raw.addProperty("kind", "HTTPRoute");
        raw.add("metadata", metadata);
        raw.add("spec", spec);
        return new DynamicKubernetesObject(raw);
    }

    private static Upstream findCached(final String selectorId, final String url) {
        List<Upstream> upstreams = UpstreamCacheManager.getInstance().findUpstreamListBySelectorId(selectorId);
        if (Objects.isNull(upstreams)) {
            return null;
        }
        return upstreams.stream().filter(u -> url.equals(u.getUrl())).findFirst().orElse(null);
    }

    private static String openBreaker(final String selectorId, final Upstream upstream) {
        String key = UpstreamCircuitBreaker.buildKey(selectorId, upstream);
        for (int i = 0; i < UpstreamCircuitBreaker.DEFAULT_FAILURE_THRESHOLD; i++) {
            UpstreamCircuitBreaker.getInstance().recordFailure(key);
        }
        Assertions.assertTrue(UpstreamCircuitBreaker.getInstance().isBlocking(key));
        return key;
    }

    private static TestHarness newHarness() {
        CommonPluginDataSubscriber pluginSubscriber = Mockito.spy(new CommonPluginDataSubscriber(
                List.of(new DividePluginDataHandler()),
                Mockito.mock(ApplicationEventPublisher.class),
                new ShenyuConfig.SelectorMatchCache(), new ShenyuConfig.RuleMatchCache()));
        CommonDiscoveryUpstreamDataSubscriber discoverySubscriber = Mockito.spy(
                new CommonDiscoveryUpstreamDataSubscriber(List.of(new DivideUpstreamDataHandler())));
        ShenyuCacheRepository repository = new ShenyuCacheRepository(pluginSubscriber, discoverySubscriber,
                Mockito.mock(MetaDataSubscriber.class), Mockito.mock(MetaDataCacheSubscriber.class));
        return new TestHarness(repository, pluginSubscriber, discoverySubscriber);
    }

    private record TestHarness(ShenyuCacheRepository repository,
                               CommonPluginDataSubscriber pluginSubscriber,
                               CommonDiscoveryUpstreamDataSubscriber discoverySubscriber) {
    }
}
