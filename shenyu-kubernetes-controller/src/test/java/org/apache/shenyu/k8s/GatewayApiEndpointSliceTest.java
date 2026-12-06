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

import com.google.gson.JsonParser;
import io.kubernetes.client.custom.IntOrString;
import io.kubernetes.client.extended.controller.reconciler.Request;
import io.kubernetes.client.extended.workqueue.RateLimitingQueue;
import io.kubernetes.client.informer.SharedIndexInformer;
import io.kubernetes.client.informer.cache.Cache;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.openapi.models.DiscoveryV1EndpointPort;
import io.kubernetes.client.openapi.models.V1Endpoint;
import io.kubernetes.client.openapi.models.V1EndpointConditions;
import io.kubernetes.client.openapi.models.V1EndpointSlice;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1ObjectReference;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServiceBuilder;
import io.kubernetes.client.openapi.models.V1ServicePortBuilder;
import io.kubernetes.client.util.generic.dynamic.DynamicKubernetesObject;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.dto.convert.selector.DivideUpstream;
import org.apache.shenyu.common.enums.PluginEnum;
import org.apache.shenyu.common.utils.GsonUtils;
import org.apache.shenyu.k8s.common.IngressConfiguration;
import org.apache.shenyu.k8s.common.ShenyuMemoryConfig;
import org.apache.shenyu.k8s.discovery.DiscoveryUpstreamConverter;
import org.apache.shenyu.k8s.discovery.EndpointAddressFamily;
import org.apache.shenyu.k8s.discovery.EndpointSliceAggregator;
import org.apache.shenyu.k8s.discovery.EndpointSliceDiscovery;
import org.apache.shenyu.k8s.discovery.KubernetesDiscoveryMode;
import org.apache.shenyu.k8s.discovery.KubernetesDiscoverySupport;
import org.apache.shenyu.k8s.discovery.ResolvedEndpoint;
import org.apache.shenyu.k8s.parser.HttpRouteParser;
import org.apache.shenyu.k8s.reconciler.HttpRouteEndpointSliceHandler;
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

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Verifies EndpointSlice discovery mode probing, Gateway API HTTPRoute EndpointSlice parsing
 * and event routing, draining/notReady admission conversion, and Pod UID reuse isolation across
 * {@link ShenyuCacheRepository} and {@link UpstreamCircuitBreaker}.
 */
public final class GatewayApiEndpointSliceTest {

    private static final String TEST_SELECTOR_ID = "k8s-gwapi-es-lifecycle-selector";

    @AfterEach
    public void tearDown() {
        UpstreamCacheManager.getInstance().removeByKey(TEST_SELECTOR_ID);
        BaseDataCache.getInstance().removeSelectData(
                SelectorData.builder().pluginName(PluginEnum.DIVIDE.getName()).id(TEST_SELECTOR_ID).build());
    }

    @Test
    public void testDiscoveryModeResolutionAndFallback() {
        Assertions.assertEquals(KubernetesDiscoveryMode.AUTO, KubernetesDiscoveryMode.parse(null));
        Assertions.assertEquals(KubernetesDiscoveryMode.ENDPOINTSLICE, KubernetesDiscoveryMode.parse("endpoint-slice"));
        Assertions.assertEquals(KubernetesDiscoveryMode.ENDPOINTS, KubernetesDiscoveryMode.parse("endpoints"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> KubernetesDiscoveryMode.parse("invalid"));

        KubernetesDiscoverySupport.ProbeRetryPolicy fastPolicy =
                new KubernetesDiscoverySupport.ProbeRetryPolicy(4, 0L, millis -> { });

        Assertions.assertEquals(KubernetesDiscoveryMode.ENDPOINTSLICE,
                KubernetesDiscoverySupport.resolveMode(KubernetesDiscoveryMode.AUTO, () -> { }));

        AtomicInteger forbiddenCalls = new AtomicInteger();
        Assertions.assertEquals(KubernetesDiscoveryMode.ENDPOINTS,
                KubernetesDiscoverySupport.resolveMode(KubernetesDiscoveryMode.AUTO, () -> {
                    forbiddenCalls.incrementAndGet();
                    throw new ApiException(403, "Forbidden");
                }, fastPolicy));
        Assertions.assertEquals(1, forbiddenCalls.get());

        AtomicInteger notFoundCalls = new AtomicInteger();
        Assertions.assertEquals(KubernetesDiscoveryMode.ENDPOINTS,
                KubernetesDiscoverySupport.resolveMode(KubernetesDiscoveryMode.AUTO, () -> {
                    notFoundCalls.incrementAndGet();
                    throw new ApiException(404, "Not Found");
                }, fastPolicy));
        Assertions.assertEquals(1, notFoundCalls.get());

        // AUTO retries transient failures and succeeds once the API server recovers.
        AtomicInteger flakyCalls = new AtomicInteger();
        Assertions.assertEquals(KubernetesDiscoveryMode.ENDPOINTSLICE,
                KubernetesDiscoverySupport.resolveMode(KubernetesDiscoveryMode.AUTO, () -> {
                    if (flakyCalls.incrementAndGet() < 3) {
                        throw new ApiException(503, "Service Unavailable");
                    }
                }, fastPolicy));
        Assertions.assertEquals(3, flakyCalls.get());

        // AUTO falls back to legacy Endpoints rather than aborting startup if transient failures persist.
        for (ApiException transientFailure : List.of(
                new ApiException(503, "Service Unavailable"),
                new ApiException(429, "Too Many Requests"),
                new ApiException(401, "Unauthorized"),
                new ApiException(new RuntimeException("connection timed out")))) {
            AtomicInteger attempts = new AtomicInteger();
            Assertions.assertEquals(KubernetesDiscoveryMode.ENDPOINTS,
                    KubernetesDiscoverySupport.resolveMode(KubernetesDiscoveryMode.AUTO, () -> {
                        attempts.incrementAndGet();
                        throw transientFailure;
                    }, fastPolicy));
            Assertions.assertEquals(4, attempts.get());
        }

        AtomicInteger explicitNotFoundCalls = new AtomicInteger();
        Assertions.assertThrows(IllegalStateException.class,
                () -> KubernetesDiscoverySupport.resolveMode(KubernetesDiscoveryMode.ENDPOINTSLICE, () -> {
                    explicitNotFoundCalls.incrementAndGet();
                    throw new ApiException(404, "Not Found");
                }, fastPolicy));
        Assertions.assertEquals(1, explicitNotFoundCalls.get());

        AtomicInteger explicitTransientCalls = new AtomicInteger();
        Assertions.assertThrows(IllegalStateException.class,
                () -> KubernetesDiscoverySupport.resolveMode(KubernetesDiscoveryMode.ENDPOINTSLICE, () -> {
                    explicitTransientCalls.incrementAndGet();
                    throw new ApiException(503, "Service Unavailable");
                }, fastPolicy));
        Assertions.assertEquals(4, explicitTransientCalls.get());

        AtomicInteger probeCalls = new AtomicInteger();
        Assertions.assertEquals(KubernetesDiscoveryMode.ENDPOINTS,
                KubernetesDiscoverySupport.resolveMode(KubernetesDiscoveryMode.ENDPOINTS, probeCalls::incrementAndGet));
        Assertions.assertEquals(0, probeCalls.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testHttpRouteParserEndpointSliceNamedPortDrainingAndFailTarget() {
        Cache<V1EndpointSlice> sliceCache = new Cache<>();
        SharedIndexInformer<V1EndpointSlice> sliceInformer = mockSliceInformer(sliceCache, true);
        final EndpointSliceDiscovery discovery = new EndpointSliceDiscovery(sliceInformer);

        V1EndpointSlice sliceA = slice("ns", "svc-a", "demo", "IPv4",
                List.of(new DiscoveryV1EndpointPort().name("http").port(8080).protocol("TCP")),
                List.of(endpoint("10.0.0.1", "uid-1", true, true, false),
                        endpoint("10.0.0.2", "uid-2", false, true, true)));
        V1EndpointSlice sliceB = slice("ns", "svc-b", "demo", "IPv4",
                List.of(new DiscoveryV1EndpointPort().name("http").port(9090).protocol("TCP")),
                List.of(endpoint("10.0.0.3", "uid-3", true, true, false)));
        sliceCache.add(sliceA);
        sliceCache.add(sliceB);

        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(new V1ServiceBuilder()
                .withNewMetadata().withNamespace("ns").withName("demo").endMetadata()
                .withNewSpec()
                .addToPorts(new V1ServicePortBuilder().withName("http").withPort(80).withTargetPort(new IntOrString("web")).build())
                .endSpec().build());

        HttpRouteParser parser = new HttpRouteParser(discovery, new Lister<>(serviceCache), new Lister<>(new Cache<>()));
        DynamicKubernetesObject route = httpRoute("ns", "r1", "demo", 80);

        ShenyuMemoryConfig config = parser.parse(route, List.of());
        Assertions.assertTrue(config.isAllBackendsResolved());
        IngressConfiguration ic = config.getRouteConfigList().get(0);
        List<DivideUpstream> routable = GsonUtils.getInstance().fromList(ic.getSelectorData().getHandle(), DivideUpstream.class);
        Assertions.assertEquals(List.of("10.0.0.1:8080", "10.0.0.3:9090"),
                routable.stream().map(DivideUpstream::getUpstreamUrl).toList());
        Assertions.assertNotNull(ic.getDiscoveryUpstreams());
        Assertions.assertEquals(3, ic.getDiscoveryUpstreams().size());
        Assertions.assertTrue(ic.getDiscoveryUpstreams().stream().anyMatch(d ->
                "10.0.0.2:8080".equals(d.getUrl()) && d.getProps().contains("\"draining\":\"true\"")
                        && d.getProps().contains("\"instanceId\":\"uid-2\"")));

        // All endpoints terminating -> unresolved BackendNotFound with fail-target AND draining entry preserved.
        sliceCache.delete(sliceB);
        sliceCache.update(slice("ns", "svc-a", "demo", "IPv4",
                List.of(new DiscoveryV1EndpointPort().name("http").port(8080).protocol("TCP")),
                List.of(endpoint("10.0.0.2", "uid-2", false, true, true))));
        ShenyuMemoryConfig drainingOnly = parser.parse(route, List.of());
        Assertions.assertFalse(drainingOnly.isAllBackendsResolved());
        IngressConfiguration drainingConfig = drainingOnly.getRouteConfigList().get(0);
        List<DivideUpstream> failTarget = GsonUtils.getInstance().fromList(drainingConfig.getSelectorData().getHandle(), DivideUpstream.class);
        Assertions.assertEquals(List.of("127.0.0.1:1"), failTarget.stream().map(DivideUpstream::getUpstreamUrl).toList());
        Assertions.assertTrue(drainingConfig.getDiscoveryUpstreams().stream().anyMatch(d ->
                "10.0.0.2:8080".equals(d.getUrl()) && d.getProps().contains("\"draining\":\"true\"")));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testHttpRouteEndpointSliceHandlerTracksLabelReassignment() {
        Cache<DynamicKubernetesObject> routeCache = new Cache<>();
        SharedIndexInformer<DynamicKubernetesObject> routeInformer = mock(SharedIndexInformer.class);
        when(routeInformer.getIndexer()).thenReturn(routeCache);
        doAnswer(inv -> {
            routeCache.addIndexers(inv.getArgument(0));
            return null;
        }).when(routeInformer).addIndexers(any());
        RateLimitingQueue<Request> queue = mock(RateLimitingQueue.class);

        HttpRouteEndpointSliceHandler handler = new HttpRouteEndpointSliceHandler(routeInformer, queue);
        routeCache.add(httpRoute("ns", "route-old", "svc-old", 80));
        routeCache.add(httpRoute("ns", "route-new", "svc-new", 80));

        V1EndpointSlice initial = slice("ns", "slice-1", "svc-old", "IPv4", List.of(), List.of());
        V1EndpointSlice reassigned = slice("ns", "slice-1", "svc-new", "IPv4", List.of(), List.of());
        handler.onAdd(initial);
        handler.onUpdate(initial, reassigned);

        verify(queue, times(2)).add(new Request("ns", "route-old"));
        verify(queue, times(1)).add(new Request("ns", "route-new"));
    }

    @Test
    public void testRepositoryNoOpOnUnchangedDrainingAndIsolatesReusedIpBreaker() {
        CommonDiscoveryUpstreamDataSubscriber discoverySubscriber = spy(
                new CommonDiscoveryUpstreamDataSubscriber(List.of(new DivideUpstreamDataHandler())));
        CommonPluginDataSubscriber pluginSubscriber = mock(CommonPluginDataSubscriber.class);
        ShenyuCacheRepository repo = new ShenyuCacheRepository(
                pluginSubscriber, discoverySubscriber, mock(MetaDataSubscriber.class), mock(MetaDataCacheSubscriber.class));

        ResolvedEndpoint podA = new ResolvedEndpoint("10.0.0.1", EndpointAddressFamily.IPV4, 8080, "http", "TCP",
                true, true, false, true, "uid-old");
        ResolvedEndpoint podB = new ResolvedEndpoint("10.0.0.2", EndpointAddressFamily.IPV4, 8080, "http", "TCP",
                false, true, true, false, "uid-draining");
        SelectorData selector = SelectorData.builder()
                .id(TEST_SELECTOR_ID)
                .name("lifecycle-sel")
                .pluginName(PluginEnum.DIVIDE.getName())
                .handle("[{\"upstreamUrl\":\"10.0.0.1:8080\",\"protocol\":\"http://\",\"weight\":100,\"status\":true,\"timestamp\":0}]")
                .build();
        List<DiscoveryUpstreamData> firstPayload = List.of(
                DiscoveryUpstreamConverter.toDiscoveryUpstream(podA, "http://", 100),
                DiscoveryUpstreamConverter.toDiscoveryUpstream(podB, "http://", 100));

        BaseDataCache.getInstance().cacheSelectData(selector);
        repo.saveOrUpdateSelectorData(selector, firstPayload);
        repo.saveOrUpdateSelectorData(selector, firstPayload);
        verify(discoverySubscriber, times(1)).onSubscribe(any());

        UpstreamCircuitBreaker breaker = UpstreamCircuitBreaker.create(1, 60_000L);
        Upstream cachedPodA = UpstreamCacheManager.getInstance().findUpstreamListBySelectorId(TEST_SELECTOR_ID).get(0);
        String oldBreakerKey = UpstreamCircuitBreaker.buildKey(TEST_SELECTOR_ID, cachedPodA);
        breaker.recordFailure(oldBreakerKey);
        Assertions.assertFalse(breaker.isRequestAllowed(oldBreakerKey));

        ResolvedEndpoint podC = new ResolvedEndpoint("10.0.0.1", EndpointAddressFamily.IPV4, 8080, "http", "TCP",
                true, true, false, true, "uid-new");
        repo.saveOrUpdateSelectorData(selector, List.of(
                DiscoveryUpstreamConverter.toDiscoveryUpstream(podC, "http://", 100)));
        List<Upstream> afterReuse = UpstreamCacheManager.getInstance().findUpstreamListBySelectorId(TEST_SELECTOR_ID);
        Assertions.assertEquals(1, afterReuse.size());
        Assertions.assertEquals("uid-new", afterReuse.get(0).getInstanceId());
        String newBreakerKey = UpstreamCircuitBreaker.buildKey(TEST_SELECTOR_ID, afterReuse.get(0));
        Assertions.assertNotEquals(oldBreakerKey, newBreakerKey);
        Assertions.assertTrue(breaker.isRequestAllowed(newBreakerKey));
        breaker.recordFailure(oldBreakerKey);
        Assertions.assertTrue(breaker.isRequestAllowed(newBreakerKey));
    }

    @Test
    public void testTerminatingNonServingEndpointMarkedNotReady() {
        ResolvedEndpoint terminatingNonServing = new ResolvedEndpoint(
                "10.0.0.9", EndpointAddressFamily.IPV4, 8080, "http", "TCP",
                false, false, true, false, "uid-term");
        Assertions.assertTrue(DiscoveryUpstreamConverter.hasLifecycleMetadata(List.of(terminatingNonServing)));
        DiscoveryUpstreamData converted = DiscoveryUpstreamConverter.toDiscoveryUpstream(
                terminatingNonServing, "http://", 100);
        Assertions.assertTrue(converted.getProps().contains("\"notReady\":\"true\""));
        Assertions.assertFalse(converted.getProps().contains("\"draining\":\"true\""));
    }

    @SuppressWarnings("unchecked")
    private SharedIndexInformer<V1EndpointSlice> mockSliceInformer(final Cache<V1EndpointSlice> cache, final boolean synced) {
        SharedIndexInformer<V1EndpointSlice> informer = mock(SharedIndexInformer.class);
        when(informer.getIndexer()).thenReturn(cache);
        when(informer.hasSynced()).thenReturn(synced);
        doAnswer(inv -> {
            cache.addIndexers(inv.getArgument(0));
            return null;
        }).when(informer).addIndexers(any());
        return informer;
    }

    private V1EndpointSlice slice(final String namespace, final String name, final String serviceName,
                                  final String addressType, final List<DiscoveryV1EndpointPort> ports,
                                  final List<V1Endpoint> endpoints) {
        return new V1EndpointSlice()
                .metadata(new V1ObjectMeta().namespace(namespace).name(name)
                        .labels(Map.of(EndpointSliceAggregator.SERVICE_NAME_LABEL, serviceName)))
                .addressType(addressType)
                .ports(ports)
                .endpoints(endpoints);
    }

    private V1Endpoint endpoint(final String ip, final String uid, final boolean ready,
                                final boolean serving, final boolean terminating) {
        return new V1Endpoint()
                .addresses(List.of(ip))
                .targetRef(new V1ObjectReference().uid(uid))
                .conditions(new V1EndpointConditions().ready(ready).serving(serving).terminating(terminating));
    }

    private DynamicKubernetesObject httpRoute(final String namespace, final String name,
                                              final String serviceName, final int port) {
        String json = "{\"apiVersion\":\"gateway.networking.k8s.io/v1\",\"kind\":\"HTTPRoute\","
                + "\"metadata\":{\"namespace\":\"" + namespace + "\",\"name\":\"" + name + "\"},"
                + "\"spec\":{\"rules\":[{\"matches\":[{\"path\":{\"type\":\"PathPrefix\",\"value\":\"/\"}}],"
                + "\"backendRefs\":[{\"name\":\"" + serviceName + "\",\"port\":" + port + "}]}]}}";
        return new DynamicKubernetesObject(JsonParser.parseString(json).getAsJsonObject());
    }
}
