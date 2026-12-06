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

import io.kubernetes.client.extended.controller.reconciler.Request;
import io.kubernetes.client.extended.controller.reconciler.Result;
import io.kubernetes.client.informer.SharedIndexInformer;
import io.kubernetes.client.informer.cache.Cache;
import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.models.DiscoveryV1EndpointPort;
import io.kubernetes.client.openapi.models.V1Endpoint;
import io.kubernetes.client.openapi.models.V1EndpointConditions;
import io.kubernetes.client.openapi.models.V1EndpointSlice;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1HTTPIngressPathBuilder;
import io.kubernetes.client.openapi.models.V1Ingress;
import io.kubernetes.client.openapi.models.V1IngressBuilder;
import io.kubernetes.client.openapi.models.V1IngressRuleBuilder;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1ObjectReference;
import io.kubernetes.client.openapi.models.V1Secret;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServiceBackendPort;
import io.kubernetes.client.openapi.models.V1ServiceBuilder;
import io.kubernetes.client.openapi.models.V1ServicePortBuilder;
import org.apache.shenyu.common.config.ssl.ShenyuSniAsyncMapping;
import org.apache.shenyu.common.dto.PluginData;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.enums.PluginEnum;
import org.apache.shenyu.k8s.cache.IngressCache;
import org.apache.shenyu.k8s.cache.IngressSelectorCache;
import org.apache.shenyu.k8s.cache.ServiceIngressCache;
import org.apache.shenyu.k8s.common.IngressBackendPort;
import org.apache.shenyu.k8s.common.IngressConstants;
import org.apache.shenyu.k8s.common.ServiceIngressRelation;
import org.apache.shenyu.k8s.discovery.EndpointSliceAggregator;
import org.apache.shenyu.k8s.discovery.EndpointSliceDiscovery;
import org.apache.shenyu.k8s.discovery.KubernetesIpFamilyPolicy;
import org.apache.shenyu.k8s.parser.IngressParser;
import org.apache.shenyu.k8s.reconciler.EndpointsReconciler;
import org.apache.shenyu.k8s.reconciler.IngressReconciler;
import org.apache.shenyu.k8s.repository.ShenyuCacheRepository;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Verifies Ingress EndpointSlice wiring: {@link EndpointsReconciler} sync gating and empty-set
 * cleanup, {@link IngressReconciler} ZooKeeper URL resolution from EndpointSlices, and legacy
 * {@link V1Endpoints} lister projection for external {@code IngressPluginDefinition} extensions.
 */
public final class IngressEndpointSliceWiringTest {

    @Test
    @SuppressWarnings("unchecked")
    public void testEndpointsReconcilerSyncGateAndEmptyCleanup() {
        Cache<V1EndpointSlice> sliceCache = new Cache<>();
        SharedIndexInformer<V1EndpointSlice> sliceInformer = mockSliceInformer(sliceCache, false);
        EndpointSliceDiscovery discovery = new EndpointSliceDiscovery(sliceInformer);

        SharedIndexInformer<V1Ingress> ingressInformer = mock(SharedIndexInformer.class);
        when(ingressInformer.getIndexer()).thenReturn(new Cache<>());
        SharedIndexInformer<V1Service> serviceInformer = mock(SharedIndexInformer.class);
        when(serviceInformer.getIndexer()).thenReturn(new Cache<>());
        ShenyuCacheRepository repo = mock(ShenyuCacheRepository.class);

        EndpointsReconciler reconciler = new EndpointsReconciler(
                ingressInformer, serviceInformer, discovery, repo, mock(ApiClient.class));
        Assertions.assertEquals(new Result(true), reconciler.reconcile(new Request("ns-es", "svc-es")));

        when(sliceInformer.hasSynced()).thenReturn(true);
        ServiceIngressCache.getInstance().putIngressName("ns-es", "svc-es",
                new ServiceIngressRelation("ns-es", "ing-es", IngressBackendPort.from(new V1ServiceBackendPort().number(8080))));
        IngressSelectorCache.getInstance().put("ns-es", "ing-es", PluginEnum.DIVIDE.getName(), "sel-es-1");
        when(repo.findSelectorDataList(PluginEnum.DIVIDE.getName())).thenReturn(List.of(
                SelectorData.builder().id("sel-es-1").pluginName(PluginEnum.DIVIDE.getName())
                        .pluginId(String.valueOf(PluginEnum.DIVIDE.getCode())).handle("[{\"upstreamUrl\":\"10.0.0.1:8080\"}]").build()));
        when(repo.findSelectorDataList(PluginEnum.WEB_SOCKET.getName())).thenReturn(List.of());

        Assertions.assertEquals(new Result(false), reconciler.reconcile(new Request("ns-es", "svc-es")));
        ArgumentCaptor<SelectorData> captor = ArgumentCaptor.forClass(SelectorData.class);
        verify(repo).saveOrUpdateSelectorData(captor.capture());
        Assertions.assertEquals("[]", captor.getValue().getHandle());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testIngressReconcilerResolvesZookeeperUrlFromEndpointSlices() {
        Cache<V1EndpointSlice> sliceCache = new Cache<>();
        SharedIndexInformer<V1EndpointSlice> sliceInformer = mockSliceInformer(sliceCache, true);
        final EndpointSliceDiscovery discovery = new EndpointSliceDiscovery(sliceInformer);
        sliceCache.add(slice("zk-ns", "zk-slice", "zk-svc", "IPv4",
                List.of(new DiscoveryV1EndpointPort().port(2181).protocol("TCP")),
                List.of(endpoint("10.20.30.40", "zk-uid", true, true, false))));

        Cache<V1Ingress> ingressCache = new Cache<>();
        V1Ingress ingress = new V1IngressBuilder()
                .withNewMetadata()
                .withNamespace("zk-ns")
                .withName("zk-dubbo-ing")
                .addToAnnotations(IngressConstants.PLUGIN_DUBBO_ENABLED, "true")
                .addToAnnotations(IngressConstants.ZOOKEEPER_REGISTER_ADDRESS, "zookeeper://zk-svc:2181")
                .endMetadata()
                .withNewSpec().withIngressClassName("other-class").endSpec()
                .build();
        ingressCache.add(ingress);

        SharedIndexInformer<V1Ingress> ingressInformer = mock(SharedIndexInformer.class);
        when(ingressInformer.getIndexer()).thenReturn(ingressCache);
        SharedIndexInformer<V1Secret> secretInformer = mock(SharedIndexInformer.class);
        when(secretInformer.getIndexer()).thenReturn(new Cache<>());
        SharedIndexInformer<V1Service> serviceInformer = mock(SharedIndexInformer.class);
        when(serviceInformer.getIndexer()).thenReturn(new Cache<>());
        ShenyuCacheRepository repo = mock(ShenyuCacheRepository.class);

        IngressParser parser = new IngressParser(serviceInformer, discovery, List.of());
        IngressReconciler reconciler = new IngressReconciler(
                ingressInformer, secretInformer, repo, new ShenyuSniAsyncMapping(), parser, mock(ApiClient.class));
        reconciler.reconcile(new Request("zk-ns", "zk-dubbo-ing"));

        ArgumentCaptor<PluginData> pluginCaptor = ArgumentCaptor.forClass(PluginData.class);
        verify(repo, times(6)).saveOrUpdatePluginData(pluginCaptor.capture());
        PluginData dubboPlugin = pluginCaptor.getAllValues().stream()
                .filter(p -> PluginEnum.DUBBO.getName().equals(p.getName()))
                .findFirst().orElseThrow();
        Assertions.assertTrue(dubboPlugin.getConfig().contains("zookeeper://10.20.30.40:2181"));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testDualStackZookeeperSelectsIpv4Endpoint() {
        Cache<V1EndpointSlice> sliceCache = new Cache<>();
        SharedIndexInformer<V1EndpointSlice> sliceInformer = mockSliceInformer(sliceCache, true);
        final EndpointSliceDiscovery discovery = new EndpointSliceDiscovery(sliceInformer, KubernetesIpFamilyPolicy.ALL);
        sliceCache.add(slice("zk-dual-ns", "zk-slice-v4", "zk-svc", "IPv4",
                List.of(new DiscoveryV1EndpointPort().port(2181).protocol("TCP")),
                List.of(endpoint("10.20.30.40", "zk-v4", true, true, false))));
        sliceCache.add(slice("zk-dual-ns", "zk-slice-v6", "zk-svc", "IPv6",
                List.of(new DiscoveryV1EndpointPort().port(2181).protocol("TCP")),
                List.of(endpoint("fd00::2181", "zk-v6", true, true, false))));

        Cache<V1Ingress> ingressCache = new Cache<>();
        V1Ingress ingress = new V1IngressBuilder()
                .withNewMetadata()
                .withNamespace("zk-dual-ns")
                .withName("zk-dual-ing")
                .addToAnnotations(IngressConstants.PLUGIN_DUBBO_ENABLED, "true")
                .addToAnnotations(IngressConstants.ZOOKEEPER_REGISTER_ADDRESS, "zookeeper://zk-svc:2181")
                .endMetadata()
                .withNewSpec().withIngressClassName("other-class").endSpec()
                .build();
        ingressCache.add(ingress);

        SharedIndexInformer<V1Ingress> ingressInformer = mock(SharedIndexInformer.class);
        when(ingressInformer.getIndexer()).thenReturn(ingressCache);
        SharedIndexInformer<V1Secret> secretInformer = mock(SharedIndexInformer.class);
        when(secretInformer.getIndexer()).thenReturn(new Cache<>());
        SharedIndexInformer<V1Service> serviceInformer = mock(SharedIndexInformer.class);
        when(serviceInformer.getIndexer()).thenReturn(new Cache<>());
        ShenyuCacheRepository repo = mock(ShenyuCacheRepository.class);

        IngressParser parser = new IngressParser(serviceInformer, discovery, List.of());
        IngressReconciler reconciler = new IngressReconciler(
                ingressInformer, secretInformer, repo, new ShenyuSniAsyncMapping(), parser, mock(ApiClient.class));
        reconciler.reconcile(new Request("zk-dual-ns", "zk-dual-ing"));

        ArgumentCaptor<PluginData> pluginCaptor = ArgumentCaptor.forClass(PluginData.class);
        verify(repo, times(6)).saveOrUpdatePluginData(pluginCaptor.capture());
        PluginData dubboPlugin = pluginCaptor.getAllValues().stream()
                .filter(p -> PluginEnum.DUBBO.getName().equals(p.getName()))
                .findFirst().orElseThrow();
        Assertions.assertTrue(dubboPlugin.getConfig().contains("zookeeper://10.20.30.40:2181"));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testMultiBackendIngressScaleToZeroIsolatesSiblingServiceAndSupportsPortFallback() {
        Cache<V1EndpointSlice> sliceCache = new Cache<>();
        SharedIndexInformer<V1EndpointSlice> sliceInformer = mockSliceInformer(sliceCache, true);
        final EndpointSliceDiscovery discovery = new EndpointSliceDiscovery(sliceInformer);
        V1EndpointSlice sliceA = slice("multi-ns", "svc-a-1", "svc-a", "IPv4",
                List.of(new DiscoveryV1EndpointPort().port(8080).protocol("TCP")),
                List.of(endpoint("10.0.1.1", "uid-a1", true, true, false)));
        V1EndpointSlice sliceB = slice("multi-ns", "svc-b-1", "svc-b", "IPv4",
                List.of(new DiscoveryV1EndpointPort().port(9090).protocol("TCP")),
                List.of(endpoint("10.0.2.1", "uid-b1", true, true, false)));
        sliceCache.add(sliceA);
        sliceCache.add(sliceB);

        Cache<V1Service> serviceCache = new Cache<>();
        serviceCache.add(k8sService("multi-ns", "svc-a", 80, 8080));
        serviceCache.add(k8sService("multi-ns", "svc-b", 80, 9090));

        Cache<V1Ingress> ingressCache = new Cache<>();
        // Path /a intentionally specifies container port 8080 against Service 80 -> 8080 (port-mismatch fallback).
        ingressCache.add(new V1IngressBuilder()
                .withNewMetadata().withNamespace("multi-ns").withName("multi-ing").endMetadata()
                .withNewSpec()
                .withIngressClassName(IngressConstants.SHENYU_INGRESS_CLASS)
                .withRules(new V1IngressRuleBuilder().withNewHttp()
                        .addToPaths(new V1HTTPIngressPathBuilder().withPath("/a").withPathType("Prefix")
                                .withNewBackend().withNewService().withName("svc-a")
                                .withNewPort().withNumber(8080).endPort().endService().endBackend().build())
                        .addToPaths(new V1HTTPIngressPathBuilder().withPath("/b").withPathType("Prefix")
                                .withNewBackend().withNewService().withName("svc-b")
                                .withNewPort().withNumber(80).endPort().endService().endBackend().build())
                        .endHttp().build())
                .endSpec().build());

        Map<String, SelectorData> storedSelectors = new ConcurrentHashMap<>();
        ShenyuCacheRepository repo = mockSelectorStoreRepo(storedSelectors);

        SharedIndexInformer<V1Ingress> ingressInformer = mock(SharedIndexInformer.class);
        when(ingressInformer.getIndexer()).thenReturn(ingressCache);
        SharedIndexInformer<V1Secret> secretInformer = mock(SharedIndexInformer.class);
        when(secretInformer.getIndexer()).thenReturn(new Cache<>());
        SharedIndexInformer<V1Service> serviceInformer = mock(SharedIndexInformer.class);
        when(serviceInformer.getIndexer()).thenReturn(serviceCache);

        IngressParser parser = new IngressParser(serviceInformer, discovery, List.of());
        IngressReconciler ingressReconciler = new IngressReconciler(
                ingressInformer, secretInformer, repo, new ShenyuSniAsyncMapping(), parser, mock(ApiClient.class));
        EndpointsReconciler endpointsReconciler = new EndpointsReconciler(
                ingressInformer, serviceInformer, discovery, repo, mock(ApiClient.class));

        try {
            ingressReconciler.reconcile(new Request("multi-ns", "multi-ing"));
            Assertions.assertTrue(storedSelectors.get("/a").getHandle().contains("10.0.1.1:8080"));
            Assertions.assertTrue(storedSelectors.get("/b").getHandle().contains("10.0.2.1:9090"));

            // Scale svc-a to zero endpoints; sibling svc-b selector MUST stay intact.
            sliceCache.delete(sliceA);
            endpointsReconciler.reconcile(new Request("multi-ns", "svc-a"));
            Assertions.assertEquals("[]", storedSelectors.get("/a").getHandle());
            Assertions.assertTrue(storedSelectors.get("/b").getHandle().contains("10.0.2.1:9090"));
        } finally {
            IngressCache.getInstance().remove("multi-ns", "multi-ing");
            IngressSelectorCache.getInstance().remove("multi-ns", "multi-ing", PluginEnum.DIVIDE.getName());
            ServiceIngressCache.getInstance().removeSpecifiedIngressName("multi-ns", "svc-a", "multi-ns", "multi-ing");
            ServiceIngressCache.getInstance().removeSpecifiedIngressName("multi-ns", "svc-b", "multi-ns", "multi-ing");
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testTempDefaultBackendFallbackRefreshesWhenDeclaredServiceRecovers() {
        Cache<V1EndpointSlice> sliceCache = new Cache<>();
        final EndpointSliceDiscovery discovery = new EndpointSliceDiscovery(mockSliceInformer(sliceCache, true));
        sliceCache.add(slice("fb-ns", "def-1", "def-svc", "IPv4",
                List.of(new DiscoveryV1EndpointPort().port(8080).protocol("TCP")),
                List.of(endpoint("10.0.9.1", "uid-def", true, true, false))));

        Cache<V1Ingress> ingressCache = new Cache<>();
        ingressCache.add(new V1IngressBuilder()
                .withNewMetadata().withNamespace("fb-ns").withName("fb-ing").endMetadata()
                .withNewSpec()
                .withIngressClassName(IngressConstants.SHENYU_INGRESS_CLASS)
                .withNewDefaultBackend().withNewService().withName("def-svc")
                .withNewPort().withNumber(8080).endPort().endService().endDefaultBackend()
                .withRules(new V1IngressRuleBuilder().withNewHttp()
                        .addToPaths(new V1HTTPIngressPathBuilder().withPath("/api").withPathType("Prefix")
                                .withNewBackend().withNewService().withName("api-svc")
                                .withNewPort().withNumber(8080).endPort().endService().endBackend().build())
                        .endHttp().build())
                .endSpec().build());

        Map<String, SelectorData> storedSelectors = new ConcurrentHashMap<>();
        ShenyuCacheRepository repo = mockSelectorStoreRepo(storedSelectors);
        SharedIndexInformer<V1Ingress> ingressInformer = mock(SharedIndexInformer.class);
        when(ingressInformer.getIndexer()).thenReturn(ingressCache);
        SharedIndexInformer<V1Secret> secretInformer = mock(SharedIndexInformer.class);
        when(secretInformer.getIndexer()).thenReturn(new Cache<>());
        SharedIndexInformer<V1Service> serviceInformer = mock(SharedIndexInformer.class);
        when(serviceInformer.getIndexer()).thenReturn(new Cache<>());

        IngressParser parser = new IngressParser(serviceInformer, discovery, List.of());
        IngressReconciler ingressReconciler = new IngressReconciler(
                ingressInformer, secretInformer, repo, new ShenyuSniAsyncMapping(), parser, mock(ApiClient.class));
        EndpointsReconciler endpointsReconciler = new EndpointsReconciler(
                ingressInformer, serviceInformer, discovery, repo, mock(ApiClient.class));

        try {
            ingressReconciler.reconcile(new Request("fb-ns", "fb-ing"));
            Assertions.assertTrue(storedSelectors.get("/api").getHandle().contains("10.0.9.1:8080"));

            // Subsequent empty endpoint resync while api-svc still has 0 endpoints must retain defaultBackend fallback.
            endpointsReconciler.reconcile(new Request("fb-ns", "api-svc"));
            Assertions.assertTrue(storedSelectors.get("/api").getHandle().contains("10.0.9.1:8080"));

            // When declared Service api-svc gains endpoints later, its selector refreshes away from defaultBackend.
            sliceCache.add(slice("fb-ns", "api-1", "api-svc", "IPv4",
                    List.of(new DiscoveryV1EndpointPort().port(8080).protocol("TCP")),
                    List.of(endpoint("10.0.10.2", "uid-api", true, true, false))));
            endpointsReconciler.reconcile(new Request("fb-ns", "api-svc"));
            Assertions.assertTrue(storedSelectors.get("/api").getHandle().contains("10.0.10.2:8080"));
            Assertions.assertFalse(storedSelectors.get("/api").getHandle().contains("10.0.9.1:8080"));
        } finally {
            IngressCache.getInstance().remove("fb-ns", "fb-ing");
            IngressSelectorCache.getInstance().remove("fb-ns", "fb-ing", PluginEnum.DIVIDE.getName());
            ServiceIngressCache.getInstance().removeSpecifiedIngressName("fb-ns", "api-svc", "fb-ns", "fb-ing");
            ServiceIngressCache.getInstance().removeSpecifiedIngressName("fb-ns", "def-svc", "fb-ns", "fb-ing");
        }
    }

    private V1Service k8sService(final String namespace, final String name, final int port, final int targetPort) {
        return new V1ServiceBuilder()
                .withNewMetadata().withNamespace(namespace).withName(name).endMetadata()
                .withNewSpec().withPorts(new V1ServicePortBuilder().withPort(port)
                        .withNewTargetPort(targetPort).withProtocol("TCP").build())
                .endSpec().build();
    }

    private ShenyuCacheRepository mockSelectorStoreRepo(final Map<String, SelectorData> storedSelectors) {
        ShenyuCacheRepository repo = mock(ShenyuCacheRepository.class);
        doAnswer(inv -> {
            SelectorData s = inv.getArgument(0);
            storedSelectors.put(s.getName(), s);
            return null;
        }).when(repo).saveOrUpdateSelectorData(any());
        doAnswer(inv -> {
            SelectorData s = inv.getArgument(0);
            storedSelectors.put(s.getName(), s);
            return null;
        }).when(repo).saveOrUpdateSelectorData(any(), any());
        when(repo.findSelectorDataList(PluginEnum.DIVIDE.getName()))
                .thenAnswer(inv -> List.copyOf(storedSelectors.values()));
        when(repo.findSelectorDataList(PluginEnum.WEB_SOCKET.getName())).thenReturn(List.of());
        return repo;
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLegacyListerProjectsEndpointSlicesForExternalPlugins() {
        Cache<V1EndpointSlice> sliceCache = new Cache<>();
        SharedIndexInformer<V1EndpointSlice> sliceInformer = mockSliceInformer(sliceCache, true);
        EndpointSliceDiscovery discovery = new EndpointSliceDiscovery(sliceInformer);
        sliceCache.add(slice("ext-ns", "ext-slice", "ext-svc", "IPv4",
                List.of(new DiscoveryV1EndpointPort().name("http").port(8080).protocol("TCP")),
                List.of(endpoint("10.0.0.5", "uid-5", true, true, false))));

        SharedIndexInformer<V1Service> serviceInformer = mock(SharedIndexInformer.class);
        when(serviceInformer.getIndexer()).thenReturn(new Cache<>());
        IngressParser parser = new IngressParser(serviceInformer, discovery, List.of());
        Assertions.assertNotNull(parser.getEndpointsLister());
        V1Endpoints legacyView = parser.getEndpointsLister().namespace("ext-ns").get("ext-svc");
        Assertions.assertNotNull(legacyView);
        Assertions.assertEquals("10.0.0.5", legacyView.getSubsets().get(0).getAddresses().get(0).getIp());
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
}
