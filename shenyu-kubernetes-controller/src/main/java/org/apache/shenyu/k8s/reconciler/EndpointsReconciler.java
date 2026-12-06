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

package org.apache.shenyu.k8s.reconciler;

import io.kubernetes.client.extended.controller.reconciler.Reconciler;
import io.kubernetes.client.extended.controller.reconciler.Request;
import io.kubernetes.client.extended.controller.reconciler.Result;
import io.kubernetes.client.informer.SharedIndexInformer;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1Ingress;
import io.kubernetes.client.openapi.models.V1IngressBackend;
import io.kubernetes.client.openapi.models.V1IngressServiceBackend;
import io.kubernetes.client.openapi.models.V1Service;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.dto.convert.selector.DivideUpstream;
import org.apache.shenyu.common.dto.convert.selector.WebSocketUpstream;
import org.apache.shenyu.common.enums.PluginEnum;
import org.apache.shenyu.common.utils.GsonUtils;
import org.apache.shenyu.k8s.cache.IngressSelectorCache;
import org.apache.shenyu.k8s.cache.ServiceIngressCache;
import org.apache.shenyu.k8s.common.IngressBackendPort;
import org.apache.shenyu.k8s.common.IngressUtils;
import org.apache.shenyu.k8s.common.ServiceIngressRelation;
import org.apache.shenyu.k8s.discovery.DiscoveryUpstreamConverter;
import org.apache.shenyu.k8s.discovery.LegacyEndpointsDiscovery;
import org.apache.shenyu.k8s.discovery.ResolvedEndpoint;
import org.apache.shenyu.k8s.discovery.ServiceEndpointDiscovery;
import org.apache.shenyu.k8s.discovery.ServiceEndpointSnapshot;
import org.apache.shenyu.k8s.repository.ShenyuCacheRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * The Reconciler of Endpoints and EndpointSlices for Ingress selectors.
 */
public class EndpointsReconciler implements Reconciler {

    private static final Logger LOG = LoggerFactory.getLogger(EndpointsReconciler.class);

    private static final int DEFAULT_WEIGHT = 100;

    private static final String HTTP_PROTOCOL = "http://";

    private static final String WS_PROTOCOL = "ws://";

    private static final Set<String> ENDPOINT_UPSTREAM_PLUGINS = new HashSet<>(Arrays.asList(PluginEnum.DIVIDE.getName(), PluginEnum.WEB_SOCKET.getName()));

    private final Lister<V1Ingress> ingressLister;

    private final Lister<V1Service> serviceLister;

    private final ServiceEndpointDiscovery endpointDiscovery;

    private final ShenyuCacheRepository shenyuCacheRepository;

    private final ApiClient apiClient;

    /**
     * EndpointsReconciler Constructor.
     *
     * @param ingressInformer       ingressInformer
     * @param endpointsInformer     endpointsInformer
     * @param shenyuCacheRepository shenyuCacheRepository
     * @param apiClient             apiClient
     */
    public EndpointsReconciler(final SharedIndexInformer<V1Ingress> ingressInformer,
                               final SharedIndexInformer<V1Endpoints> endpointsInformer,
                               final ShenyuCacheRepository shenyuCacheRepository,
                               final ApiClient apiClient) {
        this(ingressInformer, null, new LegacyEndpointsDiscovery(new Lister<>(endpointsInformer.getIndexer())),
                shenyuCacheRepository, apiClient);
    }

    /**
     * EndpointsReconciler Constructor using unified {@link ServiceEndpointDiscovery}.
     *
     * @param ingressInformer       ingressInformer
     * @param serviceInformer       serviceInformer (optional)
     * @param endpointDiscovery     unified endpoint discovery
     * @param shenyuCacheRepository shenyuCacheRepository
     * @param apiClient             apiClient
     */
    public EndpointsReconciler(final SharedIndexInformer<V1Ingress> ingressInformer,
                               final SharedIndexInformer<V1Service> serviceInformer,
                               final ServiceEndpointDiscovery endpointDiscovery,
                               final ShenyuCacheRepository shenyuCacheRepository,
                               final ApiClient apiClient) {
        this.ingressLister = new Lister<>(ingressInformer.getIndexer());
        this.serviceLister = Objects.nonNull(serviceInformer) && Objects.nonNull(serviceInformer.getIndexer())
                ? new Lister<>(serviceInformer.getIndexer()) : null;
        this.endpointDiscovery = Objects.requireNonNull(endpointDiscovery, "endpointDiscovery must not be null");
        this.shenyuCacheRepository = shenyuCacheRepository;
        this.apiClient = apiClient;
    }

    /**
     * Reconcile cycle.
     *
     * @param request request
     * @return reconcile result
     */
    @Override
    public Result reconcile(final Request request) {
        if (!endpointDiscovery.hasSynced()) {
            LOG.debug("Deferring endpoint reconciliation for {} until discovery cache syncs", request);
            return new Result(true);
        }
        List<ServiceIngressRelation> ingressList = ServiceIngressCache.getInstance()
                .getIngressName(request.getNamespace(), request.getName());
        if (CollectionUtils.isEmpty(ingressList)) {
            return new Result(false);
        }

        V1Service service = findService(request.getNamespace(), request.getName());
        ServiceEndpointSnapshot snapshot = endpointDiscovery.resolve(request.getNamespace(), request.getName(), service);

        updateSelectors(ingressList, snapshot, service, request.getName(), PluginEnum.DIVIDE.getName());
        updateSelectors(ingressList, snapshot, service, request.getName(), PluginEnum.WEB_SOCKET.getName());
        LOG.info("Update selector for endpoint {}", request);

        return new Result(false);
    }

    private V1Service findService(final String namespace, final String serviceName) {
        Lister<V1Service> nsLister = Objects.nonNull(serviceLister) ? serviceLister.namespace(namespace) : null;
        return Objects.nonNull(nsLister) ? nsLister.get(serviceName) : null;
    }

    private void updateSelectors(final List<ServiceIngressRelation> ingressList,
                                 final ServiceEndpointSnapshot snapshot,
                                 final V1Service service,
                                 final String serviceName,
                                 final String pluginName) {
        if (!ENDPOINT_UPSTREAM_PLUGINS.contains(pluginName)) {
            return;
        }
        List<SelectorData> totalSelectors = shenyuCacheRepository.findSelectorDataList(pluginName);
        if (CollectionUtils.isEmpty(totalSelectors)) {
            return;
        }
        for (ServiceIngressRelation relation : ingressList) {
            List<String> selectorIdList = IngressSelectorCache.getInstance()
                    .getByService(relation.getIngressNamespace(), relation.getIngressName(), pluginName, serviceName);
            if (CollectionUtils.isEmpty(selectorIdList)) {
                continue;
            }
            V1Ingress ingress = ingressLister.namespace(relation.getIngressNamespace()).get(relation.getIngressName());
            List<ResolvedEndpoint> matched = selectEndpoints(snapshot, service, relation.getPort());
            if (matched.isEmpty()) {
                matched = resolveDefaultBackendFallback(endpointDiscovery, serviceLister,
                        relation.getIngressNamespace(), ingress);
            }
            SelectorPayload payload = buildSelectorPayload(matched, pluginName, ingress);
            applySelectorPayload(totalSelectors, selectorIdList, payload);
        }
    }

    static List<ResolvedEndpoint> resolveDefaultBackendFallback(final ServiceEndpointDiscovery discovery,
                                                              final Lister<V1Service> serviceLister,
                                                              final String namespace,
                                                              final V1Ingress ingress) {
        if (Objects.isNull(discovery) || Objects.isNull(ingress) || Objects.isNull(ingress.getSpec())) {
            return List.of();
        }
        V1IngressBackend defaultBackend = ingress.getSpec().getDefaultBackend();
        if (Objects.isNull(defaultBackend) || Objects.isNull(defaultBackend.getService())) {
            return List.of();
        }
        V1IngressServiceBackend defaultServiceBackend = defaultBackend.getService();
        String defaultServiceName = defaultServiceBackend.getName();
        IngressBackendPort backendPort = IngressBackendPort.from(defaultServiceBackend.getPort());
        if (Objects.isNull(defaultServiceName) || Objects.isNull(backendPort)) {
            return List.of();
        }
        Lister<V1Service> nsLister = Objects.nonNull(serviceLister) ? serviceLister.namespace(namespace) : null;
        V1Service defaultService = Objects.nonNull(nsLister) ? nsLister.get(defaultServiceName) : null;
        ServiceEndpointSnapshot snapshot = discovery.resolve(namespace, defaultServiceName, defaultService);
        return snapshot.selectForIngressPort(defaultService, backendPort, ServiceEndpointSnapshot.DEFAULT_PROTOCOL);
    }

    private List<ResolvedEndpoint> selectEndpoints(final ServiceEndpointSnapshot snapshot,
                                                   final V1Service service,
                                                   final IngressBackendPort backendPort) {
        return snapshot.selectForIngressPort(service, backendPort, ServiceEndpointSnapshot.DEFAULT_PROTOCOL);
    }

    private void applySelectorPayload(final List<SelectorData> totalSelectors,
                                      final List<String> selectorIdList,
                                      final SelectorPayload payload) {
        for (SelectorData selectorData : totalSelectors) {
            if (!selectorIdList.contains(selectorData.getId())) {
                continue;
            }
            SelectorData newSelectorData = SelectorData.builder().id(selectorData.getId())
                    .pluginId(selectorData.getPluginId())
                    .pluginName(selectorData.getPluginName())
                    .name(selectorData.getName())
                    .matchMode(selectorData.getMatchMode())
                    .type(selectorData.getType())
                    .sort(selectorData.getSort())
                    .enabled(selectorData.getEnabled())
                    .logged(selectorData.getLogged())
                    .continued(selectorData.getContinued())
                    .handle(payload.handle())
                    .conditionList(selectorData.getConditionList())
                    .matchRestful(selectorData.getMatchRestful()).build();
            if (Objects.nonNull(payload.discoveryUpstreams())) {
                shenyuCacheRepository.saveOrUpdateSelectorData(newSelectorData, payload.discoveryUpstreams());
            } else {
                shenyuCacheRepository.saveOrUpdateSelectorData(newSelectorData);
            }
        }
    }

    private SelectorPayload buildSelectorPayload(final List<ResolvedEndpoint> matched,
                                                 final String pluginName,
                                                 final V1Ingress ingress) {
        if (PluginEnum.WEB_SOCKET.getName().equals(pluginName)) {
            List<WebSocketUpstream> res = new ArrayList<>();
            for (ResolvedEndpoint endpoint : matched) {
                if (!endpoint.routable()) {
                    continue;
                }
                res.add(WebSocketUpstream.builder()
                        .upstreamUrl(endpoint.authority())
                        .weight(DEFAULT_WEIGHT)
                        .protocol(WS_PROTOCOL)
                        .warmup(0)
                        .status(true)
                        .host("")
                        .build());
            }
            return new SelectorPayload(GsonUtils.getInstance().toJson(res), null);
        }
        Map<String, String> annotations = Objects.nonNull(ingress) && Objects.nonNull(ingress.getMetadata())
                ? ingress.getMetadata().getAnnotations() : null;
        boolean hasRichMetadata = DiscoveryUpstreamConverter.hasLifecycleMetadata(matched);
        List<DivideUpstream> res = new ArrayList<>();
        List<DiscoveryUpstreamData> discoveryUpstreams = hasRichMetadata ? new ArrayList<>(matched.size()) : null;
        int routableIndex = 0;
        for (ResolvedEndpoint endpoint : matched) {
            String protocol = IngressUtils.getUpstreamProtocol(annotations, routableIndex, HTTP_PROTOCOL);
            if (endpoint.routable()) {
                DivideUpstream upstream = new DivideUpstream();
                upstream.setUpstreamUrl(endpoint.authority());
                upstream.setWeight(DEFAULT_WEIGHT);
                upstream.setProtocol(protocol);
                upstream.setWarmup(0);
                upstream.setStatus(true);
                upstream.setUpstreamHost("");
                res.add(upstream);
                routableIndex++;
            }
            if (Objects.nonNull(discoveryUpstreams)) {
                discoveryUpstreams.add(DiscoveryUpstreamConverter.toDiscoveryUpstream(
                        endpoint, protocol, DEFAULT_WEIGHT));
            }
        }
        return new SelectorPayload(GsonUtils.getInstance().toJson(res), discoveryUpstreams);
    }

    private record SelectorPayload(String handle, List<DiscoveryUpstreamData> discoveryUpstreams) {
    }
}
