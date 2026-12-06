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

package org.apache.shenyu.k8s.parser;

import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.openapi.apis.CoreV1Api;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1HTTPIngressPath;
import io.kubernetes.client.openapi.models.V1Ingress;
import io.kubernetes.client.openapi.models.V1IngressBackend;
import io.kubernetes.client.openapi.models.V1IngressRule;
import io.kubernetes.client.openapi.models.V1IngressServiceBackend;
import io.kubernetes.client.openapi.models.V1IngressTLS;
import io.kubernetes.client.openapi.models.V1Secret;
import io.kubernetes.client.openapi.models.V1Service;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.shenyu.common.config.ssl.SslCrtAndKeyStream;
import org.apache.shenyu.common.dto.ConditionData;
import org.apache.shenyu.common.dto.RuleData;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.dto.convert.rule.impl.WebSocketRuleHandle;
import org.apache.shenyu.common.dto.convert.selector.WebSocketUpstream;
import org.apache.shenyu.common.enums.LoadBalanceEnum;
import org.apache.shenyu.common.enums.MatchModeEnum;
import org.apache.shenyu.common.enums.OperatorEnum;
import org.apache.shenyu.common.enums.ParamTypeEnum;
import org.apache.shenyu.common.enums.PluginEnum;
import org.apache.shenyu.common.enums.SelectorTypeEnum;
import org.apache.shenyu.common.utils.GsonUtils;
import org.apache.shenyu.k8s.common.IngressBackendPort;
import org.apache.shenyu.k8s.common.IngressConfiguration;
import org.apache.shenyu.k8s.common.IngressConstants;
import org.apache.shenyu.k8s.common.ShenyuMemoryConfig;
import org.apache.shenyu.k8s.discovery.LegacyEndpointsDiscovery;
import org.apache.shenyu.k8s.discovery.ResolvedEndpoint;
import org.apache.shenyu.k8s.discovery.ServiceEndpointDiscovery;
import org.apache.shenyu.k8s.discovery.ServiceEndpointSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class WebSocketParser implements K8sResourceParser<V1Ingress> {

    private static final Logger LOG = LoggerFactory.getLogger(IngressParser.class);

    private static final int DEFAULT_BACKEND_WEIGHT = 50;

    private static final int DEFAULT_UPSTREAM_WEIGHT = 100;

    private static final String DEFAULT_WS_PROTOCOL = "ws://";

    private final Lister<V1Service> serviceLister;

    private final ServiceEndpointDiscovery endpointDiscovery;

    /**
     * IngressParser Constructor.
     *
     * @param serviceLister serviceLister
     * @param endpointsLister endpointsLister
     */
    public WebSocketParser(final Lister<V1Service> serviceLister, final Lister<V1Endpoints> endpointsLister) {
        this(serviceLister, new LegacyEndpointsDiscovery(endpointsLister));
    }

    /**
     * WebSocketParser Constructor using unified {@link ServiceEndpointDiscovery}.
     *
     * @param serviceLister serviceLister
     * @param endpointDiscovery endpointDiscovery
     */
    public WebSocketParser(final Lister<V1Service> serviceLister, final ServiceEndpointDiscovery endpointDiscovery) {
        this.serviceLister = serviceLister;
        this.endpointDiscovery = Objects.requireNonNull(endpointDiscovery, "endpointDiscovery must not be null");
    }

    /**
     * Parse ingress to ShenyuMemoryConfig.
     *
     * @param ingress ingress resource
     * @param coreV1Api coreV1Api
     * @return ShenyuMemoryConfig
     */
    @Override
    public ShenyuMemoryConfig parse(final V1Ingress ingress, final CoreV1Api coreV1Api) {
        ShenyuMemoryConfig res = new ShenyuMemoryConfig();

        if (Objects.nonNull(ingress.getSpec())) {
            // Parse the webSocket backend
            V1IngressBackend webSocketBackend = ingress.getSpec().getDefaultBackend();
            List<V1IngressRule> rules = ingress.getSpec().getRules();
            List<V1IngressTLS> tlsList = ingress.getSpec().getTls();

            String namespace = Objects.requireNonNull(ingress.getMetadata()).getNamespace();
            List<WebSocketUpstream> webSocketUpstreamList = parseDefaultWebSocketService(webSocketBackend, namespace);
            String defaultServiceName = extractServiceName(webSocketBackend);
            DefaultBackend defaultBackend = new DefaultBackend(defaultServiceName, webSocketUpstreamList);

            if (Objects.isNull(rules) || CollectionUtils.isEmpty(rules)) {
                // if rules is null, defaultBackend become global default
                if (Objects.nonNull(webSocketBackend) && Objects.nonNull(webSocketBackend.getService())) {
                    IngressConfiguration defaultRouteConfig = getDefaultRouteConfig(defaultBackend, ingress.getMetadata().getAnnotations());
                    res.setGlobalDefaultBackend(Pair.of(Pair.of(namespace + "/" + ingress.getMetadata().getName(), webSocketBackend.getService().getName()),
                            defaultRouteConfig));
                }
            } else {
                // if rules is not null, defaultBackend is default in this ingress
                List<IngressConfiguration> routeList = new ArrayList<>(rules.size());
                for (V1IngressRule ingressRule : rules) {
                    List<IngressConfiguration> routes = parseIngressRule(ingressRule, defaultBackend,
                            Objects.requireNonNull(ingress.getMetadata()).getNamespace(), ingress.getMetadata().getAnnotations());
                    routeList.addAll(routes);
                }
                res.setRouteConfigList(routeList);
            }

            // Parse tls
            if (Objects.nonNull(tlsList) && CollectionUtils.isNotEmpty(tlsList)) {
                List<SslCrtAndKeyStream> sslList = new ArrayList<>();
                for (V1IngressTLS tls : tlsList) {
                    String secretName = tls.getSecretName();
                    List<String> hosts = tls.getHosts();
                    if (Objects.nonNull(secretName) && CollectionUtils.isNotEmpty(hosts)) {
                        try {
                            V1Secret secret = coreV1Api.readNamespacedSecret(secretName, namespace, "ture");
                            if (Objects.nonNull(secret.getData())) {
                                InputStream keyCertChainInputStream = new ByteArrayInputStream(secret.getData().get("tls.crt"));
                                InputStream keyInputStream = new ByteArrayInputStream(secret.getData().get("tls.key"));
                                hosts.forEach(host ->
                                        sslList.add(new SslCrtAndKeyStream(host, keyCertChainInputStream, keyInputStream))
                                );
                            }
                        } catch (ApiException e) {
                            LOG.error("parse tls failed ", e);
                        }
                    }
                }
                res.setTlsConfigList(sslList);
            }
        }
        return res;
    }

    private List<WebSocketUpstream> parseDefaultWebSocketService(final V1IngressBackend defaultBackend, final String namespace) {
        List<WebSocketUpstream> webSocketUpstreamList = new ArrayList<>();
        if (Objects.isNull(defaultBackend) || Objects.isNull(defaultBackend.getService())) {
            return webSocketUpstreamList;
        }
        String serviceName = defaultBackend.getService().getName();
        V1Service v1Service = findService(namespace, serviceName);
        if (Objects.isNull(v1Service)) {
            LOG.info("Service {} not found for websocket default backend", serviceName);
            return webSocketUpstreamList;
        }
        List<ResolvedEndpoint> routable = resolveRoutableEndpoints(defaultBackend.getService(), namespace, v1Service);
        if (routable.isEmpty()) {
            return webSocketUpstreamList;
        }
        String[] protocols = parseProtocols(v1Service);
        for (int i = 0; i < routable.size(); i++) {
            String protocol = i < protocols.length ? protocols[i] : null;
            webSocketUpstreamList.add(WebSocketUpstream.builder()
                    .upstreamUrl(routable.get(i).authority())
                    .weight(DEFAULT_BACKEND_WEIGHT)
                    .protocol(Objects.isNull(protocol) ? DEFAULT_WS_PROTOCOL : protocol)
                    .warmup(0)
                    .status(true)
                    .host("").build());
        }
        return webSocketUpstreamList;
    }

    private String[] parseProtocols(final V1Service v1Service) {
        Map<String, String> annotations = Objects.nonNull(v1Service.getMetadata())
                ? v1Service.getMetadata().getAnnotations() : null;
        if (Objects.nonNull(annotations)) {
            String protocolStr = annotations.get(IngressConstants.UPSTREAMS_PROTOCOL_ANNOTATION_KEY);
            if (Objects.nonNull(protocolStr)) {
                return protocolStr.split(",");
            }
        }
        return new String[0];
    }

    private List<ResolvedEndpoint> resolveRoutableEndpoints(final V1IngressServiceBackend serviceBackend,
                                                            final String namespace,
                                                            final V1Service service) {
        IngressBackendPort backendPort = IngressBackendPort.from(serviceBackend.getPort());
        if (Objects.isNull(backendPort) || Objects.isNull(serviceBackend.getName())) {
            return Collections.emptyList();
        }
        ServiceEndpointSnapshot snapshot = endpointDiscovery.resolve(namespace, serviceBackend.getName(), service);
        return snapshot.selectRoutableForIngressPort(service, backendPort,
                ServiceEndpointSnapshot.DEFAULT_PROTOCOL);
    }

    private List<IngressConfiguration> parseIngressRule(final V1IngressRule ingressRule,
                                                        final DefaultBackend webSocketUpstream,
                                                        final String namespace,
                                                        final Map<String, String> annotations) {
        List<IngressConfiguration> res = new ArrayList<>();

        ConditionData hostCondition = null;
        if (Objects.nonNull(ingressRule.getHost())) {
            hostCondition = new ConditionData();
            hostCondition.setParamType(ParamTypeEnum.DOMAIN.getName());
            hostCondition.setOperator(OperatorEnum.EQ.getAlias());
            hostCondition.setParamValue(ingressRule.getHost());
        }
        if (Objects.nonNull(ingressRule.getHttp())) {
            List<V1HTTPIngressPath> paths = ingressRule.getHttp().getPaths();
            if (Objects.nonNull(paths)) {
                for (V1HTTPIngressPath path : paths) {
                    IngressConfiguration config = parseIngressPath(path, hostCondition, webSocketUpstream,
                            namespace, annotations);
                    if (Objects.nonNull(config)) {
                        res.add(config);
                    }
                }
            }
        }
        return res;
    }

    private IngressConfiguration parseIngressPath(final V1HTTPIngressPath path,
                                                  final ConditionData hostCondition,
                                                  final DefaultBackend webSocketUpstream,
                                                  final String namespace,
                                                  final Map<String, String> annotations) {
        String pathPath = path.getPath();
        if (Objects.isNull(pathPath)) {
            return null;
        }
        OperatorEnum operator = resolvePathOperator(path.getPathType());
        ConditionData pathCondition = new ConditionData();
        pathCondition.setOperator(operator.getAlias());
        pathCondition.setParamType(ParamTypeEnum.URI.getName());
        pathCondition.setParamValue(pathPath);
        List<ConditionData> conditionList = new ArrayList<>(2);
        if (Objects.nonNull(hostCondition)) {
            conditionList.add(hostCondition);
        }
        conditionList.add(pathCondition);

        SelectorData selectorData = SelectorData.builder()
                .pluginId(String.valueOf(PluginEnum.WEB_SOCKET.getCode()))
                .pluginName(PluginEnum.WEB_SOCKET.getName())
                .name(pathPath)
                .matchMode(MatchModeEnum.AND.getCode())
                .type(SelectorTypeEnum.CUSTOM_FLOW.getCode())
                .enabled(true)
                .logged(false)
                .continued(true)
                .conditionList(conditionList).build();
        String declaredServiceName = extractServiceName(path.getBackend());
        List<WebSocketUpstream> upstreamList = parseUpstream(path.getBackend(), namespace);
        String backendServiceName = declaredServiceName;
        if (upstreamList.isEmpty() && !webSocketUpstream.upstreams().isEmpty()) {
            upstreamList = webSocketUpstream.upstreams();
            if (Objects.isNull(declaredServiceName)) {
                backendServiceName = webSocketUpstream.serviceName();
            }
        }
        selectorData.setHandle(GsonUtils.getInstance().toJson(upstreamList));

        WebSocketRuleHandle webSocketRuleHandle = new WebSocketRuleHandle();
        if (Objects.nonNull(annotations)) {
            webSocketRuleHandle.setLoadBalance(annotations.getOrDefault(IngressConstants.LOADBALANCER_ANNOTATION_KEY, LoadBalanceEnum.RANDOM.getName()));
            webSocketRuleHandle.setRetry(Integer.parseInt(annotations.getOrDefault(IngressConstants.RETRY_ANNOTATION_KEY, "0")));
            webSocketRuleHandle.setTimeout(Long.parseLong(annotations.getOrDefault(IngressConstants.TIMEOUT_ANNOTATION_KEY, "3000")));
        }
        RuleData ruleData = RuleData.builder()
                .name(pathPath)
                .pluginName(PluginEnum.WEB_SOCKET.getName())
                .matchMode(MatchModeEnum.AND.getCode())
                .conditionDataList(conditionList)
                .handle(GsonUtils.getInstance().toJson(webSocketRuleHandle))
                .logged(false)
                .enabled(true).build();

        return new IngressConfiguration(selectorData, Arrays.asList(ruleData), null,
                null, backendServiceName);
    }

    private OperatorEnum resolvePathOperator(final String pathType) {
        if ("ImplementationSpecific".equals(pathType)) {
            return OperatorEnum.MATCH;
        }
        if ("Prefix".equals(pathType)) {
            return OperatorEnum.STARTS_WITH;
        }
        if ("Exact".equals(pathType)) {
            return OperatorEnum.EQ;
        }
        LOG.info("Invalid path type, set it with match operator");
        return OperatorEnum.MATCH;
    }

    private List<WebSocketUpstream> parseUpstream(final V1IngressBackend backend, final String namespace) {
        List<WebSocketUpstream> upstreamList = new ArrayList<>();
        if (Objects.isNull(backend) || Objects.isNull(backend.getService())
                || Objects.isNull(backend.getService().getName())) {
            return upstreamList;
        }
        V1Service service = findService(namespace, backend.getService().getName());
        for (ResolvedEndpoint endpoint : resolveRoutableEndpoints(backend.getService(), namespace, service)) {
            upstreamList.add(WebSocketUpstream.builder()
                    .upstreamUrl(endpoint.authority())
                    .weight(DEFAULT_UPSTREAM_WEIGHT)
                    .protocol(DEFAULT_WS_PROTOCOL)
                    .warmup(0)
                    .status(true)
                    .host("").build());
        }
        return upstreamList;
    }

    private V1Service findService(final String namespace, final String serviceName) {
        Lister<V1Service> nsLister = Objects.nonNull(serviceLister) ? serviceLister.namespace(namespace) : null;
        return Objects.nonNull(nsLister) ? nsLister.get(serviceName) : null;
    }

    private String extractServiceName(final V1IngressBackend backend) {
        return Objects.nonNull(backend) && Objects.nonNull(backend.getService())
                ? backend.getService().getName() : null;
    }

    private IngressConfiguration getDefaultRouteConfig(final DefaultBackend divideUpstream, final Map<String, String> annotations) {
        final ConditionData conditionData = new ConditionData();
        conditionData.setParamName("default");
        conditionData.setParamType(ParamTypeEnum.URI.getName());
        conditionData.setOperator(OperatorEnum.PATH_PATTERN.getAlias());
        conditionData.setParamValue("/**");

        final SelectorData selectorData = SelectorData.builder()
                .name("default-selector")
                .sort(Integer.MAX_VALUE)
                .conditionList(Collections.singletonList(conditionData))
                .handle(GsonUtils.getInstance().toJson(divideUpstream.upstreams()))
                .enabled(true)
                .id(IngressConstants.ID)
                .pluginName(PluginEnum.WEB_SOCKET.getName())
                .pluginId(String.valueOf(PluginEnum.WEB_SOCKET.getCode()))
                .logged(false)
                .continued(true)
                .matchMode(MatchModeEnum.AND.getCode())
                .type(SelectorTypeEnum.FULL_FLOW.getCode()).build();

        WebSocketRuleHandle webSocketRuleHandle = new WebSocketRuleHandle();
        if (Objects.nonNull(annotations)) {
            webSocketRuleHandle.setLoadBalance(annotations.getOrDefault(IngressConstants.LOADBALANCER_ANNOTATION_KEY, LoadBalanceEnum.RANDOM.getName()));
            webSocketRuleHandle.setRetry(Integer.parseInt(annotations.getOrDefault(IngressConstants.RETRY_ANNOTATION_KEY, "0")));
            webSocketRuleHandle.setTimeout(Long.parseLong(annotations.getOrDefault(IngressConstants.TIMEOUT_ANNOTATION_KEY, "3000")));
        }
        final RuleData ruleData = RuleData.builder()
                .selectorId(IngressConstants.ID)
                .pluginName(PluginEnum.WEB_SOCKET.getName())
                .name("default-rule")
                .matchMode(MatchModeEnum.AND.getCode())
                .conditionDataList(Collections.singletonList(conditionData))
                .handle(GsonUtils.getInstance().toJson(webSocketRuleHandle))
                .logged(false)
                .enabled(true)
                .sort(Integer.MAX_VALUE).build();

        return new IngressConfiguration(selectorData, Arrays.asList(ruleData), null,
                null, divideUpstream.serviceName());
    }

    private record DefaultBackend(String serviceName, List<WebSocketUpstream> upstreams) {
    }
}
