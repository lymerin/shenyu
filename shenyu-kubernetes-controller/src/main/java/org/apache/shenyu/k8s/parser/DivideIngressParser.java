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
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.dto.RuleData;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.dto.convert.rule.impl.DivideRuleHandle;
import org.apache.shenyu.common.dto.convert.selector.DivideUpstream;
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
import org.apache.shenyu.k8s.common.IngressUtils;
import org.apache.shenyu.k8s.common.ShenyuMemoryConfig;
import org.apache.shenyu.k8s.discovery.DiscoveryUpstreamConverter;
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

/**
 * Parser of Ingress Divide Annotations.
 */
public class DivideIngressParser implements K8sResourceParser<V1Ingress> {

    private static final Logger LOG = LoggerFactory.getLogger(DivideIngressParser.class);

    private static final int DEFAULT_WEIGHT = 100;

    private static final String DEFAULT_PROTOCOL = "http://";

    private final Lister<V1Service> serviceLister;

    private final ServiceEndpointDiscovery endpointDiscovery;

    /**
     * IngressParser Constructor.
     *
     * @param serviceLister serviceLister
     * @param endpointsLister endpointsLister
     */
    public DivideIngressParser(final Lister<V1Service> serviceLister, final Lister<V1Endpoints> endpointsLister) {
        this(serviceLister, new LegacyEndpointsDiscovery(endpointsLister));
    }

    /**
     * IngressParser Constructor using unified {@link ServiceEndpointDiscovery}.
     *
     * @param serviceLister serviceLister
     * @param endpointDiscovery endpointDiscovery
     */
    public DivideIngressParser(final Lister<V1Service> serviceLister, final ServiceEndpointDiscovery endpointDiscovery) {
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
            // Parse the default backend
            V1IngressBackend defaultBackend = ingress.getSpec().getDefaultBackend();
            List<V1IngressRule> rules = ingress.getSpec().getRules();
            List<V1IngressTLS> tlsList = ingress.getSpec().getTls();

            String namespace = Objects.requireNonNull(ingress.getMetadata()).getNamespace();
            ResolvedUpstreamSet defaultUpstreams = resolveUpstreamSet(defaultBackend, namespace, ingress.getMetadata().getAnnotations());

            if (Objects.isNull(rules) || CollectionUtils.isEmpty(rules)) {
                // if rules is null, defaultBackend become global default
                if (Objects.nonNull(defaultBackend) && Objects.nonNull(defaultBackend.getService())) {
                    IngressConfiguration defaultRouteConfig = getDefaultRouteConfig(defaultUpstreams, ingress.getMetadata().getAnnotations());
                    res.setGlobalDefaultBackend(Pair.of(Pair.of(namespace + "/" + ingress.getMetadata().getName(), defaultBackend.getService().getName()),
                            defaultRouteConfig));
                }
            } else {
                // if rules is not null, defaultBackend is default in this ingress
                List<IngressConfiguration> routeList = new ArrayList<>(rules.size());
                for (V1IngressRule ingressRule : rules) {
                    List<IngressConfiguration> routes = parseIngressRule(ingressRule, defaultUpstreams,
                            Objects.requireNonNull(ingress.getMetadata()).getNamespace(), ingress.getMetadata().getAnnotations());
                    routeList.addAll(routes);
                }
                res.setRouteConfigList(routeList);
            }

            // Parse tls
            if (Objects.nonNull(tlsList) && CollectionUtils.isNotEmpty(tlsList)) {
                List<SslCrtAndKeyStream> sslList = new ArrayList<>();
                for (V1IngressTLS tls : tlsList) {
                    if (Objects.nonNull(tls.getSecretName()) && Objects.nonNull(tls.getHosts()) && CollectionUtils.isNotEmpty(tls.getHosts())) {
                        try {
                            V1Secret secret = coreV1Api.readNamespacedSecret(tls.getSecretName(), namespace, "ture");
                            if (Objects.nonNull(secret.getData())) {
                                InputStream keyCertChainInputStream = new ByteArrayInputStream(secret.getData().get("tls.crt"));
                                InputStream keyInputStream = new ByteArrayInputStream(secret.getData().get("tls.key"));
                                tls.getHosts().forEach(host ->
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

    private List<IngressConfiguration> parseIngressRule(final V1IngressRule ingressRule,
                                                        final ResolvedUpstreamSet defaultUpstream,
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
                    IngressConfiguration config = parseIngressPath(path, hostCondition, defaultUpstream, namespace, annotations);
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
                                                  final ResolvedUpstreamSet defaultUpstream,
                                                  final String namespace,
                                                  final Map<String, String> annotations) {
        String pathPath = path.getPath();
        if (Objects.isNull(pathPath)) {
            return null;
        }
        List<ConditionData> conditionList = buildPathConditions(hostCondition, pathPath, path.getPathType());
        SelectorData selectorData = SelectorData.builder()
                .pluginId(String.valueOf(PluginEnum.DIVIDE.getCode()))
                .pluginName(PluginEnum.DIVIDE.getName())
                .name(pathPath)
                .matchMode(MatchModeEnum.AND.getCode())
                .type(SelectorTypeEnum.CUSTOM_FLOW.getCode())
                .enabled(true)
                .logged(false)
                .continued(true)
                .conditionList(conditionList).build();
        String declaredServiceName = extractServiceName(path.getBackend());
        ResolvedUpstreamSet resolved = resolveUpstreamSet(path.getBackend(), namespace, annotations);
        String backendServiceName = Objects.nonNull(declaredServiceName)
                ? declaredServiceName : resolved.serviceName();
        if (resolved.upstreams().isEmpty() && !defaultUpstream.upstreams().isEmpty()) {
            resolved = defaultUpstream;
            if (Objects.isNull(declaredServiceName)) {
                backendServiceName = defaultUpstream.serviceName();
            }
        }
        selectorData.setHandle(GsonUtils.getInstance().toJson(resolved.upstreams()));
        RuleData ruleData = buildDivideRuleData(pathPath, conditionList, annotations);
        return new IngressConfiguration(selectorData, Arrays.asList(ruleData), null,
                resolved.discoveryUpstreams(), backendServiceName);
    }

    private List<ConditionData> buildPathConditions(final ConditionData hostCondition,
                                                    final String pathPath,
                                                    final String pathType) {
        OperatorEnum operator;
        if ("ImplementationSpecific".equals(pathType)) {
            operator = OperatorEnum.MATCH;
        } else if ("Prefix".equals(pathType)) {
            operator = OperatorEnum.STARTS_WITH;
        } else if ("Exact".equals(pathType)) {
            operator = OperatorEnum.EQ;
        } else {
            LOG.info("Invalid path type, set it with match operator");
            operator = OperatorEnum.MATCH;
        }
        ConditionData pathCondition = new ConditionData();
        pathCondition.setOperator(operator.getAlias());
        pathCondition.setParamType(ParamTypeEnum.URI.getName());
        pathCondition.setParamValue(pathPath);
        List<ConditionData> conditionList = new ArrayList<>(2);
        if (Objects.nonNull(hostCondition)) {
            conditionList.add(hostCondition);
        }
        conditionList.add(pathCondition);
        return conditionList;
    }

    private RuleData buildDivideRuleData(final String pathPath,
                                         final List<ConditionData> conditionList,
                                         final Map<String, String> annotations) {
        DivideRuleHandle divideRuleHandle = new DivideRuleHandle();
        if (Objects.nonNull(annotations)) {
            divideRuleHandle.setLoadBalance(annotations.getOrDefault(IngressConstants.LOADBALANCER_ANNOTATION_KEY, LoadBalanceEnum.RANDOM.getName()));
            divideRuleHandle.setRetry(Integer.parseInt(annotations.getOrDefault(IngressConstants.RETRY_ANNOTATION_KEY, "3")));
            divideRuleHandle.setTimeout(Long.parseLong(annotations.getOrDefault(IngressConstants.TIMEOUT_ANNOTATION_KEY, "3000")));
            divideRuleHandle.setHeaderMaxSize(Long.parseLong(annotations.getOrDefault(IngressConstants.HEADER_MAX_SIZE_ANNOTATION_KEY, "10240")));
            divideRuleHandle.setRequestMaxSize(Long.parseLong(annotations.getOrDefault(IngressConstants.REQUEST_MAX_SIZE_ANNOTATION_KEY, "102400")));
        }
        return RuleData.builder()
                .name(pathPath)
                .pluginName(PluginEnum.DIVIDE.getName())
                .matchMode(MatchModeEnum.AND.getCode())
                .conditionDataList(conditionList)
                .handle(GsonUtils.getInstance().toJson(divideRuleHandle))
                .logged(false)
                .enabled(true).build();
    }

    private ResolvedUpstreamSet resolveUpstreamSet(final V1IngressBackend backend, final String namespace,
                                                   final Map<String, String> annotations) {
        String serviceName = extractServiceName(backend);
        if (Objects.isNull(serviceName)) {
            return ResolvedUpstreamSet.EMPTY;
        }
        V1IngressServiceBackend serviceBackend = backend.getService();
        IngressBackendPort backendPort = IngressBackendPort.from(serviceBackend.getPort());
        if (Objects.isNull(backendPort)) {
            return new ResolvedUpstreamSet(serviceName, Collections.emptyList(), null);
        }
        V1Service service = findService(namespace, serviceName);
        ServiceEndpointSnapshot snapshot = endpointDiscovery.resolve(namespace, serviceName, service);
        if (snapshot.endpoints().isEmpty()) {
            LOG.info("Endpoints {} not found for divide upstream", serviceName);
            return new ResolvedUpstreamSet(serviceName, Collections.emptyList(), null);
        }
        List<ResolvedEndpoint> matched = snapshot.selectForIngressPort(service, backendPort,
                ServiceEndpointSnapshot.DEFAULT_PROTOCOL);
        return buildUpstreamSet(serviceName, matched, annotations);
    }

    private ResolvedUpstreamSet buildUpstreamSet(final String serviceName,
                                                 final List<ResolvedEndpoint> matched,
                                                 final Map<String, String> annotations) {
        if (matched.isEmpty()) {
            return new ResolvedUpstreamSet(serviceName, Collections.emptyList(), null);
        }
        boolean hasRichMetadata = DiscoveryUpstreamConverter.hasLifecycleMetadata(matched);
        List<DivideUpstream> upstreams = new ArrayList<>();
        List<DiscoveryUpstreamData> discoveryUpstreams = hasRichMetadata ? new ArrayList<>(matched.size()) : null;
        int routableIndex = 0;
        for (ResolvedEndpoint endpoint : matched) {
            String protocol = IngressUtils.getUpstreamProtocol(annotations, routableIndex, DEFAULT_PROTOCOL);
            if (endpoint.routable()) {
                DivideUpstream upstream = new DivideUpstream();
                upstream.setUpstreamUrl(endpoint.authority());
                upstream.setWeight(DEFAULT_WEIGHT);
                upstream.setProtocol(protocol);
                upstream.setWarmup(0);
                upstream.setStatus(true);
                upstream.setUpstreamHost("");
                upstreams.add(upstream);
                routableIndex++;
            }
            if (Objects.nonNull(discoveryUpstreams)) {
                discoveryUpstreams.add(DiscoveryUpstreamConverter.toDiscoveryUpstream(
                        endpoint, protocol, DEFAULT_WEIGHT));
            }
        }
        return new ResolvedUpstreamSet(serviceName, upstreams, discoveryUpstreams);
    }

    private String extractServiceName(final V1IngressBackend backend) {
        return Objects.nonNull(backend) && Objects.nonNull(backend.getService())
                ? backend.getService().getName() : null;
    }

    private IngressConfiguration getDefaultRouteConfig(final ResolvedUpstreamSet divideUpstream, final Map<String, String> annotations) {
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
                .pluginName(PluginEnum.DIVIDE.getName())
                .pluginId(String.valueOf(PluginEnum.DIVIDE.getCode()))
                .logged(false)
                .continued(true)
                .matchMode(MatchModeEnum.AND.getCode())
                .type(SelectorTypeEnum.FULL_FLOW.getCode()).build();

        DivideRuleHandle divideRuleHandle = new DivideRuleHandle();
        if (Objects.nonNull(annotations)) {
            divideRuleHandle.setLoadBalance(annotations.getOrDefault(IngressConstants.LOADBALANCER_ANNOTATION_KEY, LoadBalanceEnum.RANDOM.getName()));
            divideRuleHandle.setRetry(Integer.parseInt(annotations.getOrDefault(IngressConstants.RETRY_ANNOTATION_KEY, "3")));
            divideRuleHandle.setTimeout(Long.parseLong(annotations.getOrDefault(IngressConstants.TIMEOUT_ANNOTATION_KEY, "3000")));
            divideRuleHandle.setHeaderMaxSize(Long.parseLong(annotations.getOrDefault(IngressConstants.HEADER_MAX_SIZE_ANNOTATION_KEY, "10240")));
            divideRuleHandle.setRequestMaxSize(Long.parseLong(annotations.getOrDefault(IngressConstants.REQUEST_MAX_SIZE_ANNOTATION_KEY, "102400")));
        }
        final RuleData ruleData = RuleData.builder()
                .selectorId(IngressConstants.ID)
                .pluginName(PluginEnum.DIVIDE.getName())
                .name("default-rule")
                .matchMode(MatchModeEnum.AND.getCode())
                .conditionDataList(Collections.singletonList(conditionData))
                .handle(GsonUtils.getInstance().toJson(divideRuleHandle))
                .logged(false)
                .enabled(true)
                .sort(Integer.MAX_VALUE).build();

        return new IngressConfiguration(selectorData, Arrays.asList(ruleData), null,
                divideUpstream.discoveryUpstreams(), divideUpstream.serviceName());
    }

    private V1Service findService(final String namespace, final String serviceName) {
        Lister<V1Service> nsLister = Objects.nonNull(serviceLister) ? serviceLister.namespace(namespace) : null;
        return Objects.nonNull(nsLister) ? nsLister.get(serviceName) : null;
    }

    private record ResolvedUpstreamSet(String serviceName,
                                       List<DivideUpstream> upstreams,
                                       List<DiscoveryUpstreamData> discoveryUpstreams) {

        private static final ResolvedUpstreamSet EMPTY = new ResolvedUpstreamSet(null, Collections.emptyList(), null);
    }
}
