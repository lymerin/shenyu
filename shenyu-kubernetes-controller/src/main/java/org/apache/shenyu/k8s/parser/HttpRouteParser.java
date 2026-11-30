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

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServiceBackendPort;
import io.kubernetes.client.util.generic.dynamic.DynamicKubernetesObject;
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
import org.apache.shenyu.k8s.common.GatewayApiConstants;
import org.apache.shenyu.k8s.common.IngressBackendPort;
import org.apache.shenyu.k8s.common.IngressConfiguration;
import org.apache.shenyu.k8s.common.JsonFields;
import org.apache.shenyu.k8s.common.ReferenceGrants;
import org.apache.shenyu.k8s.common.ShenyuMemoryConfig;
import org.apache.shenyu.k8s.discovery.DiscoveryUpstreamConverter;
import org.apache.shenyu.k8s.discovery.LegacyEndpointsDiscovery;
import org.apache.shenyu.k8s.discovery.ResolvedEndpoint;
import org.apache.shenyu.k8s.discovery.ServiceEndpointDiscovery;
import org.apache.shenyu.k8s.discovery.ServiceEndpointSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parses an HTTPRoute into ShenYu divide selectors/rules; pure, no cache or data-plane
 * side effects. Match precedence follows the spec (hostname, path, method presence, header
 * count, query count, first rule) and is encoded in the selector sort; because the data
 * plane prefers the matching selector with the most conditions before comparing sort
 * ({@code AbstractShenyuPlugin#matchSelector}), every selector's condition list is
 * padded to a fixed length with always-true duplicates so the sort alone decides. The
 * traffic share of invalid weighted backendRefs goes to a loopback fail-target upstream:
 * the connection is refused instantly, so the request fails with a 500 instead of
 * re-flowing onto healthy backends.
 */
public class HttpRouteParser {

    private static final Logger LOG = LoggerFactory.getLogger(HttpRouteParser.class);

    private static final Pattern DURATION = Pattern.compile("(?:[0-9]{1,5}(?:ms|h|m|s)){1,4}");

    private static final Pattern COMPONENT = Pattern.compile("([0-9]{1,5})(ms|h|m|s)");

    private static final String ID_PREFIX = "gwapi-";

    private static final String NO_HOSTNAME_PLACEHOLDER = "_";

    /** Base of the packed precedence sort (hostname 3b, path 11b, method 1b, headers 4b, query 4b, rule index 4b); lower sort wins. */
    private static final int SORT_PRECEDENCE_BASE = 1 << 28;

    /** Condition-list length selectors are padded to, defeating the data plane's count-first tie-breaking. */
    private static final int CONDITION_COUNT_FLOOR = 16;

    /** Loopback port 1 has no listener in the pod: connections are refused instantly, failing the invalid share with a 500. */
    private static final String FAIL_TARGET_URL = "127.0.0.1:1";

    private static final String HTTP_PROTOCOL = "http://";

    private final ServiceEndpointDiscovery endpointDiscovery;

    private final Lister<V1Service> serviceLister;

    private final Lister<DynamicKubernetesObject> referenceGrantLister;

    /**
     * Create an HTTPRoute parser backed by a legacy {@link V1Endpoints} lister.
     *
     * @param endpointsLister endpoints lister
     * @param serviceLister service lister
     * @param referenceGrantLister ReferenceGrant lister
     */
    public HttpRouteParser(final Lister<V1Endpoints> endpointsLister,
                           final Lister<V1Service> serviceLister,
                           final Lister<DynamicKubernetesObject> referenceGrantLister) {
        this(new LegacyEndpointsDiscovery(endpointsLister), serviceLister, referenceGrantLister);
    }

    /**
     * Create an HTTPRoute parser backed by the unified {@link ServiceEndpointDiscovery}.
     *
     * @param endpointDiscovery endpoint discovery abstraction (EndpointSlice or legacy Endpoints)
     * @param serviceLister service lister
     * @param referenceGrantLister ReferenceGrant lister
     */
    public HttpRouteParser(final ServiceEndpointDiscovery endpointDiscovery,
                           final Lister<V1Service> serviceLister,
                           final Lister<DynamicKubernetesObject> referenceGrantLister) {
        this.endpointDiscovery = Objects.requireNonNull(endpointDiscovery, "endpointDiscovery must not be null");
        this.serviceLister = serviceLister;
        this.referenceGrantLister = referenceGrantLister;
    }

    /**
     * Whether the underlying backend discovery cache has completed initial sync.
     *
     * @return true when synced
     */
    public boolean isDiscoverySynced() {
        return endpointDiscovery.hasSynced();
    }

    /**
     * Parse the HTTPRoute into a ShenYu config snapshot.
     * @param httpRoute the route object
     * @param hostnames effective hostnames (route × listener intersection); empty means "any host"
     * @return the parsed config, never null
     */
    public ShenyuMemoryConfig parse(final DynamicKubernetesObject httpRoute, final List<String> hostnames) {
        ShenyuMemoryConfig res = new ShenyuMemoryConfig();
        String namespace = Objects.requireNonNull(httpRoute.getMetadata()).getNamespace();
        String routeName = httpRoute.getMetadata().getName();
        List<IngressConfiguration> routeConfigList = new ArrayList<>();
        res.setRouteConfigList(routeConfigList);

        JsonObject spec = JsonFields.getJsonObject(httpRoute.getRaw(), "spec");
        if (Objects.nonNull(spec)) {
            JsonArray rules = JsonFields.getJsonArray(spec, "rules");
            ResolveState resolveState = new ResolveState();
            for (int ruleIndex = 0; Objects.nonNull(rules) && ruleIndex < rules.size(); ruleIndex++) {
                if (rules.get(ruleIndex).isJsonObject()) {
                    processRule(rules.get(ruleIndex).getAsJsonObject(), hostnames, namespace, routeName, ruleIndex,
                            routeConfigList, resolveState);
                }
            }
            res.setAllBackendsResolved(!resolveState.anyUnresolved);
            res.setUnresolvedReason(resolveState.reason);
            res.setRuleRejectionMessage(resolveState.rejectionMessage);
            res.setHasUnsupportedFilters(resolveState.unsupportedFilters);
        }
        return res;
    }

    private void processRule(final JsonObject rule, final List<String> hostnames, final String namespace,
                             final String routeName, final int ruleIndex,
                             final List<IngressConfiguration> routeConfigList,
                             final ResolveState resolveState) {
        // Unsupported filters must surface as Accepted=False/UnsupportedValue, never apply partially.
        JsonArray filters = JsonFields.getJsonArray(rule, "filters");
        if (Objects.nonNull(filters) && !filters.isEmpty()) {
            resolveState.unsupportedFilters = true;
            resolveState.reject(ruleIndex, "filters are not supported by ShenYu");
            LOG.warn("HTTPRoute {}/{} rule {} declares filters which are not supported; the rule is not programmed",
                    namespace, routeName, ruleIndex);
            return;
        }

        DivideRuleHandle handle;
        try {
            handle = parseDivideRuleHandle(rule);
        } catch (IllegalArgumentException ex) {
            resolveState.reject(ruleIndex, ex.getMessage());
            return;
        }

        // Without backendRefs there is no ShenYu equivalent; leave requests unmatched.
        JsonArray backendRefs = JsonFields.getJsonArray(rule, "backendRefs");
        if (Objects.isNull(backendRefs) || backendRefs.isEmpty()) {
            return;
        }

        BackendResolveResult result = parseBackendRefs(backendRefs, namespace, routeName);
        if (result.unresolvedCount > 0) {
            resolveState.anyUnresolved = true;
            if (Objects.isNull(resolveState.reason)) {
                resolveState.reason = result.unresolvedReason;
            }
            LOG.warn("HTTPRoute {}/{} rule {} has {} unresolved backendRef(s)",
                    namespace, routeName, ruleIndex, result.unresolvedCount);
        }

        // All backends valid with weight 0: removed from rotation, nothing to program.
        if (result.upstreams.isEmpty()) {
            return;
        }
        emitRuleSelectors(rule, hostnames, namespace, routeName, ruleIndex, routeConfigList, result, handle);
    }

    /**
     * Fan the rule out into selectors/rules: one selector per (hostname, match) pair, all
     * sharing the rule's upstream list.
     */
    private void emitRuleSelectors(final JsonObject rule, final List<String> hostnames, final String namespace,
                                   final String routeName, final int ruleIndex,
                                   final List<IngressConfiguration> routeConfigList,
                                   final BackendResolveResult backendResult, final DivideRuleHandle handle) {
        // One selector per hostname: AND semantics cannot express "any of these hostnames".
        JsonArray matches = JsonFields.getJsonArray(rule, "matches");
        if (Objects.nonNull(matches) && !matches.isEmpty()) {
            for (int matchIndex = 0; matchIndex < matches.size(); matchIndex++) {
                if (!matches.get(matchIndex).isJsonObject()) {
                    continue;
                }
                JsonObject match = matches.get(matchIndex).getAsJsonObject();
                List<ConditionData> matchConditions = new ArrayList<>();
                appendMatchConditions(matchConditions, match);
                if (hostnames.isEmpty()) {
                    addSelectorRule(routeConfigList, namespace, routeName, ruleIndex, null,
                            matchIndex, selectorSort(null, match, ruleIndex), matchConditions, backendResult, handle);
                } else {
                    for (String hostname : hostnames) {
                        addSelectorRule(routeConfigList, namespace, routeName, ruleIndex,
                                hostname, matchIndex, selectorSort(hostname, match, ruleIndex),
                                composeConditions(hostname, matchConditions), backendResult, handle);
                    }
                }
            }
        } else {
            // Spec: a rule without matches matches everything, like PathPrefix /
            JsonObject noMatch = new JsonObject();
            if (hostnames.isEmpty()) {
                addSelectorRule(routeConfigList, namespace, routeName, ruleIndex, null,
                        0, selectorSort(null, noMatch, ruleIndex), new ArrayList<>(), backendResult, handle);
            } else {
                for (String hostname : hostnames) {
                    addSelectorRule(routeConfigList, namespace, routeName, ruleIndex,
                            hostname, 0, selectorSort(hostname, noMatch, ruleIndex),
                            composeConditions(hostname, new ArrayList<>()), backendResult, handle);
                }
            }
        }
    }

    private void addSelectorRule(final List<IngressConfiguration> routeConfigList,
                                 final String namespace, final String routeName, final int ruleIndex,
                                 final String hostname, final int matchIndex, final int sort,
                                 final List<ConditionData> conditions, final BackendResolveResult backendResult,
                                 final DivideRuleHandle handle) {
        // A CUSTOM_FLOW selector with no conditions never matches; match-all fills the gap.
        if (conditions.isEmpty()) {
            conditions.add(matchAllCondition());
        }
        String selectorId = deterministicSelectorId(namespace, routeName, ruleIndex, hostname, matchIndex);
        String ruleId = deterministicRuleId(selectorId, matchIndex);
        String hostComponent = Objects.isNull(hostname) ? "" : "-" + hostname;
        String selectorName = routeName + "-rule-" + ruleIndex + hostComponent + "-m" + matchIndex;
        // Only the selector is padded: rules compete only within their own selector, so padding them would add nothing.
        SelectorData selectorData = buildSelectorData(selectorId, selectorName, sort,
                padToConditionFloor(conditions), backendResult.upstreams);
        RuleData ruleData = buildRuleData(ruleId, selectorId, selectorName, conditions, handle);
        routeConfigList.add(new IngressConfiguration(selectorData, List.of(ruleData), null,
                backendResult.discoveryUpstreams));
    }

    /** Pad to the fixed condition count so the precedence-encoded sort alone decides (see class javadoc). */
    private List<ConditionData> padToConditionFloor(final List<ConditionData> conditions) {
        if (conditions.size() >= CONDITION_COUNT_FLOOR) {
            return conditions;
        }
        List<ConditionData> padded = new ArrayList<>(conditions);
        while (padded.size() < CONDITION_COUNT_FLOOR) {
            padded.add(matchAllCondition());
        }
        return padded;
    }

    /** Every request path starts with '/', so this condition matches all requests. */
    private ConditionData matchAllCondition() {
        ConditionData condition = new ConditionData();
        condition.setParamType(ParamTypeEnum.URI.getName());
        condition.setOperator(OperatorEnum.STARTS_WITH.getAlias());
        condition.setParamValue("/");
        return condition;
    }

    private List<ConditionData> composeConditions(final String hostname,
                                                  final List<ConditionData> matchConditions) {
        List<ConditionData> conditions = new ArrayList<>();
        conditions.add(buildHostnameCondition(hostname));
        conditions.addAll(matchConditions);
        return conditions;
    }

    /** Deterministic ID: a resync upserts instead of delete-then-create on the data plane. */
    private String deterministicSelectorId(final String namespace, final String routeName, final int ruleIndex,
                                           final String hostname, final int matchIndex) {
        String hostComponent = Objects.isNull(hostname) ? NO_HOSTNAME_PLACEHOLDER : hostname;
        String key = namespace + "/" + routeName + "/r" + ruleIndex + "/h" + hostComponent + "/m" + matchIndex;
        return ID_PREFIX + UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8));
    }

    /** Derive a deterministic rule ID from its parent selector ID; stays under varchar(128). */
    private String deterministicRuleId(final String selectorId, final int matchIndex) {
        return selectorId + "/rule-m" + matchIndex;
    }

    /** Exact hostnames use EQ; a wildcard is a multi-label suffix match, expressible only as REGEX. */
    private ConditionData buildHostnameCondition(final String hostname) {
        ConditionData condition = new ConditionData();
        condition.setParamType(ParamTypeEnum.DOMAIN.getName());
        if (hostname.startsWith("*.")) {
            String suffix = hostname.substring(2).replace(".", "\\.");
            condition.setOperator(OperatorEnum.REGEX.getAlias());
            condition.setParamValue("^([^.]+\\.)+" + suffix + "$");
        } else {
            condition.setOperator(OperatorEnum.EQ.getAlias());
            condition.setParamValue(hostname);
        }
        return condition;
    }

    private SelectorData buildSelectorData(final String selectorId, final String selectorName, final int sort,
                                           final List<ConditionData> conditions, final List<DivideUpstream> upstreamList) {
        return SelectorData.builder()
                .id(selectorId)
                .pluginId(String.valueOf(PluginEnum.DIVIDE.getCode()))
                .pluginName(PluginEnum.DIVIDE.getName())
                .name(selectorName)
                .sort(sort)
                .matchMode(MatchModeEnum.AND.getCode())
                .type(SelectorTypeEnum.CUSTOM_FLOW.getCode())
                .enabled(true)
                .logged(false)
                .continued(true)
                .conditionList(conditions)
                .handle(GsonUtils.getInstance().toJson(upstreamList))
                .build();
    }

    private static DivideRuleHandle parseDivideRuleHandle(final JsonObject rule) {
        DivideRuleHandle handle = new DivideRuleHandle();
        handle.setLoadBalance(LoadBalanceEnum.RANDOM.getName());
        handle.setRetry(3);
        handle.setTimeout(3000L);
        if (rule.has("timeouts")) {
            JsonObject timeouts = JsonFields.getJsonObject(rule, "timeouts");
            if (Objects.isNull(timeouts)) {
                throw new IllegalArgumentException("timeouts must be an object");
            }
            Long request = durationMillis(timeouts, "request");
            Long backend = durationMillis(timeouts, "backendRequest");
            if (Objects.nonNull(request) || Objects.nonNull(backend)) {
                if (Objects.nonNull(request) && request > 0 && Objects.nonNull(backend) && backend > request) {
                    throw new IllegalArgumentException("timeouts.backendRequest exceeds timeouts.request");
                }
                handle.setRequestTimeout(Objects.requireNonNullElse(request, 0L));
                handle.setTimeout(Objects.requireNonNullElse(backend, 3000L));
            }
        }
        return handle;
    }

    private static Long durationMillis(final JsonObject timeouts, final String key) {
        if (!timeouts.has(key)) {
            return null;
        }
        JsonElement field = timeouts.get(key);
        if (!field.isJsonPrimitive() || !field.getAsJsonPrimitive().isString() || !DURATION.matcher(field.getAsString()).matches()) {
            throw new IllegalArgumentException("timeouts." + key + " must be a Gateway API duration");
        }
        Matcher parts = COMPONENT.matcher(field.getAsString());
        long millis = 0;
        while (parts.find()) {
            long multiplier = switch (parts.group(2)) {
                case "h" -> 3600000L;
                case "m" -> 60000L;
                case "s" -> 1000L;
                default -> 1L;
            };
            millis += Long.parseLong(parts.group(1)) * multiplier;
        }
        return millis;
    }

    private RuleData buildRuleData(final String ruleId, final String selectorId,
                                   final String selectorName, final List<ConditionData> conditions, final DivideRuleHandle handle) {
        return RuleData.builder()
                .id(ruleId)
                .selectorId(selectorId)
                .name(selectorName)
                .pluginName(PluginEnum.DIVIDE.getName())
                .sort(1)
                .matchMode(MatchModeEnum.AND.getCode())
                .conditionDataList(conditions)
                .handle(GsonUtils.getInstance().toJson(handle))
                .logged(false)
                .enabled(true)
                .build();
    }

    /** Resolve backendRefs to upstream addresses; non-Service kinds, unauthorized cross-namespace refs and missing Endpoints stay unresolved (ResolvedRefs=False). */
    private BackendResolveResult parseBackendRefs(final JsonArray backendRefs, final String namespace,
                                                  final String routeName) {
        List<ResolvedBackend> backends = new ArrayList<>();
        List<ResolvedEndpoint> nonRoutable = new ArrayList<>();
        int unresolvedCount = 0;
        int invalidWeightedShare = 0;
        String unresolvedReason = null;
        for (JsonElement element : backendRefs) {
            if (!element.isJsonObject()) {
                continue;
            }
            BackendRefOutcome outcome = resolveBackendRef(element.getAsJsonObject(), namespace, routeName);
            nonRoutable.addAll(outcome.nonRoutable);
            if (Objects.nonNull(outcome.unresolvedReason)) {
                unresolvedCount++;
                invalidWeightedShare += Math.max(0, outcome.declaredWeight);
                if (Objects.isNull(unresolvedReason)) {
                    unresolvedReason = outcome.unresolvedReason;
                }
                continue;
            }
            backends.add(new ResolvedBackend(outcome.declaredWeight, outcome.endpoints, false));
        }
        // One fail-target entry with exactly the invalid share keeps the split proportional.
        if (invalidWeightedShare > 0) {
            backends.add(new ResolvedBackend(invalidWeightedShare, List.of(), true));
        }
        return buildBackendResult(backends, nonRoutable, unresolvedCount, unresolvedReason);
    }

    /** Spread declared weights over routable endpoints with one common scale factor, carrying draining/notReady entries for lifecycle tracking. */
    private BackendResolveResult buildBackendResult(final List<ResolvedBackend> backends,
                                                    final List<ResolvedEndpoint> nonRoutable,
                                                    final int unresolvedCount,
                                                    final String unresolvedReason) {
        long scale = computeWeightScale(backends);
        List<DivideUpstream> upstreams = new ArrayList<>();
        List<DiscoveryUpstreamData> discoveryUpstreams = new ArrayList<>();
        boolean hasRichMetadata = !nonRoutable.isEmpty();
        for (ResolvedBackend backend : backends) {
            int count = backend.failTarget ? 1 : backend.endpoints.size();
            if (count == 0) {
                continue;
            }
            int perEndpointWeight = Math.max(1, (int) Math.min(Integer.MAX_VALUE,
                    Math.round(backend.declaredWeight * (double) scale / count)));
            if (backend.failTarget) {
                upstreams.add(newDivideUpstream(FAIL_TARGET_URL, perEndpointWeight));
                discoveryUpstreams.add(DiscoveryUpstreamConverter.syntheticUpstream(
                        FAIL_TARGET_URL, HTTP_PROTOCOL, perEndpointWeight));
                continue;
            }
            if (DiscoveryUpstreamConverter.hasLifecycleMetadata(backend.endpoints)) {
                hasRichMetadata = true;
            }
            for (ResolvedEndpoint endpoint : backend.endpoints) {
                upstreams.add(newDivideUpstream(endpoint.authority(), perEndpointWeight));
                discoveryUpstreams.add(DiscoveryUpstreamConverter.toDiscoveryUpstream(
                        endpoint, HTTP_PROTOCOL, perEndpointWeight));
            }
        }
        for (ResolvedEndpoint endpoint : nonRoutable) {
            discoveryUpstreams.add(DiscoveryUpstreamConverter.toDiscoveryUpstream(endpoint, HTTP_PROTOCOL, 1));
        }
        return new BackendResolveResult(upstreams, hasRichMetadata ? discoveryUpstreams : null,
                unresolvedCount, unresolvedReason);
    }

    private long computeWeightScale(final List<ResolvedBackend> backends) {
        long scale = 1;
        for (ResolvedBackend backend : backends) {
            int count = backend.failTarget ? 1 : backend.endpoints.size();
            if (count > 0) {
                scale = Math.max(scale, divideRoundingUp(count, backend.declaredWeight));
            }
        }
        return scale;
    }

    private DivideUpstream newDivideUpstream(final String url, final int weight) {
        DivideUpstream upstream = new DivideUpstream();
        upstream.setUpstreamUrl(url);
        upstream.setWeight(weight);
        upstream.setProtocol(HTTP_PROTOCOL);
        upstream.setWarmup(0);
        upstream.setStatus(true);
        upstream.setUpstreamHost("");
        // Constant timestamp keeps the handle json byte-identical for the unchanged-check.
        upstream.setTimestamp(0L);
        return upstream;
    }

    private long divideRoundingUp(final long dividend, final long divisor) {
        return (dividend + divisor - 1) / divisor;
    }

    /** Resolve one backendRef into resolved endpoints or the Gateway API reason of its failure. */
    private BackendRefOutcome resolveBackendRef(final JsonObject backendRef, final String namespace,
                                                final String routeName) {
        String serviceName = JsonFields.getString(backendRef, "name");
        if (Objects.isNull(serviceName)) {
            return BackendRefOutcome.ok(List.of(), List.of(), 0);
        }
        // An omitted weight defaults to 1
        int weight = backendRef.has("weight") && backendRef.get("weight").isJsonPrimitive()
                ? backendRef.get("weight").getAsInt() : 1;
        String backendNamespace = Objects.requireNonNullElse(JsonFields.getString(backendRef, "namespace"), namespace);
        if (!GatewayApiConstants.isServiceRef(backendRef)) {
            LOG.warn("HTTPRoute {}/{} backendRef to group '{}' kind '{}' is not supported, only core Service",
                    namespace, routeName, JsonFields.getString(backendRef, "group"),
                    JsonFields.getString(backendRef, "kind"));
            return BackendRefOutcome.unresolved(GatewayApiConstants.REASON_INVALID_KIND, weight, List.of());
        }
        if (!backendNamespace.equals(namespace)
                && !ReferenceGrants.isGranted(referenceGrantLister, backendNamespace, namespace,
                GatewayApiConstants.CORE_API_GROUP, GatewayApiConstants.SERVICE_KIND, serviceName)) {
            LOG.warn("HTTPRoute {}/{} backendRef to Service {}/{} is not permitted by a ReferenceGrant",
                    namespace, routeName, backendNamespace, serviceName);
            return BackendRefOutcome.unresolved(GatewayApiConstants.REASON_REF_NOT_PERMITTED, weight, List.of());
        }
        return resolveServiceEndpoints(backendRef, backendNamespace, serviceName, weight);
    }

    private BackendRefOutcome resolveServiceEndpoints(final JsonObject backendRef, final String backendNamespace,
                                                      final String serviceName, final int weight) {
        V1Service service = serviceLister.namespace(backendNamespace).get(serviceName);
        ServiceEndpointSnapshot snapshot = endpointDiscovery.resolve(backendNamespace, serviceName, service);
        if (snapshot.endpoints().isEmpty()) {
            LOG.warn("Cannot find endpoints for service {}/{}", backendNamespace, serviceName);
            return BackendRefOutcome.unresolved(GatewayApiConstants.REASON_BACKEND_NOT_FOUND, weight, List.of());
        }
        Long portValue = JsonFields.getLong(backendRef, "port");
        IngressBackendPort backendPort = Objects.nonNull(portValue)
                ? IngressBackendPort.from(new V1ServiceBackendPort().number(portValue.intValue())) : null;
        List<ResolvedEndpoint> matched = selectBackendEndpoints(snapshot, service, backendPort);
        List<ResolvedEndpoint> routable = matched.stream().filter(ResolvedEndpoint::routable).toList();
        List<ResolvedEndpoint> nonRoutable = matched.stream().filter(endpoint -> !endpoint.routable()).toList();
        if (routable.isEmpty()) {
            return BackendRefOutcome.unresolved(GatewayApiConstants.REASON_BACKEND_NOT_FOUND, weight, nonRoutable);
        }
        // Spec: weight 0 removes the backend from rotation.
        if (weight == 0) {
            return BackendRefOutcome.ok(List.of(), List.of(), 0);
        }
        return BackendRefOutcome.ok(routable, nonRoutable, weight);
    }

    private List<ResolvedEndpoint> selectBackendEndpoints(final ServiceEndpointSnapshot snapshot,
                                                          final V1Service service,
                                                          final IngressBackendPort backendPort) {
        List<ResolvedEndpoint> matched = snapshot.selectForPort(service, backendPort,
                ServiceEndpointSnapshot.DEFAULT_PROTOCOL);
        if (!matched.isEmpty() || Objects.nonNull(service)) {
            return matched;
        }
        // Without a cached Service, fall back to a single-endpoint-port heuristic; ambiguity stays BackendNotFound.
        Set<Integer> distinctPorts = new LinkedHashSet<>();
        for (ResolvedEndpoint endpoint : snapshot.endpoints()) {
            if (ServiceEndpointSnapshot.DEFAULT_PROTOCOL.equals(endpoint.protocol()) && endpoint.port() > 0) {
                distinctPorts.add(endpoint.port());
            }
        }
        if (distinctPorts.size() == 1) {
            return snapshot.selectForPort(null,
                    IngressBackendPort.from(new V1ServiceBackendPort().number(distinctPorts.iterator().next())),
                    ServiceEndpointSnapshot.DEFAULT_PROTOCOL);
        }
        return List.of();
    }

    private void appendMatchConditions(final List<ConditionData> conditions, final JsonObject match) {
        JsonObject path = JsonFields.getJsonObject(match, "path");
        String pathValue = JsonFields.getString(path, "value");
        if (Objects.nonNull(pathValue)) {
            ConditionData pathCondition = new ConditionData();
            pathCondition.setParamType(ParamTypeEnum.URI.getName());
            String pathType = JsonFields.getString(path, "type");
            if (Objects.isNull(pathType) || "PathPrefix".equals(pathType)) {
                // Prefixes match on element boundaries (/foo ≠ /foobar); raw startsWith cannot, hence regex.
                pathCondition.setOperator(OperatorEnum.REGEX.getAlias());
                pathCondition.setParamValue(prefixRegex(pathValue));
            } else {
                pathCondition.setOperator(mapPathType(pathType));
                pathCondition.setParamValue(pathValue);
            }
            conditions.add(pathCondition);
        }

        String method = JsonFields.getString(match, "method");
        if (Objects.nonNull(method)) {
            ConditionData methodCondition = new ConditionData();
            methodCondition.setParamType(ParamTypeEnum.REQUEST_METHOD.getName());
            methodCondition.setOperator(OperatorEnum.EQ.getAlias());
            methodCondition.setParamValue(method);
            conditions.add(methodCondition);
        }

        JsonArray headers = JsonFields.getJsonArray(match, "headers");
        if (Objects.nonNull(headers)) {
            for (JsonElement headerElement : headers) {
                if (!headerElement.isJsonObject()) {
                    continue;
                }
                JsonObject header = headerElement.getAsJsonObject();
                ConditionData headerCondition = new ConditionData();
                headerCondition.setParamType(ParamTypeEnum.HEADER.getName());
                headerCondition.setOperator(exactOrRegex(JsonFields.getString(header, "type")));
                headerCondition.setParamName(JsonFields.getString(header, "name"));
                headerCondition.setParamValue(JsonFields.getString(header, "value"));
                conditions.add(headerCondition);
            }
        }

        JsonArray queryParams = JsonFields.getJsonArray(match, "queryParams");
        if (Objects.nonNull(queryParams)) {
            for (JsonElement queryElement : queryParams) {
                if (!queryElement.isJsonObject()) {
                    continue;
                }
                JsonObject queryParam = queryElement.getAsJsonObject();
                ConditionData queryCondition = new ConditionData();
                queryCondition.setParamType(ParamTypeEnum.QUERY.getName());
                queryCondition.setOperator(exactOrRegex(JsonFields.getString(queryParam, "type")));
                queryCondition.setParamName(JsonFields.getString(queryParam, "name"));
                queryCondition.setParamValue(JsonFields.getString(queryParam, "value"));
                conditions.add(queryCondition);
            }
        }
    }

    /** Anchored full-match regex for a prefix: {@code /foo} → {@code ^\Q/foo\E(/.*)?$}; root {@code /} is the catch-all. */
    private String prefixRegex(final String prefix) {
        String stripped = prefix.length() > 1 && prefix.endsWith("/") ? prefix.substring(0, prefix.length() - 1) : prefix;
        if ("/".equals(stripped)) {
            return "^/.*$";
        }
        return "^" + Pattern.quote(stripped) + "(/.*)?$";
    }

    /** Full spec precedence packed into the sort, rule index as the final tie-break; lower sort wins. */
    private int selectorSort(final String hostname, final JsonObject match, final int ruleIndex) {
        int score = hostnameScore(hostname) << 24
                | pathScore(match) << 13
                | (Objects.isNull(JsonFields.getString(match, "method")) ? 0 : 1) << 12
                | matchCount(match, "headers") << 8
                | matchCount(match, "queryParams") << 4
                | 15 - Math.min(ruleIndex, 15);
        return SORT_PRECEDENCE_BASE - score;
    }

    /** Exact beats wildcard, more wildcard suffix labels beat fewer; no hostname sorts below both. */
    private int hostnameScore(final String hostname) {
        if (Objects.isNull(hostname)) {
            return 0;
        }
        if (hostname.startsWith("*.")) {
            return Math.min(hostname.substring(2).split("\\.").length, 6);
        }
        return 7;
    }

    /** Exact beats prefix, longer prefix beats shorter; the 11-bit field covers the CRD's 1024-char path maximum. */
    private int pathScore(final JsonObject match) {
        JsonObject path = JsonFields.getJsonObject(match, "path");
        String pathValue = JsonFields.getString(path, "value");
        if (Objects.isNull(pathValue)) {
            return 0;
        }
        String pathType = JsonFields.getString(path, "type");
        if ("Exact".equals(pathType)) {
            return 2047;
        }
        if ("RegularExpression".equals(pathType)) {
            return 1;
        }
        return 2 + Math.min(pathValue.length() - 1, 2044);
    }

    /** Number of header/query matches (4 bits each, capped), higher is more specific. */
    private int matchCount(final JsonObject match, final String field) {
        JsonArray array = JsonFields.getJsonArray(match, field);
        return Objects.isNull(array) ? 0 : Math.min(array.size(), 15);
    }

    private String mapPathType(final String pathType) {
        if ("Exact".equals(pathType)) {
            return OperatorEnum.EQ.getAlias();
        }
        if ("RegularExpression".equals(pathType)) {
            return OperatorEnum.REGEX.getAlias();
        }
        return OperatorEnum.STARTS_WITH.getAlias();
    }

    /** Regex must map to REGEX: the MATCH judge compares by substring containment, not regex semantics. */
    private String exactOrRegex(final String matchType) {
        return "RegularExpression".equals(matchType) ? OperatorEnum.REGEX.getAlias() : OperatorEnum.EQ.getAlias();
    }

    /** One backendRef outcome: resolved endpoints with declared weight, or the failure reason. */
    private static final class BackendRefOutcome {

        private final List<ResolvedEndpoint> endpoints;

        private final List<ResolvedEndpoint> nonRoutable;

        private final int declaredWeight;

        private final String unresolvedReason;

        private BackendRefOutcome(final List<ResolvedEndpoint> endpoints, final List<ResolvedEndpoint> nonRoutable,
                                  final int declaredWeight, final String unresolvedReason) {
            this.endpoints = endpoints;
            this.nonRoutable = nonRoutable;
            this.declaredWeight = declaredWeight;
            this.unresolvedReason = unresolvedReason;
        }

        static BackendRefOutcome ok(final List<ResolvedEndpoint> endpoints, final List<ResolvedEndpoint> nonRoutable,
                                    final int declaredWeight) {
            return new BackendRefOutcome(endpoints, nonRoutable, declaredWeight, null);
        }

        static BackendRefOutcome unresolved(final String reason, final int declaredWeight,
                                            final List<ResolvedEndpoint> nonRoutable) {
            return new BackendRefOutcome(List.of(), nonRoutable, declaredWeight, reason);
        }
    }

    /** One resolved backendRef: its declared weight and the pod endpoints it fans out to. */
    private static final class ResolvedBackend {

        private final int declaredWeight;

        private final List<ResolvedEndpoint> endpoints;

        private final boolean failTarget;

        ResolvedBackend(final int declaredWeight, final List<ResolvedEndpoint> endpoints, final boolean failTarget) {
            this.declaredWeight = declaredWeight;
            this.endpoints = endpoints;
            this.failTarget = failTarget;
        }
    }

    /** Rule-level result; non-zero unresolvedCount means the reconciler reports ResolvedRefs=False. */
    private static final class BackendResolveResult {

        private final List<DivideUpstream> upstreams;

        private final List<DiscoveryUpstreamData> discoveryUpstreams;

        private final int unresolvedCount;

        private final String unresolvedReason;

        BackendResolveResult(final List<DivideUpstream> upstreams,
                             final List<DiscoveryUpstreamData> discoveryUpstreams,
                             final int unresolvedCount,
                             final String unresolvedReason) {
            this.upstreams = upstreams;
            this.discoveryUpstreams = discoveryUpstreams;
            this.unresolvedCount = unresolvedCount;
            this.unresolvedReason = unresolvedReason;
        }
    }

    /** Backend resolution failures across rules; the first reason becomes the route-level one. */
    private static final class ResolveState {

        private boolean anyUnresolved;

        private String reason;

        private boolean unsupportedFilters;

        private String rejectionMessage;

        private void reject(final int ruleIndex, final String message) {
            if (Objects.isNull(rejectionMessage)) {
                rejectionMessage = "rule " + ruleIndex + ": " + message;
            }
        }
    }
}
