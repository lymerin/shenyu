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

import com.google.common.net.InetAddresses;
import io.kubernetes.client.informer.SharedIndexInformer;
import io.kubernetes.client.informer.cache.Indexer;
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
import io.kubernetes.client.openapi.models.V1OwnerReference;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServiceSpec;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.shenyu.k8s.common.PublishedUpstream;
import org.apache.shenyu.k8s.common.ServicePortUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * Shared {@code discovery.k8s.io/v1} EndpointSlice discovery with legacy {@code core/v1}
 * Endpoints fallback. Resolves per-Service endpoints independently of Gateway API or Ingress
 * route semantics.
 */
public final class ServiceEndpointDiscovery {

    /** Secondary indexer name mapping {@code namespace/serviceName} to its EndpointSlices. */
    public static final String SERVICE_NAME_INDEX = "serviceName";

    /** Standard Kubernetes EndpointSlice label identifying the owning Service name. */
    public static final String SERVICE_NAME_LABEL = "kubernetes.io/service-name";

    private static final Logger LOG = LoggerFactory.getLogger(ServiceEndpointDiscovery.class);

    private static final String ADDRESS_TYPE_IPV4 = "IPv4";

    private static final String ADDRESS_TYPE_IPV6 = "IPv6";

    private static final String CORE_API_VERSION = "v1";

    private static final String SERVICE_KIND = "Service";

    private static final String POD_KIND = "Pod";

    private static final String SLASH = "/";

    private static final int STATE_RANK_ADMITTED = 0;

    private static final int STATE_RANK_NOT_READY = 1;

    private static final int STATE_RANK_DRAINING = 2;

    private static final int MIN_PORT = 1;

    private static final int MAX_PORT = 65535;

    private final Indexer<V1EndpointSlice> endpointSliceIndexer;

    private final Lister<V1Endpoints> endpointsLister;

    /**
     * Create discovery backed by informer caches, registering {@link #SERVICE_NAME_INDEX} if absent.
     *
     * @param endpointSliceInformer EndpointSlice shared informer
     * @param endpointsInformer Endpoints shared informer
     */
    public ServiceEndpointDiscovery(final SharedIndexInformer<V1EndpointSlice> endpointSliceInformer,
                                    final SharedIndexInformer<V1Endpoints> endpointsInformer) {
        registerIndexers(Objects.requireNonNull(endpointSliceInformer, "endpointSliceInformer must not be null"));
        this.endpointSliceIndexer = endpointSliceInformer.getIndexer();
        this.endpointsLister = Objects.isNull(endpointsInformer) ? null : new Lister<>(endpointsInformer.getIndexer());
    }

    /**
     * Create discovery directly over pre-indexed caches.
     *
     * @param endpointSliceIndexer EndpointSlice indexer with {@link #SERVICE_NAME_INDEX} registered
     * @param endpointsLister optional Endpoints lister used only when no slice carries the Service label
     */
    public ServiceEndpointDiscovery(final Indexer<V1EndpointSlice> endpointSliceIndexer,
                                    final Lister<V1Endpoints> endpointsLister) {
        this.endpointSliceIndexer = Objects.requireNonNull(endpointSliceIndexer, "endpointSliceIndexer must not be null");
        this.endpointsLister = endpointsLister;
    }

    /**
     * Register {@link #SERVICE_NAME_INDEX} on the EndpointSlice informer before startup.
     *
     * @param endpointSliceInformer EndpointSlice shared informer
     */
    public static void registerIndexers(final SharedIndexInformer<V1EndpointSlice> endpointSliceInformer) {
        if (!endpointSliceInformer.getIndexer().getIndexers().containsKey(SERVICE_NAME_INDEX)) {
            endpointSliceInformer.addIndexers(Map.of(SERVICE_NAME_INDEX, ServiceEndpointDiscovery::indexEndpointSliceByService));
        }
    }

    /**
     * Build the {@code namespace/serviceName} index key from a slice's metadata and Service label.
     *
     * @param slice EndpointSlice object
     * @return singleton index key list, or empty when namespace or Service label is missing
     */
    public static List<String> indexEndpointSliceByService(final V1EndpointSlice slice) {
        if (Objects.isNull(slice) || Objects.isNull(slice.getMetadata())) {
            return Collections.emptyList();
        }
        V1ObjectMeta metadata = slice.getMetadata();
        String namespace = StringUtils.trimToNull(metadata.getNamespace());
        Map<String, String> labels = metadata.getLabels();
        String serviceName = Objects.isNull(labels) ? null : StringUtils.trimToNull(labels.get(SERVICE_NAME_LABEL));
        if (Objects.isNull(namespace) || Objects.isNull(serviceName)) {
            return Collections.emptyList();
        }
        return List.of(namespace + SLASH + serviceName);
    }

    /**
     * Resolve canonical, sorted endpoints for an existing Kubernetes Service.
     *
     * <p>The {@code binder} is invoked once per slice (or Endpoints subset) with TCP-only ports.
     * Each port's number is either in {@code 1..65535} or {@code null} (an unrestricted TCP
     * wildcard port). Returning {@code null} or a port outside {@code 1..65535} skips that
     * slice/subset. Returned endpoints include {@link EndpointState#ADMITTED},
     * {@link EndpointState#NOT_READY}, and {@link EndpointState#DRAINING}; callers must filter
     * by {@link ServiceEndpoint#state()}.</p>
     *
     * @param service resolved {@link V1Service}
     * @param binder per-slice TCP port binder
     * @return immutable sorted list of resolved endpoints
     */
    public List<ServiceEndpoint> resolve(final V1Service service,
                                         final Function<List<CoreV1EndpointPort>, CoreV1EndpointPort> binder) {
        if (Objects.isNull(service) || Objects.isNull(service.getMetadata()) || Objects.isNull(binder)) {
            return Collections.emptyList();
        }
        String namespace = StringUtils.trimToNull(service.getMetadata().getNamespace());
        String serviceName = StringUtils.trimToNull(service.getMetadata().getName());
        if (Objects.isNull(namespace) || Objects.isNull(serviceName)) {
            return Collections.emptyList();
        }
        List<V1EndpointSlice> slices = endpointSliceIndexer.byIndex(SERVICE_NAME_INDEX, namespace + SLASH + serviceName);
        // Decide authoritative source strictly by label presence before stale-owner or address-family filtering.
        if (CollectionUtils.isNotEmpty(slices)) {
            return resolveFromSlices(service, slices, binder);
        }
        String serviceUid = StringUtils.trimToNull(service.getMetadata().getUid());
        return resolveFromEndpoints(namespace, serviceName, serviceUid, binder);
    }

    private List<ServiceEndpoint> resolveFromSlices(final V1Service service,
                                                    final List<V1EndpointSlice> slices,
                                                    final Function<List<CoreV1EndpointPort>, CoreV1EndpointPort> binder) {
        String serviceUid = StringUtils.trimToNull(service.getMetadata().getUid());
        List<V1EndpointSlice> ownedSlices = new ArrayList<>(slices.size());
        for (V1EndpointSlice slice : slices) {
            if (Objects.nonNull(slice) && !isStaleOwner(slice.getMetadata(), serviceUid)) {
                ownedSlices.add(slice);
            }
        }
        List<V1EndpointSlice> familySlices = selectAddressFamily(service, ownedSlices);
        List<RawCandidate> candidates = new ArrayList<>();
        for (V1EndpointSlice slice : familySlices) {
            collectSliceCandidates(slice, binder, candidates);
        }
        return normalizeAndSort(candidates);
    }

    private void collectSliceCandidates(final V1EndpointSlice slice,
                                        final Function<List<CoreV1EndpointPort>, CoreV1EndpointPort> binder,
                                        final List<RawCandidate> candidates) {
        List<DiscoveryV1EndpointPort> rawPorts = slice.getPorts();
        List<CoreV1EndpointPort> tcpPorts = toCoreTcpPorts(rawPorts);
        if (CollectionUtils.isNotEmpty(rawPorts) && tcpPorts.isEmpty()) {
            return;
        }
        CoreV1EndpointPort boundPort = binder.apply(tcpPorts);
        if (Objects.isNull(boundPort) || !isValidPortNumber(boundPort.getPort())) {
            return;
        }
        if (CollectionUtils.isEmpty(slice.getEndpoints())) {
            return;
        }
        int portNumber = boundPort.getPort();
        String addressType = slice.getAddressType();
        String sliceRef = describeMetadata(slice.getMetadata());
        for (V1Endpoint endpoint : slice.getEndpoints()) {
            appendEndpointCandidates(sliceRef, addressType, endpoint, portNumber, candidates);
        }
    }

    private void appendEndpointCandidates(final String sliceRef,
                                          final String addressType,
                                          final V1Endpoint endpoint,
                                          final int portNumber,
                                          final List<RawCandidate> candidates) {
        if (Objects.isNull(endpoint) || CollectionUtils.isEmpty(endpoint.getAddresses())) {
            return;
        }
        V1EndpointConditions conditions = endpoint.getConditions();
        boolean ready = Objects.isNull(conditions) || !Boolean.FALSE.equals(conditions.getReady());
        boolean terminating = Objects.nonNull(conditions) && Boolean.TRUE.equals(conditions.getTerminating());
        String instanceId = podUid(endpoint.getTargetRef());
        for (String address : endpoint.getAddresses()) {
            if (StringUtils.isBlank(address)) {
                continue;
            }
            String normalized = canonicalSliceAddress(addressType, address);
            if (Objects.nonNull(normalized)) {
                candidates.add(new RawCandidate(normalized, portNumber, instanceId, ready, terminating));
            } else {
                LOG.warn("Skipping invalid or mismatched {} endpoint address '{}' in EndpointSlice {}",
                        addressType, address, sliceRef);
            }
        }
    }

    private List<ServiceEndpoint> resolveFromEndpoints(final String namespace,
                                                       final String serviceName,
                                                       final String serviceUid,
                                                       final Function<List<CoreV1EndpointPort>, CoreV1EndpointPort> binder) {
        if (Objects.isNull(endpointsLister)) {
            return Collections.emptyList();
        }
        V1Endpoints endpoints = endpointsLister.namespace(namespace).get(serviceName);
        if (Objects.isNull(endpoints) || isStaleOwner(endpoints.getMetadata(), serviceUid)
                || CollectionUtils.isEmpty(endpoints.getSubsets())) {
            return Collections.emptyList();
        }
        String endpointsRef = namespace + SLASH + serviceName;
        List<RawCandidate> candidates = new ArrayList<>();
        for (V1EndpointSubset subset : endpoints.getSubsets()) {
            if (Objects.nonNull(subset)) {
                collectSubsetCandidates(endpointsRef, subset, binder, candidates);
            }
        }
        return normalizeAndSort(candidates);
    }

    private void collectSubsetCandidates(final String endpointsRef,
                                         final V1EndpointSubset subset,
                                         final Function<List<CoreV1EndpointPort>, CoreV1EndpointPort> binder,
                                         final List<RawCandidate> candidates) {
        List<CoreV1EndpointPort> rawPorts = subset.getPorts();
        List<CoreV1EndpointPort> tcpPorts = filterTcpPorts(rawPorts);
        if (CollectionUtils.isNotEmpty(rawPorts) && tcpPorts.isEmpty()) {
            return;
        }
        CoreV1EndpointPort boundPort = binder.apply(tcpPorts);
        if (Objects.isNull(boundPort) || !isValidPortNumber(boundPort.getPort())) {
            return;
        }
        int portNumber = boundPort.getPort();
        appendAddressCandidates(endpointsRef, subset.getAddresses(), portNumber, true, candidates);
        appendAddressCandidates(endpointsRef, subset.getNotReadyAddresses(), portNumber, false, candidates);
    }

    private void appendAddressCandidates(final String endpointsRef,
                                         final List<V1EndpointAddress> addresses,
                                         final int portNumber,
                                         final boolean ready,
                                         final List<RawCandidate> candidates) {
        if (CollectionUtils.isEmpty(addresses)) {
            return;
        }
        for (V1EndpointAddress address : addresses) {
            if (Objects.isNull(address) || StringUtils.isBlank(address.getIp())) {
                continue;
            }
            String normalized = canonicalEndpointAddress(address.getIp());
            if (Objects.nonNull(normalized)) {
                candidates.add(new RawCandidate(normalized, portNumber, podUid(address.getTargetRef()), ready, false));
            } else {
                LOG.warn("Skipping invalid endpoint IP '{}' in Endpoints {}", address.getIp(), endpointsRef);
            }
        }
    }

    private static String describeMetadata(final V1ObjectMeta metadata) {
        return Objects.isNull(metadata) ? "<unknown>" : metadata.getNamespace() + SLASH + metadata.getName();
    }

    private static boolean isStaleOwner(final V1ObjectMeta metadata, final String serviceUid) {
        if (Objects.isNull(serviceUid) || Objects.isNull(metadata)) {
            return false;
        }
        List<V1OwnerReference> owners = metadata.getOwnerReferences();
        if (CollectionUtils.isEmpty(owners)) {
            return false;
        }
        boolean hasServiceOwnerWithUid = false;
        for (V1OwnerReference owner : owners) {
            if (!isServiceOwner(owner)) {
                continue;
            }
            String ownerUid = StringUtils.trimToNull(owner.getUid());
            if (Objects.isNull(ownerUid)) {
                continue;
            }
            hasServiceOwnerWithUid = true;
            if (serviceUid.equals(ownerUid)) {
                return false;
            }
        }
        return hasServiceOwnerWithUid;
    }

    private static boolean isServiceOwner(final V1OwnerReference owner) {
        return Objects.nonNull(owner)
                && CORE_API_VERSION.equals(owner.getApiVersion())
                && SERVICE_KIND.equals(owner.getKind());
    }

    private static List<V1EndpointSlice> selectAddressFamily(final V1Service service, final List<V1EndpointSlice> slices) {
        List<V1EndpointSlice> supported = filterSupportedSlices(slices);
        String preferred = preferredIpFamily(service);
        String secondary = ADDRESS_TYPE_IPV4.equals(preferred) ? ADDRESS_TYPE_IPV6 : ADDRESS_TYPE_IPV4;
        String chosen = selectFamily(supported, preferred, secondary);
        if (Objects.isNull(chosen)) {
            return Collections.emptyList();
        }
        List<V1EndpointSlice> result = new ArrayList<>(supported.size());
        for (V1EndpointSlice slice : supported) {
            if (chosen.equals(slice.getAddressType())) {
                result.add(slice);
            }
        }
        return result;
    }

    private static List<V1EndpointSlice> filterSupportedSlices(final List<V1EndpointSlice> slices) {
        List<V1EndpointSlice> supported = new ArrayList<>(slices.size());
        for (V1EndpointSlice slice : slices) {
            String addressType = slice.getAddressType();
            if (isSupportedAddressType(addressType)) {
                supported.add(slice);
            } else {
                V1ObjectMeta metadata = slice.getMetadata();
                LOG.warn("EndpointSlice {}/{} has unsupported addressType '{}', only IPv4 and IPv6 are resolved",
                        Objects.isNull(metadata) ? null : metadata.getNamespace(),
                        Objects.isNull(metadata) ? null : metadata.getName(),
                        addressType);
            }
        }
        return supported;
    }

    private static boolean isSupportedAddressType(final String addressType) {
        return ADDRESS_TYPE_IPV4.equals(addressType) || ADDRESS_TYPE_IPV6.equals(addressType);
    }

    private static String selectFamily(final List<V1EndpointSlice> slices, final String preferred, final String secondary) {
        boolean hasSecondary = false;
        for (V1EndpointSlice slice : slices) {
            String addressType = slice.getAddressType();
            if (preferred.equals(addressType)) {
                return preferred;
            }
            if (secondary.equals(addressType)) {
                hasSecondary = true;
            }
        }
        return hasSecondary ? secondary : null;
    }

    private static String preferredIpFamily(final V1Service service) {
        V1ServiceSpec spec = service.getSpec();
        if (Objects.isNull(spec) || CollectionUtils.isEmpty(spec.getIpFamilies())) {
            return ADDRESS_TYPE_IPV4;
        }
        String first = spec.getIpFamilies().get(0);
        if (ADDRESS_TYPE_IPV4.equals(first) || ADDRESS_TYPE_IPV6.equals(first)) {
            return first;
        }
        return ADDRESS_TYPE_IPV4;
    }

    private static List<CoreV1EndpointPort> toCoreTcpPorts(final List<DiscoveryV1EndpointPort> ports) {
        if (CollectionUtils.isEmpty(ports)) {
            return Collections.emptyList();
        }
        List<CoreV1EndpointPort> result = new ArrayList<>(ports.size());
        for (DiscoveryV1EndpointPort port : ports) {
            if (Objects.nonNull(port) && isValidOrWildcardTcpPort(port.getProtocol(), port.getPort())) {
                result.add(new CoreV1EndpointPort()
                        .name(port.getName())
                        .port(port.getPort())
                        .protocol(port.getProtocol()));
            }
        }
        return result;
    }

    private static List<CoreV1EndpointPort> filterTcpPorts(final List<CoreV1EndpointPort> ports) {
        if (CollectionUtils.isEmpty(ports)) {
            return Collections.emptyList();
        }
        List<CoreV1EndpointPort> result = new ArrayList<>(ports.size());
        for (CoreV1EndpointPort port : ports) {
            if (Objects.nonNull(port) && isValidOrWildcardTcpPort(port.getProtocol(), port.getPort())) {
                result.add(port);
            }
        }
        return result;
    }

    private static boolean isValidPortNumber(final Integer port) {
        return Objects.nonNull(port) && port >= MIN_PORT && port <= MAX_PORT;
    }

    private static boolean isValidOrWildcardTcpPort(final String protocol, final Integer port) {
        return ServicePortUtils.isTcpProtocol(protocol) && (Objects.isNull(port) || isValidPortNumber(port));
    }

    private static String canonicalSliceAddress(final String addressType, final String rawAddress) {
        InetAddress inet = parseIpLiteral(rawAddress);
        if (Objects.isNull(inet)) {
            return null;
        }
        boolean matchesFamily = ADDRESS_TYPE_IPV4.equals(addressType)
                ? inet instanceof Inet4Address
                : inet instanceof Inet6Address;
        return matchesFamily ? InetAddresses.toAddrString(inet) : null;
    }

    private static String canonicalEndpointAddress(final String rawAddress) {
        InetAddress inet = parseIpLiteral(rawAddress);
        return Objects.isNull(inet) ? null : InetAddresses.toAddrString(inet);
    }

    private static InetAddress parseIpLiteral(final String rawAddress) {
        String trimmed = StringUtils.trimToNull(rawAddress);
        if (Objects.isNull(trimmed)) {
            return null;
        }
        String unbracketed = stripBrackets(trimmed);
        // Reject scoped IPv6 literals (%zone): they are host-specific and InetAddresses.forString
        // throws IllegalArgumentException when the named interface does not exist on this host.
        if (Objects.isNull(unbracketed) || unbracketed.indexOf('%') >= 0 || !InetAddresses.isInetAddress(unbracketed)) {
            return null;
        }
        return InetAddresses.forString(unbracketed);
    }

    private static String stripBrackets(final String value) {
        if (value.length() > 2 && value.startsWith("[") && value.endsWith("]")) {
            return StringUtils.trimToNull(value.substring(1, value.length() - 1));
        }
        return value;
    }

    private static String podUid(final V1ObjectReference targetRef) {
        if (Objects.isNull(targetRef) || !POD_KIND.equals(targetRef.getKind())) {
            return null;
        }
        return StringUtils.trimToNull(targetRef.getUid());
    }

    private static List<ServiceEndpoint> normalizeAndSort(final List<RawCandidate> candidates) {
        if (candidates.isEmpty()) {
            return Collections.emptyList();
        }
        // Step 5a: merge duplicate (address, port, instanceId) records using raw conditions.
        Map<RawKey, RawCondition> mergedByInstance = new HashMap<>();
        for (RawCandidate candidate : candidates) {
            RawKey key = new RawKey(candidate.address(), candidate.port(), candidate.instanceId());
            RawCondition condition = new RawCondition(candidate.ready(), candidate.terminating());
            mergedByInstance.merge(key, condition, ServiceEndpointDiscovery::mergeCondition);
        }
        // Step 5b: collapse distinct UIDs sharing the same (address, port).
        Map<AddressPortKey, ServiceEndpoint> winners = new HashMap<>();
        for (Map.Entry<RawKey, RawCondition> entry : mergedByInstance.entrySet()) {
            RawKey key = entry.getKey();
            ServiceEndpoint endpoint = new ServiceEndpoint(key.address(), key.port(), key.instanceId(), toState(entry.getValue()));
            AddressPortKey addressKey = new AddressPortKey(key.address(), key.port());
            winners.merge(addressKey, endpoint, ServiceEndpointDiscovery::choosePreferredEndpoint);
        }
        List<ServiceEndpoint> sorted = new ArrayList<>(winners.values());
        sorted.sort(Comparator.comparing(ServiceEndpoint::address).thenComparingInt(ServiceEndpoint::port));
        return Collections.unmodifiableList(sorted);
    }

    private static RawCondition mergeCondition(final RawCondition left, final RawCondition right) {
        if (left.terminating() != right.terminating()) {
            return left.terminating() ? left : right;
        }
        if (left.terminating()) {
            // Both terminating with disagreeing ready values: pick the conservative non-ready view.
            return !left.ready() ? left : right;
        }
        return left.ready() ? left : right;
    }

    private static EndpointState toState(final RawCondition condition) {
        if (condition.ready()) {
            return EndpointState.ADMITTED;
        }
        return condition.terminating() ? EndpointState.DRAINING : EndpointState.NOT_READY;
    }

    private static ServiceEndpoint choosePreferredEndpoint(final ServiceEndpoint left, final ServiceEndpoint right) {
        int stateOrder = Integer.compare(stateRank(left.state()), stateRank(right.state()));
        if (stateOrder != 0) {
            return stateOrder < 0 ? left : right;
        }
        return PublishedUpstream.compareInstanceId(left.instanceId(), right.instanceId()) <= 0 ? left : right;
    }

    private static int stateRank(final EndpointState state) {
        return switch (state) {
            case ADMITTED -> STATE_RANK_ADMITTED;
            case NOT_READY -> STATE_RANK_NOT_READY;
            case DRAINING -> STATE_RANK_DRAINING;
        };
    }

    private record RawCandidate(String address, int port, String instanceId, boolean ready, boolean terminating) {
    }

    private record RawKey(String address, int port, String instanceId) {
    }

    private record RawCondition(boolean ready, boolean terminating) {
    }

    private record AddressPortKey(String address, int port) {
    }
}
