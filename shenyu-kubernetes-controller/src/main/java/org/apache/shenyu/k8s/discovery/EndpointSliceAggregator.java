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

import io.kubernetes.client.openapi.models.DiscoveryV1EndpointPort;
import io.kubernetes.client.openapi.models.V1Endpoint;
import io.kubernetes.client.openapi.models.V1EndpointConditions;
import io.kubernetes.client.openapi.models.V1EndpointSlice;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1ObjectReference;
import io.kubernetes.client.openapi.models.V1OwnerReference;
import io.kubernetes.client.openapi.models.V1Service;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Pure, stateless aggregator that turns Kubernetes {@code discovery.k8s.io/v1} {@link V1EndpointSlice}
 * objects for one Service into a canonical, deduplicated {@link ServiceEndpointSnapshot}.
 */
public final class EndpointSliceAggregator {

    public static final String SERVICE_NAME_LABEL = "kubernetes.io/service-name";

    private static final String SERVICE_KIND = "Service";

    private static final int MAX_LOGGED_UNSUPPORTED_SLICES = 1024;

    private static final Set<String> LOGGED_UNSUPPORTED_SLICES = ConcurrentHashMap.newKeySet();

    private static final Logger LOG = LoggerFactory.getLogger(EndpointSliceAggregator.class);

    private EndpointSliceAggregator() {
    }

    /**
     * Aggregate EndpointSlices for a single Service into a deterministic immutable snapshot.
     *
     * @param namespace service namespace
     * @param serviceName service name
     * @param slices slices indexed for this Service
     * @param service optional Service object providing {@code ipFamilies}, {@code publishNotReadyAddresses}, and UID
     * @param synced whether the underlying informer has synced
     * @return immutable aggregated snapshot
     */
    public static ServiceEndpointSnapshot aggregate(final String namespace,
                                                    final String serviceName,
                                                    final Collection<V1EndpointSlice> slices,
                                                    final V1Service service,
                                                    final boolean synced) {
        return aggregate(namespace, serviceName, slices, service,
                new AggregationOptions(synced, KubernetesIpFamilyPolicy.PRIMARY));
    }

    /**
     * Aggregate EndpointSlices for a single Service according to explicit aggregation options.
     *
     * @param namespace service namespace
     * @param serviceName service name
     * @param slices slices indexed for this Service
     * @param service optional Service object providing {@code ipFamilies}, {@code publishNotReadyAddresses}, and UID
     * @param options aggregation options controlling sync flag and dual-stack IP family policy
     * @return immutable aggregated snapshot
     */
    public static ServiceEndpointSnapshot aggregate(final String namespace,
                                                    final String serviceName,
                                                    final Collection<V1EndpointSlice> slices,
                                                    final V1Service service,
                                                    final AggregationOptions options) {
        AggregationOptions resolvedOptions = Objects.nonNull(options)
                ? options : new AggregationOptions(false, KubernetesIpFamilyPolicy.PRIMARY);
        if (CollectionUtils.isEmpty(slices)) {
            return new ServiceEndpointSnapshot(namespace, serviceName, resolvedOptions.synced(), List.of());
        }
        String serviceUid = extractServiceUid(service);
        List<V1EndpointSlice> eligibleSlices = new ArrayList<>(slices.size());
        for (V1EndpointSlice slice : slices) {
            if (isEligibleSlice(slice, namespace, serviceName, serviceUid)) {
                eligibleSlices.add(slice);
            }
        }
        List<EndpointAddressFamily> allowedFamilies = resolveAllowedFamilies(
                service, eligibleSlices, resolvedOptions.ipFamilyPolicy());
        boolean publishNotReady = isPublishNotReadyAddresses(service);

        Map<EndpointKey, Map<String, Candidate>> groupedByIdentity = new LinkedHashMap<>();
        for (V1EndpointSlice slice : eligibleSlices) {
            collectSlice(slice, allowedFamilies, publishNotReady, groupedByIdentity);
        }
        List<Candidate> winners = selectWinners(groupedByIdentity);
        List<ResolvedEndpoint> sorted = sortEndpoints(winners, allowedFamilies);
        return new ServiceEndpointSnapshot(namespace, serviceName, resolvedOptions.synced(), sorted);
    }

    private static boolean isEligibleSlice(final V1EndpointSlice slice,
                                           final String namespace,
                                           final String serviceName,
                                           final String serviceUid) {
        if (Objects.isNull(slice)) {
            return false;
        }
        V1ObjectMeta metadata = slice.getMetadata();
        if (isDifferentNamespace(metadata, namespace)) {
            return false;
        }
        if (isOwnedByDifferentService(metadata, serviceName, serviceUid)) {
            LOG.debug("Ignoring EndpointSlice {}/{} owned by a different Service",
                    namespace, Objects.nonNull(metadata) ? metadata.getName() : "");
            return false;
        }
        return true;
    }

    private static boolean isDifferentNamespace(final V1ObjectMeta metadata, final String namespace) {
        if (Objects.isNull(metadata) || Objects.isNull(namespace)) {
            return false;
        }
        String sliceNamespace = metadata.getNamespace();
        return Objects.nonNull(sliceNamespace) && !namespace.equals(sliceNamespace);
    }

    private static boolean isOwnedByDifferentService(final V1ObjectMeta metadata,
                                                     final String serviceName,
                                                     final String serviceUid) {
        if (Objects.isNull(metadata) || CollectionUtils.isEmpty(metadata.getOwnerReferences())) {
            return false;
        }
        for (V1OwnerReference owner : metadata.getOwnerReferences()) {
            if (isDifferentServiceOwner(owner, serviceName, serviceUid)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isDifferentServiceOwner(final V1OwnerReference owner,
                                                   final String serviceName,
                                                   final String serviceUid) {
        if (Objects.isNull(owner) || !SERVICE_KIND.equals(owner.getKind())) {
            return false;
        }
        String ownerUid = owner.getUid();
        if (StringUtils.isNotBlank(serviceUid) && StringUtils.isNotBlank(ownerUid) && !serviceUid.equals(ownerUid)) {
            return true;
        }
        String ownerName = owner.getName();
        return StringUtils.isNotBlank(ownerName) && !Objects.equals(serviceName, ownerName);
    }

    private static void collectSlice(final V1EndpointSlice slice,
                                     final List<EndpointAddressFamily> allowedFamilies,
                                     final boolean publishNotReady,
                                     final Map<EndpointKey, Map<String, Candidate>> groupedByIdentity) {
        EndpointAddressFamily family = EndpointAddressFamily.fromKubernetesValue(slice.getAddressType());
        if (Objects.isNull(family)) {
            logUnsupportedAddressType(slice);
            return;
        }
        if (!allowedFamilies.contains(family) || CollectionUtils.isEmpty(slice.getEndpoints())) {
            return;
        }
        List<DiscoveryV1EndpointPort> rawPorts = slice.getPorts();
        boolean portless = CollectionUtils.isEmpty(rawPorts);
        List<DiscoveryV1EndpointPort> validPorts = portless ? List.of() : extractValidPorts(rawPorts);
        if (!portless && validPorts.isEmpty()) {
            return;
        }
        SliceContext context = new SliceContext(
                family, validPorts, publishNotReady, new SliceMeta(sliceName(slice), sliceCreationTime(slice)), groupedByIdentity);
        for (V1Endpoint endpoint : slice.getEndpoints()) {
            collectEndpoint(endpoint, context, portless);
        }
    }

    private static void logUnsupportedAddressType(final V1EndpointSlice slice) {
        V1ObjectMeta metadata = slice.getMetadata();
        String namespace = Objects.nonNull(metadata) && Objects.nonNull(metadata.getNamespace())
                ? metadata.getNamespace() : "";
        String name = sliceName(slice);
        String key = namespace + "/" + name + ":" + slice.getAddressType();
        if (LOGGED_UNSUPPORTED_SLICES.size() < MAX_LOGGED_UNSUPPORTED_SLICES && LOGGED_UNSUPPORTED_SLICES.add(key)) {
            LOG.warn("Skipping EndpointSlice {}/{} with unsupported addressType '{}'",
                    namespace, name, slice.getAddressType());
        } else {
            LOG.debug("Skipping EndpointSlice {}/{} with unsupported addressType '{}'",
                    namespace, name, slice.getAddressType());
        }
    }

    private static void collectEndpoint(final V1Endpoint endpoint,
                                        final SliceContext context,
                                        final boolean portless) {
        if (Objects.isNull(endpoint) || CollectionUtils.isEmpty(endpoint.getAddresses())) {
            return;
        }
        EndpointConditions conditions = evaluateConditions(endpoint.getConditions(), context.publishNotReady());
        String targetUid = extractTargetUid(endpoint.getTargetRef());
        for (String rawAddress : endpoint.getAddresses()) {
            String normalized = EndpointAddressFamily.normalizeAddress(rawAddress, context.family());
            if (Objects.isNull(normalized)) {
                LOG.warn("Skipping invalid {} address '{}' in EndpointSlice {}",
                        context.family().kubernetesValue(), rawAddress, context.sliceMeta().name());
                continue;
            }
            if (portless) {
                addOrMergePortlessCandidate(normalized, conditions, targetUid, context);
                continue;
            }
            for (DiscoveryV1EndpointPort port : context.ports()) {
                addOrMergeCandidate(normalized, port, conditions, targetUid, context);
            }
        }
    }

    private static void addOrMergePortlessCandidate(final String normalizedAddress,
                                                    final EndpointConditions conditions,
                                                    final String targetUid,
                                                    final SliceContext context) {
        ResolvedEndpoint resolved = new ResolvedEndpoint(
                normalizedAddress, context.family(), 0, null, ServiceEndpointSnapshot.DEFAULT_PROTOCOL,
                conditions.ready(), conditions.serving(), conditions.terminating(),
                conditions.routable(), targetUid);
        EndpointKey key = new EndpointKey(normalizedAddress, 0, ServiceEndpointSnapshot.DEFAULT_PROTOCOL, null);
        String identityGroup = Objects.requireNonNullElse(targetUid, "");
        Candidate candidate = new Candidate(resolved, context.sliceMeta(), conditions.publishNotReady());
        context.groupedByIdentity()
                .computeIfAbsent(key, k -> new LinkedHashMap<>())
                .merge(identityGroup, candidate, EndpointSliceAggregator::mergeSameIdentityCandidate);
    }

    private static void addOrMergeCandidate(final String normalizedAddress,
                                            final DiscoveryV1EndpointPort port,
                                            final EndpointConditions conditions,
                                            final String targetUid,
                                            final SliceContext context) {
        String protocol = ServiceEndpointSnapshot.normalizeProtocol(port.getProtocol());
        String portName = StringUtils.trimToNull(port.getName());
        ResolvedEndpoint resolved = new ResolvedEndpoint(
                normalizedAddress, context.family(), port.getPort(), portName, protocol,
                conditions.ready(), conditions.serving(), conditions.terminating(),
                conditions.routable(), targetUid);
        EndpointKey key = new EndpointKey(normalizedAddress, port.getPort(), protocol, portName);
        String identityGroup = Objects.requireNonNullElse(targetUid, "");
        Candidate candidate = new Candidate(resolved, context.sliceMeta(), conditions.publishNotReady());
        context.groupedByIdentity()
                .computeIfAbsent(key, k -> new LinkedHashMap<>())
                .merge(identityGroup, candidate, EndpointSliceAggregator::mergeSameIdentityCandidate);
    }

    private static List<Candidate> selectWinners(final Map<EndpointKey, Map<String, Candidate>> groupedByIdentity) {
        List<Candidate> winners = new ArrayList<>(groupedByIdentity.size());
        for (Map<String, Candidate> byUid : groupedByIdentity.values()) {
            Candidate best = null;
            for (Candidate candidate : byUid.values()) {
                best = Objects.isNull(best) ? candidate : chooseReplacementCandidate(best, candidate);
            }
            if (Objects.nonNull(best)) {
                winners.add(best);
            }
        }
        return winners;
    }

    private static Candidate mergeSameIdentityCandidate(final Candidate first, final Candidate second) {
        boolean publishNotReady = first.publishNotReady() || second.publishNotReady();
        ResolvedEndpoint merged = mergeSameIdentity(first.endpoint(), second.endpoint(), publishNotReady);
        SliceMeta newerMeta = compareSliceMeta(first.sliceMeta(), second.sliceMeta()) >= 0
                ? first.sliceMeta() : second.sliceMeta();
        return new Candidate(merged, newerMeta, publishNotReady);
    }

    static ResolvedEndpoint mergeDuplicate(final ResolvedEndpoint a, final ResolvedEndpoint b) {
        if (Objects.nonNull(a.targetUid()) && Objects.nonNull(b.targetUid()) && !a.targetUid().equals(b.targetUid())) {
            return compareHealthPriority(a, b) >= 0 ? a : b;
        }
        boolean publishNotReady = (a.routable() && !a.ready()) || (b.routable() && !b.ready());
        return mergeSameIdentity(a, b, publishNotReady);
    }

    private static ResolvedEndpoint mergeSameIdentity(final ResolvedEndpoint a,
                                                      final ResolvedEndpoint b,
                                                      final boolean publishNotReady) {
        boolean terminating = a.terminating() || b.terminating();
        boolean ready = !terminating && (a.ready() || b.ready());
        boolean serving = a.serving() || b.serving();
        boolean routable = !terminating && (ready || publishNotReady);
        String uid = Objects.nonNull(a.targetUid()) ? a.targetUid() : b.targetUid();
        return new ResolvedEndpoint(a.normalizedAddress(), a.addressFamily(), a.port(),
                a.portName(), a.protocol(), ready, serving, terminating, routable, uid);
    }

    private static Candidate chooseReplacementCandidate(final Candidate first, final Candidate second) {
        int healthCmp = compareHealthPriority(first.endpoint(), second.endpoint());
        if (healthCmp != 0) {
            return healthCmp > 0 ? first : second;
        }
        int uidPresenceCmp = Boolean.compare(
                Objects.nonNull(first.endpoint().targetUid()), Objects.nonNull(second.endpoint().targetUid()));
        if (uidPresenceCmp != 0) {
            return uidPresenceCmp > 0 ? first : second;
        }
        int metaCmp = compareSliceMeta(first.sliceMeta(), second.sliceMeta());
        if (metaCmp != 0) {
            return metaCmp > 0 ? first : second;
        }
        String firstUid = Objects.requireNonNullElse(first.endpoint().targetUid(), "");
        String secondUid = Objects.requireNonNullElse(second.endpoint().targetUid(), "");
        return firstUid.compareTo(secondUid) >= 0 ? first : second;
    }

    private static int compareHealthPriority(final ResolvedEndpoint a, final ResolvedEndpoint b) {
        int termCmp = Boolean.compare(!a.terminating(), !b.terminating());
        if (termCmp != 0) {
            return termCmp;
        }
        int routableCmp = Boolean.compare(a.routable(), b.routable());
        if (routableCmp != 0) {
            return routableCmp;
        }
        return Boolean.compare(a.ready(), b.ready());
    }

    private static int compareSliceMeta(final SliceMeta a, final SliceMeta b) {
        if (Objects.nonNull(a.creationTime()) && Objects.nonNull(b.creationTime())) {
            int cmp = a.creationTime().compareTo(b.creationTime());
            if (cmp != 0) {
                return cmp;
            }
        } else if (Objects.nonNull(a.creationTime()) || Objects.nonNull(b.creationTime())) {
            return Objects.nonNull(a.creationTime()) ? 1 : -1;
        }
        return a.name().compareTo(b.name());
    }

    private static EndpointConditions evaluateConditions(final V1EndpointConditions conditions,
                                                         final boolean publishNotReady) {
        boolean ready = Objects.isNull(conditions) || Objects.isNull(conditions.getReady())
                || Boolean.TRUE.equals(conditions.getReady());
        boolean terminating = Objects.nonNull(conditions) && Boolean.TRUE.equals(conditions.getTerminating());
        boolean serving = Objects.isNull(conditions) || Objects.isNull(conditions.getServing())
                ? ready : Boolean.TRUE.equals(conditions.getServing());
        boolean routable = !terminating && (ready || publishNotReady);
        return new EndpointConditions(ready, serving, terminating, routable, publishNotReady);
    }

    private static List<EndpointAddressFamily> resolveAllowedFamilies(final V1Service service,
                                                                      final List<V1EndpointSlice> eligibleSlices,
                                                                      final KubernetesIpFamilyPolicy ipFamilyPolicy) {
        List<EndpointAddressFamily> configured = extractServiceIpFamilies(service);
        if (!configured.isEmpty()) {
            return ipFamilyPolicy == KubernetesIpFamilyPolicy.ALL ? configured : List.of(configured.get(0));
        }
        if (ipFamilyPolicy == KubernetesIpFamilyPolicy.ALL) {
            return List.of(EndpointAddressFamily.IPV4, EndpointAddressFamily.IPV6);
        }
        return inferPrimaryFamilyFromSlices(eligibleSlices);
    }

    private static List<EndpointAddressFamily> extractServiceIpFamilies(final V1Service service) {
        if (Objects.isNull(service) || Objects.isNull(service.getSpec())
                || CollectionUtils.isEmpty(service.getSpec().getIpFamilies())) {
            return List.of();
        }
        List<EndpointAddressFamily> families = new ArrayList<>();
        for (String rawFamily : service.getSpec().getIpFamilies()) {
            EndpointAddressFamily family = EndpointAddressFamily.fromKubernetesValue(rawFamily);
            if (Objects.nonNull(family) && !families.contains(family)) {
                families.add(family);
            }
        }
        return families;
    }

    private static List<EndpointAddressFamily> inferPrimaryFamilyFromSlices(final List<V1EndpointSlice> slices) {
        boolean hasIpv6 = false;
        for (V1EndpointSlice slice : slices) {
            EndpointAddressFamily family = EndpointAddressFamily.fromKubernetesValue(slice.getAddressType());
            if (family == EndpointAddressFamily.IPV4) {
                return List.of(EndpointAddressFamily.IPV4);
            }
            if (family == EndpointAddressFamily.IPV6) {
                hasIpv6 = true;
            }
        }
        return List.of(hasIpv6 ? EndpointAddressFamily.IPV6 : EndpointAddressFamily.IPV4);
    }

    private static List<DiscoveryV1EndpointPort> extractValidPorts(final List<DiscoveryV1EndpointPort> ports) {
        if (CollectionUtils.isEmpty(ports)) {
            return List.of();
        }
        return ports.stream()
                .filter(port -> Objects.nonNull(port) && Objects.nonNull(port.getPort()) && port.getPort() > 0)
                .toList();
    }

    private static List<ResolvedEndpoint> sortEndpoints(final Collection<Candidate> candidates,
                                                        final List<EndpointAddressFamily> familyOrder) {
        Comparator<ResolvedEndpoint> comparator = Comparator
                .<ResolvedEndpoint>comparingInt(ep -> familyOrder.indexOf(ep.addressFamily()))
                .thenComparing(ResolvedEndpoint::normalizedAddress)
                .thenComparingInt(ResolvedEndpoint::port)
                .thenComparing(ResolvedEndpoint::protocol)
                .thenComparing(ep -> Objects.requireNonNullElse(ep.portName(), ""));
        return candidates.stream()
                .map(Candidate::endpoint)
                .sorted(comparator)
                .toList();
    }

    private static boolean isPublishNotReadyAddresses(final V1Service service) {
        return Objects.nonNull(service) && Objects.nonNull(service.getSpec())
                && Boolean.TRUE.equals(service.getSpec().getPublishNotReadyAddresses());
    }

    private static String extractServiceUid(final V1Service service) {
        if (Objects.isNull(service) || Objects.isNull(service.getMetadata())) {
            return null;
        }
        return StringUtils.trimToNull(service.getMetadata().getUid());
    }

    private static String extractTargetUid(final V1ObjectReference targetRef) {
        return Objects.isNull(targetRef) ? null : ResolvedEndpoint.sanitizeTargetUid(targetRef.getUid());
    }

    private static String sliceName(final V1EndpointSlice slice) {
        V1ObjectMeta metadata = slice.getMetadata();
        return Objects.nonNull(metadata) && Objects.nonNull(metadata.getName()) ? metadata.getName() : "";
    }

    private static OffsetDateTime sliceCreationTime(final V1EndpointSlice slice) {
        V1ObjectMeta metadata = slice.getMetadata();
        return Objects.nonNull(metadata) ? metadata.getCreationTimestamp() : null;
    }

    /**
     * Options controlling EndpointSlice aggregation behavior.
     *
     * @param synced whether the underlying informer has completed initial sync
     * @param ipFamilyPolicy dual-stack address family selection policy (null defaults to {@link KubernetesIpFamilyPolicy#PRIMARY})
     */
    public record AggregationOptions(boolean synced, KubernetesIpFamilyPolicy ipFamilyPolicy) {

        /**
         * Normalize optional policy defaults.
         */
        public AggregationOptions {
            ipFamilyPolicy = Objects.nonNull(ipFamilyPolicy) ? ipFamilyPolicy : KubernetesIpFamilyPolicy.PRIMARY;
        }
    }

    private record SliceContext(EndpointAddressFamily family,
                                List<DiscoveryV1EndpointPort> ports,
                                boolean publishNotReady,
                                SliceMeta sliceMeta,
                                Map<EndpointKey, Map<String, Candidate>> groupedByIdentity) {
    }

    private record EndpointKey(String normalizedAddress, int port, String protocol, String portName) {
    }

    private record SliceMeta(String name, OffsetDateTime creationTime) {
    }

    private record Candidate(ResolvedEndpoint endpoint, SliceMeta sliceMeta, boolean publishNotReady) {
    }

    private record EndpointConditions(boolean ready, boolean serving, boolean terminating,
                                      boolean routable, boolean publishNotReady) {
    }
}
