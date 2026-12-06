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

import io.kubernetes.client.informer.SharedIndexInformer;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.models.CoreV1EndpointPort;
import io.kubernetes.client.openapi.models.V1EndpointAddress;
import io.kubernetes.client.openapi.models.V1EndpointSubset;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1Service;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/**
 * Compatibility {@link ServiceEndpointDiscovery} adapter over legacy {@code core/v1} {@link V1Endpoints}.
 */
public final class LegacyEndpointsDiscovery implements ServiceEndpointDiscovery {

    private final Lister<V1Endpoints> endpointsLister;

    private final BooleanSupplier syncedSupplier;

    /**
     * Create a legacy discovery adapter backed by an Endpoints informer.
     *
     * @param endpointsInformer core/v1 Endpoints informer
     */
    public LegacyEndpointsDiscovery(final SharedIndexInformer<V1Endpoints> endpointsInformer) {
        Objects.requireNonNull(endpointsInformer, "endpointsInformer must not be null");
        this.endpointsLister = new Lister<>(endpointsInformer.getIndexer());
        this.syncedSupplier = endpointsInformer::hasSynced;
    }

    /**
     * Create a legacy discovery adapter backed by an existing {@link Lister} (preserves compatibility
     * with callers and tests that pass a lister directly).
     *
     * @param endpointsLister core/v1 Endpoints lister
     */
    public LegacyEndpointsDiscovery(final Lister<V1Endpoints> endpointsLister) {
        this.endpointsLister = Objects.requireNonNull(endpointsLister, "endpointsLister must not be null");
        this.syncedSupplier = () -> true;
    }

    @Override
    public ServiceEndpointSnapshot resolve(final String namespace,
                                           final String serviceName,
                                           final V1Service service) {
        boolean synced = hasSynced();
        if (StringUtils.isBlank(namespace) || StringUtils.isBlank(serviceName)) {
            return new ServiceEndpointSnapshot(namespace, serviceName, synced, List.of());
        }
        Lister<V1Endpoints> nsLister = endpointsLister.namespace(namespace);
        V1Endpoints endpoints = Objects.nonNull(nsLister) ? nsLister.get(serviceName) : null;
        if (Objects.isNull(endpoints) || CollectionUtils.isEmpty(endpoints.getSubsets())) {
            return new ServiceEndpointSnapshot(namespace, serviceName, synced, List.of());
        }
        boolean publishNotReady = Objects.nonNull(service) && Objects.nonNull(service.getSpec())
                && Boolean.TRUE.equals(service.getSpec().getPublishNotReadyAddresses());
        Map<EndpointKey, ResolvedEndpoint> deduplicated = new LinkedHashMap<>();
        for (V1EndpointSubset subset : endpoints.getSubsets()) {
            collectSubset(subset, publishNotReady, deduplicated);
        }
        List<ResolvedEndpoint> sorted = deduplicated.values().stream().sorted().toList();
        return new ServiceEndpointSnapshot(namespace, serviceName, synced, sorted);
    }

    @Override
    public boolean hasSynced() {
        return syncedSupplier.getAsBoolean();
    }

    private void collectSubset(final V1EndpointSubset subset,
                               final boolean publishNotReady,
                               final Map<EndpointKey, ResolvedEndpoint> deduplicated) {
        if (Objects.isNull(subset)) {
            return;
        }
        if (CollectionUtils.isEmpty(subset.getPorts())) {
            // Preserve legacy port-less V1Endpoints subsets so callers can bind the Service/backend port.
            collectPortlessAddresses(subset.getAddresses(), true, true, deduplicated);
            collectPortlessAddresses(subset.getNotReadyAddresses(), false, publishNotReady, deduplicated);
            return;
        }
        List<CoreV1EndpointPort> validPorts = subset.getPorts().stream()
                .filter(port -> Objects.nonNull(port) && Objects.nonNull(port.getPort()) && port.getPort() > 0)
                .toList();
        if (validPorts.isEmpty()) {
            return;
        }
        collectAddresses(subset.getAddresses(), validPorts, true, true, deduplicated);
        collectAddresses(subset.getNotReadyAddresses(), validPorts, false, publishNotReady, deduplicated);
    }

    private void collectPortlessAddresses(final List<V1EndpointAddress> addresses,
                                          final boolean ready,
                                          final boolean routable,
                                          final Map<EndpointKey, ResolvedEndpoint> deduplicated) {
        if (CollectionUtils.isEmpty(addresses)) {
            return;
        }
        for (V1EndpointAddress address : addresses) {
            if (Objects.isNull(address)) {
                continue;
            }
            EndpointAddressFamily family = EndpointAddressFamily.detectFamily(address.getIp());
            String normalized = Objects.isNull(family) ? null
                    : EndpointAddressFamily.normalizeAddress(address.getIp(), family);
            if (Objects.isNull(normalized)) {
                continue;
            }
            String uid = extractTargetUid(address);
            ResolvedEndpoint resolved = new ResolvedEndpoint(
                    normalized, family, 0, null, ServiceEndpointSnapshot.DEFAULT_PROTOCOL,
                    ready, ready, false, routable, uid);
            EndpointKey key = new EndpointKey(normalized, 0, ServiceEndpointSnapshot.DEFAULT_PROTOCOL, null);
            deduplicated.merge(key, resolved, EndpointSliceAggregator::mergeDuplicate);
        }
    }

    private void collectAddresses(final List<V1EndpointAddress> addresses,
                                  final List<CoreV1EndpointPort> ports,
                                  final boolean ready,
                                  final boolean routable,
                                  final Map<EndpointKey, ResolvedEndpoint> deduplicated) {
        if (CollectionUtils.isEmpty(addresses)) {
            return;
        }
        for (V1EndpointAddress address : addresses) {
            if (Objects.isNull(address)) {
                continue;
            }
            EndpointAddressFamily family = EndpointAddressFamily.detectFamily(address.getIp());
            String normalized = Objects.isNull(family) ? null
                    : EndpointAddressFamily.normalizeAddress(address.getIp(), family);
            if (Objects.isNull(normalized)) {
                continue;
            }
            String uid = extractTargetUid(address);
            for (CoreV1EndpointPort port : ports) {
                String protocol = ServiceEndpointSnapshot.normalizeProtocol(port.getProtocol());
                String portName = StringUtils.trimToNull(port.getName());
                ResolvedEndpoint resolved = new ResolvedEndpoint(
                        normalized, family, port.getPort(), portName, protocol,
                        ready, ready, false, routable, uid);
                EndpointKey key = new EndpointKey(normalized, port.getPort(), protocol, portName);
                deduplicated.merge(key, resolved, EndpointSliceAggregator::mergeDuplicate);
            }
        }
    }

    private String extractTargetUid(final V1EndpointAddress address) {
        return Objects.nonNull(address.getTargetRef())
                ? ResolvedEndpoint.sanitizeTargetUid(address.getTargetRef().getUid())
                : null;
    }

    private record EndpointKey(String normalizedAddress, int port, String protocol, String portName) {
    }
}
