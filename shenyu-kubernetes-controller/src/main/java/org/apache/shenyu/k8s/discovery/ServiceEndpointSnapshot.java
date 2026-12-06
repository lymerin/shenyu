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

import io.kubernetes.client.custom.IntOrString;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServicePort;
import org.apache.commons.lang3.StringUtils;
import org.apache.shenyu.k8s.common.IngressBackendPort;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable aggregated endpoint snapshot for a single Kubernetes Service.
 */
public final class ServiceEndpointSnapshot {

    public static final String DEFAULT_PROTOCOL = "TCP";

    private final String namespace;

    private final String serviceName;

    private final boolean synced;

    private final List<ResolvedEndpoint> endpoints;

    /**
     * Create an immutable service endpoint snapshot.
     *
     * @param namespace service namespace
     * @param serviceName service name
     * @param synced whether the underlying informer cache has completed initial sync
     * @param endpoints normalized, deduplicated, deterministically ordered endpoints
     */
    public ServiceEndpointSnapshot(final String namespace,
                                   final String serviceName,
                                   final boolean synced,
                                   final List<ResolvedEndpoint> endpoints) {
        this.namespace = namespace;
        this.serviceName = serviceName;
        this.synced = synced;
        this.endpoints = Objects.isNull(endpoints) ? List.of() : List.copyOf(endpoints);
    }

    /**
     * Get the service namespace.
     *
     * @return namespace
     */
    public String namespace() {
        return namespace;
    }

    /**
     * Get the service name.
     *
     * @return service name
     */
    public String serviceName() {
        return serviceName;
    }

    /**
     * Whether the underlying discovery informer cache has synced.
     *
     * @return true when synced
     */
    public boolean isSynced() {
        return synced;
    }

    /**
     * Get all normalized endpoints in this snapshot (routable, draining, and not-ready).
     *
     * @return immutable list of resolved endpoints
     */
    public List<ResolvedEndpoint> endpoints() {
        return endpoints;
    }

    /**
     * Get all endpoints currently eligible for new traffic.
     *
     * @return immutable list of routable endpoints
     */
    public List<ResolvedEndpoint> routableEndpoints() {
        return endpoints.stream().filter(ResolvedEndpoint::routable).toList();
    }

    /**
     * Select endpoints matching a requested backend port and transport protocol, resolving
     * {@link V1Service} port mappings (including named {@code targetPort} values that may resolve
     * to different numeric ports across slices) and deduplicating identical destinations.
     *
     * @param service optional Service object for port-to-targetPort resolution
     * @param backendPort requested backend port (name or number), or {@code null} for default
     * @param protocol transport protocol (defaults to {@code TCP} when blank)
     * @return deduplicated endpoints for the selected port
     */
    public List<ResolvedEndpoint> selectForPort(final V1Service service,
                                                final IngressBackendPort backendPort,
                                                final String protocol) {
        String expectedProtocol = normalizeProtocol(protocol);
        List<ResolvedEndpoint> protocolEndpoints = endpoints.stream()
                .filter(endpoint -> expectedProtocol.equals(endpoint.protocol()))
                .toList();
        if (protocolEndpoints.isEmpty()) {
            return List.of();
        }
        PortMatcher matcher = buildPortMatcher(service, backendPort, expectedProtocol);
        if (Objects.isNull(matcher)) {
            return List.of();
        }
        List<ResolvedEndpoint> matched = matchEndpoints(protocolEndpoints, matcher);
        if (matched.isEmpty() && Objects.isNull(service) && Objects.isNull(backendPort)) {
            matched = selectFirstPortGroup(protocolEndpoints);
        } else if (matched.isEmpty() && matcher.fallbackToFirstPort) {
            matched = selectFirstPortGroup(protocolEndpoints);
        }
        return deduplicateByDestination(matched);
    }

    private List<ResolvedEndpoint> matchEndpoints(final List<ResolvedEndpoint> protocolEndpoints,
                                                  final PortMatcher matcher) {
        List<ResolvedEndpoint> matched = new ArrayList<>();
        for (ResolvedEndpoint endpoint : protocolEndpoints) {
            if (endpoint.port() <= 0) {
                if (Objects.nonNull(matcher.portNumber) && matcher.portNumber > 0) {
                    matched.add(endpoint.withPort(matcher.portNumber));
                }
                continue;
            }
            if (matcher.matches(endpoint)) {
                matched.add(endpoint);
            }
        }
        return matched;
    }

    /**
     * Select routable endpoints eligible for new traffic for the requested backend port and protocol.
     *
     * @param service optional Service object
     * @param backendPort requested backend port, or {@code null}
     * @param protocol transport protocol (defaults to {@code TCP})
     * @return deduplicated routable endpoints
     */
    public List<ResolvedEndpoint> selectRoutableForPort(final V1Service service,
                                                        final IngressBackendPort backendPort,
                                                        final String protocol) {
        return selectForPort(service, backendPort, protocol).stream()
                .filter(ResolvedEndpoint::routable)
                .toList();
    }

    /**
     * Select endpoints for Kubernetes Ingress backends, preserving legacy
     * {@link IngressBackendPort#selectEndpointPort} fallback when {@code Service.spec.ports}
     * does not match the requested backend port (for example, an Ingress targeting a container
     * port directly, or falling back to the first endpoint port of the protocol).
     *
     * @param service optional Service object
     * @param backendPort requested backend port, or {@code null}
     * @param protocol transport protocol (defaults to {@code TCP})
     * @return deduplicated endpoints for the matched or fallback port
     */
    public List<ResolvedEndpoint> selectForIngressPort(final V1Service service,
                                                       final IngressBackendPort backendPort,
                                                       final String protocol) {
        String expectedProtocol = normalizeProtocol(protocol);
        List<V1ServicePort> servicePorts = extractServicePorts(service, expectedProtocol);
        if (!servicePorts.isEmpty() && Objects.nonNull(selectServicePort(servicePorts, backendPort))) {
            // Service.spec.ports explicitly matched backendPort; retain empty when endpoints are currently absent.
            return selectForPort(service, backendPort, expectedProtocol);
        }
        if (Objects.nonNull(backendPort)) {
            List<ResolvedEndpoint> directMatched = selectForPort(null, backendPort, expectedProtocol);
            if (!directMatched.isEmpty()) {
                return directMatched;
            }
        }
        return selectForPort(null, null, expectedProtocol);
    }

    /**
     * Select routable endpoints for Kubernetes Ingress backends using {@link #selectForIngressPort}.
     *
     * @param service optional Service object
     * @param backendPort requested backend port, or {@code null}
     * @param protocol transport protocol (defaults to {@code TCP})
     * @return deduplicated routable endpoints
     */
    public List<ResolvedEndpoint> selectRoutableForIngressPort(final V1Service service,
                                                               final IngressBackendPort backendPort,
                                                               final String protocol) {
        return selectForIngressPort(service, backendPort, protocol).stream()
                .filter(ResolvedEndpoint::routable)
                .toList();
    }

    private PortMatcher buildPortMatcher(final V1Service service,
                                         final IngressBackendPort backendPort,
                                         final String protocol) {
        List<V1ServicePort> servicePorts = extractServicePorts(service, protocol);
        if (!servicePorts.isEmpty()) {
            V1ServicePort selected = selectServicePort(servicePorts, backendPort);
            if (Objects.isNull(selected)) {
                return null;
            }
            return fromServicePort(selected);
        }
        if (Objects.isNull(backendPort)) {
            return new PortMatcher(null, null, null, true);
        }
        return new PortMatcher(backendPort.getName(), null, backendPort.getNumber(), false);
    }

    private PortMatcher fromServicePort(final V1ServicePort servicePort) {
        String servicePortName = StringUtils.trimToNull(servicePort.getName());
        IntOrString targetPort = servicePort.getTargetPort();
        if (Objects.isNull(targetPort)) {
            return new PortMatcher(servicePortName, null, servicePort.getPort(), false);
        }
        if (targetPort.isInteger()) {
            return new PortMatcher(servicePortName, null, targetPort.getIntValue(), false);
        }
        String targetPortName = StringUtils.trimToNull(targetPort.getStrValue());
        // Kubernetes sets EndpointSlice port.name from ServicePort.name (empty/null for unnamed single-port Services).
        return new PortMatcher(servicePortName, targetPortName, null, false);
    }

    private List<V1ServicePort> extractServicePorts(final V1Service service, final String protocol) {
        if (Objects.isNull(service) || Objects.isNull(service.getSpec()) || Objects.isNull(service.getSpec().getPorts())) {
            return List.of();
        }
        return service.getSpec().getPorts().stream()
                .filter(Objects::nonNull)
                .filter(port -> protocol.equals(normalizeProtocol(port.getProtocol())))
                .toList();
    }

    private V1ServicePort selectServicePort(final List<V1ServicePort> servicePorts,
                                            final IngressBackendPort backendPort) {
        if (Objects.isNull(backendPort)) {
            return servicePorts.size() == 1 ? servicePorts.get(0) : null;
        }
        for (V1ServicePort servicePort : servicePorts) {
            if (matchesServicePort(servicePort, backendPort)) {
                return servicePort;
            }
        }
        return null;
    }

    private boolean matchesServicePort(final V1ServicePort servicePort, final IngressBackendPort backendPort) {
        if (Objects.nonNull(backendPort.getNumber()) && backendPort.getNumber().equals(servicePort.getPort())) {
            return true;
        }
        return Objects.nonNull(backendPort.getName()) && backendPort.getName().equals(servicePort.getName());
    }

    private List<ResolvedEndpoint> selectFirstPortGroup(final List<ResolvedEndpoint> protocolEndpoints) {
        ResolvedEndpoint first = protocolEndpoints.stream()
                .filter(endpoint -> endpoint.port() > 0)
                .findFirst()
                .orElse(null);
        if (Objects.isNull(first)) {
            return List.of();
        }
        return protocolEndpoints.stream()
                .filter(endpoint -> Objects.equals(endpoint.portName(), first.portName())
                        && endpoint.port() == first.port())
                .toList();
    }

    private List<ResolvedEndpoint> deduplicateByDestination(final List<ResolvedEndpoint> matched) {
        Map<String, ResolvedEndpoint> byDestination = new LinkedHashMap<>();
        for (ResolvedEndpoint endpoint : matched) {
            String key = endpoint.authority() + "/" + endpoint.protocol();
            byDestination.merge(key, endpoint, EndpointSliceAggregator::mergeDuplicate);
        }
        return new ArrayList<>(byDestination.values());
    }

    static String normalizeProtocol(final String protocol) {
        return StringUtils.isBlank(protocol) ? DEFAULT_PROTOCOL : protocol.trim().toUpperCase(Locale.ROOT);
    }

    @Override
    public boolean equals(final Object o) {
        if (this == o) {
            return true;
        }
        if (Objects.isNull(o) || getClass() != o.getClass()) {
            return false;
        }
        ServiceEndpointSnapshot that = (ServiceEndpointSnapshot) o;
        return synced == that.synced
                && Objects.equals(namespace, that.namespace)
                && Objects.equals(serviceName, that.serviceName)
                && Objects.equals(endpoints, that.endpoints);
    }

    @Override
    public int hashCode() {
        return Objects.hash(namespace, serviceName, synced, endpoints);
    }

    private record PortMatcher(String servicePortName,
                               String targetPortName,
                               Integer portNumber,
                               boolean fallbackToFirstPort) {

        private boolean matches(final ResolvedEndpoint endpoint) {
            if (Objects.nonNull(servicePortName) && servicePortName.equals(endpoint.portName())) {
                return true;
            }
            if (Objects.nonNull(portNumber)) {
                return portNumber.equals(endpoint.port());
            }
            if (Objects.nonNull(targetPortName)) {
                return Objects.isNull(endpoint.portName())
                        || (Objects.isNull(servicePortName) && targetPortName.equals(endpoint.portName()));
            }
            return false;
        }
    }
}
