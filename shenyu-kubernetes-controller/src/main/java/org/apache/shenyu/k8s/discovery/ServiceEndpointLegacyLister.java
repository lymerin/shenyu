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

import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.models.CoreV1EndpointPort;
import io.kubernetes.client.openapi.models.V1EndpointAddress;
import io.kubernetes.client.openapi.models.V1EndpointSubset;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1ObjectReference;
import io.kubernetes.client.openapi.models.V1Service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Compatibility {@link Lister} view over {@link ServiceEndpointDiscovery} synthesizing
 * {@link V1Endpoints} projections for legacy {@code IngressPluginDefinition} extensions
 * running in EndpointSlice mode.
 */
public final class ServiceEndpointLegacyLister extends Lister<V1Endpoints> {

    private final ServiceEndpointDiscovery discovery;

    private final Lister<V1Service> serviceLister;

    private final String namespace;

    /**
     * Create a root compatibility lister.
     *
     * @param discovery unified endpoint discovery
     * @param serviceLister optional Service lister
     */
    public ServiceEndpointLegacyLister(final ServiceEndpointDiscovery discovery,
                                       final Lister<V1Service> serviceLister) {
        this(discovery, serviceLister, null);
    }

    private ServiceEndpointLegacyLister(final ServiceEndpointDiscovery discovery,
                                        final Lister<V1Service> serviceLister,
                                        final String namespace) {
        super(null, namespace);
        this.discovery = Objects.requireNonNull(discovery, "discovery must not be null");
        this.serviceLister = serviceLister;
        this.namespace = namespace;
    }

    @Override
    public Lister<V1Endpoints> namespace(final String namespace) {
        return new ServiceEndpointLegacyLister(discovery, serviceLister, namespace);
    }

    @Override
    public List<V1Endpoints> list() {
        return Collections.emptyList();
    }

    @Override
    public V1Endpoints get(final String name) {
        if (Objects.isNull(namespace) || Objects.isNull(name)) {
            return null;
        }
        V1Service service = findService(name);
        ServiceEndpointSnapshot snapshot = discovery.resolve(namespace, name, service);
        if (snapshot.endpoints().isEmpty()) {
            return null;
        }
        return toV1Endpoints(name, snapshot.endpoints());
    }

    private V1Service findService(final String serviceName) {
        Lister<V1Service> nsLister = Objects.nonNull(serviceLister) ? serviceLister.namespace(namespace) : null;
        return Objects.nonNull(nsLister) ? nsLister.get(serviceName) : null;
    }

    private V1Endpoints toV1Endpoints(final String name, final List<ResolvedEndpoint> endpoints) {
        Map<PortGroupKey, List<ResolvedEndpoint>> byPort = new LinkedHashMap<>();
        for (ResolvedEndpoint endpoint : endpoints) {
            PortGroupKey key = new PortGroupKey(endpoint.port(), endpoint.portName(), endpoint.protocol());
            byPort.computeIfAbsent(key, ignored -> new ArrayList<>()).add(endpoint);
        }
        List<V1EndpointSubset> subsets = new ArrayList<>(byPort.size());
        for (Map.Entry<PortGroupKey, List<ResolvedEndpoint>> entry : byPort.entrySet()) {
            subsets.add(toSubset(entry.getKey(), entry.getValue()));
        }
        return new V1Endpoints()
                .metadata(new V1ObjectMeta().namespace(namespace).name(name))
                .subsets(subsets);
    }

    private V1EndpointSubset toSubset(final PortGroupKey portKey, final List<ResolvedEndpoint> group) {
        List<V1EndpointAddress> ready = new ArrayList<>();
        List<V1EndpointAddress> notReady = new ArrayList<>();
        for (ResolvedEndpoint endpoint : group) {
            V1EndpointAddress address = new V1EndpointAddress().ip(endpoint.normalizedAddress());
            if (Objects.nonNull(endpoint.targetUid())) {
                address.targetRef(new V1ObjectReference().uid(endpoint.targetUid()));
            }
            if (endpoint.routable()) {
                ready.add(address);
            } else {
                notReady.add(address);
            }
        }
        V1EndpointSubset subset = new V1EndpointSubset();
        if (!ready.isEmpty()) {
            subset.addresses(ready);
        }
        if (!notReady.isEmpty()) {
            subset.notReadyAddresses(notReady);
        }
        if (portKey.port() > 0) {
            CoreV1EndpointPort port = new CoreV1EndpointPort()
                    .port(portKey.port())
                    .protocol(portKey.protocol());
            if (Objects.nonNull(portKey.portName())) {
                port.name(portKey.portName());
            }
            subset.ports(List.of(port));
        }
        return subset;
    }

    private record PortGroupKey(int port, String portName, String protocol) {
    }
}
