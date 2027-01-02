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

import io.kubernetes.client.informer.cache.Cache;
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
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * Contract tests for {@link ServiceEndpointDiscovery} covering ownership filtering, per-slice
 * TCP port binding, single-family selection, lifecycle mapping, dedup ordering, and legacy
 * {@link V1Endpoints} fallback.
 */
public final class ServiceEndpointDiscoveryTest {

    private static final String NAMESPACE = "app-ns";

    private static final String SERVICE_NAME = "backend-svc";

    private static final String SERVICE_UID = "svc-uid-current";

    private static final String OLD_SERVICE_UID = "svc-uid-old";

    private static final String SERVICE_LABEL = "kubernetes.io/service-name";

    private static final String PORT_NAME = "http";

    private static final int PORT_8080 = 8080;

    private static final int PORT_8081 = 8081;

    private static final String IP_A = "10.0.0.1";

    private static final String IP_B = "10.0.0.2";

    private static final String IPV6_A = "2001:db8::1";

    @Test
    public void testPerSliceNamedPortResolvesDistinctPortNumbers() {
        V1EndpointSlice sliceA = slice("slice-a", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IP_A, true, false, "pod-a")), List.of());
        V1EndpointSlice sliceB = slice("slice-b", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8081, "TCP")),
                List.of(endpoint(IP_B, true, false, "pod-b")), List.of());
        ServiceEndpointDiscovery discovery = discovery(List.of(sliceA, sliceB), null);

        List<ServiceEndpoint> resolved = discovery.resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));

        Assertions.assertEquals(List.of(
                new ServiceEndpoint(IP_A, PORT_8080, "pod-a", EndpointState.ADMITTED),
                new ServiceEndpoint(IP_B, PORT_8081, "pod-b", EndpointState.ADMITTED)), resolved);
    }

    @Test
    public void testPortlessSliceAndUdpPortAreSkipped() {
        V1EndpointSlice portless = slice("slice-portless", "IPv4", List.of(),
                List.of(endpoint(IP_A, true, false, "pod-a")), List.of());
        V1EndpointSlice udpFirst = slice("slice-udp-tcp", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "UDP"), slicePort(PORT_NAME, PORT_8081, "TCP")),
                List.of(endpoint(IP_B, true, false, "pod-b")), List.of());
        ServiceEndpointDiscovery discovery = discovery(List.of(portless, udpFirst), null);

        List<ServiceEndpoint> resolved = discovery.resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));

        Assertions.assertEquals(List.of(
                new ServiceEndpoint(IP_B, PORT_8081, "pod-b", EndpointState.ADMITTED)), resolved);
    }

    @Test
    public void testStaleOwnerSliceIsIgnoredAndDoesNotFallBackToEndpoints() {
        V1OwnerReference staleOwner = serviceOwner(OLD_SERVICE_UID);
        V1EndpointSlice staleSlice = slice("slice-stale", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IP_A, true, false, "pod-old")), List.of(staleOwner));
        V1Endpoints fallback = endpoints(
                List.of(new CoreV1EndpointPort().name(PORT_NAME).port(PORT_8080).protocol("TCP")),
                List.of(new V1EndpointAddress().ip(IP_B)), List.of());
        ServiceEndpointDiscovery discovery = discovery(List.of(staleSlice), fallback);

        List<ServiceEndpoint> resolved = discovery.resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));

        Assertions.assertTrue(resolved.isEmpty(), "stale slice must not be used or fall back to Endpoints");
    }

    @Test
    public void testOwnerlessEndpointsOwnedBlankUidAndMultiServiceOwnerSlicesAreKept() {
        V1EndpointSlice ownerless = slice("slice-ownerless", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint("10.0.0.1", true, false, null)), List.of());
        V1EndpointSlice endpointsOwned = slice("slice-ep-owned", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint("10.0.0.2", true, false, null)),
                List.of(new V1OwnerReference().apiVersion("v1").kind("Endpoints").name(SERVICE_NAME).uid("ep-uid")));
        V1EndpointSlice blankUidOwner = slice("slice-blank-uid", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint("10.0.0.3", true, false, null)),
                List.of(serviceOwner("  ")));
        V1EndpointSlice multiServiceOwner = slice("slice-multi-owner", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint("10.0.0.4", true, false, null)),
                List.of(serviceOwner(OLD_SERVICE_UID), serviceOwner(SERVICE_UID)));
        ServiceEndpointDiscovery discovery = discovery(
                List.of(ownerless, endpointsOwned, blankUidOwner, multiServiceOwner), null);

        List<ServiceEndpoint> resolved = discovery.resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));

        Assertions.assertEquals(List.of("10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"),
                resolved.stream().map(ServiceEndpoint::address).toList());
    }

    @Test
    public void testReadyTrueWithTerminatingTrueRemainsAdmitted() {
        V1EndpointSlice slice = slice("slice-ready-term", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IP_A, true, true, "pod-a")), List.of());
        ServiceEndpointDiscovery discovery = discovery(List.of(slice), null);

        List<ServiceEndpoint> resolved = discovery.resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));

        Assertions.assertEquals(List.of(
                new ServiceEndpoint(IP_A, PORT_8080, "pod-a", EndpointState.ADMITTED)), resolved);
    }

    @Test
    public void testDuplicateSameUidPrefersTerminatingAndConservativeReadyFalse() {
        V1EndpointSlice readySlice = slice("slice-ready", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IP_A, true, false, "pod-a")), List.of());
        V1EndpointSlice termNotReadySlice = slice("slice-term-false", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IP_A, false, true, "pod-a")), List.of());
        V1EndpointSlice termReadySlice = slice("slice-term-true", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IP_A, true, true, "pod-a")), List.of());

        List<ServiceEndpoint> forward = discovery(List.of(readySlice, termNotReadySlice, termReadySlice), null)
                .resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));
        List<ServiceEndpoint> reversed = discovery(List.of(termReadySlice, termNotReadySlice, readySlice), null)
                .resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));

        List<ServiceEndpoint> expected = List.of(
                new ServiceEndpoint(IP_A, PORT_8080, "pod-a", EndpointState.DRAINING));
        Assertions.assertEquals(expected, forward);
        Assertions.assertEquals(expected, reversed);
    }

    @Test
    public void testDuplicateDistinctUidPrefersAdmittedThenNotReadyThenDraining() {
        V1EndpointSlice drainingOld = slice("slice-old", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IP_A, false, true, "uid-a")), List.of());
        V1EndpointSlice notReadyNew = slice("slice-new-nr", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IP_A, false, false, "uid-z")), List.of());
        V1EndpointSlice admittedNew = slice("slice-new-ok", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IP_A, true, false, "uid-m")), List.of());

        List<ServiceEndpoint> excludedOnly = discovery(List.of(drainingOld, notReadyNew), null)
                .resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));
        List<ServiceEndpoint> excludedReversed = discovery(List.of(notReadyNew, drainingOld), null)
                .resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));
        Assertions.assertEquals(List.of(
                new ServiceEndpoint(IP_A, PORT_8080, "uid-z", EndpointState.NOT_READY)), excludedOnly);
        Assertions.assertEquals(excludedOnly, excludedReversed);

        List<ServiceEndpoint> withAdmitted = discovery(List.of(drainingOld, notReadyNew, admittedNew), null)
                .resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));
        Assertions.assertEquals(List.of(
                new ServiceEndpoint(IP_A, PORT_8080, "uid-m", EndpointState.ADMITTED)), withAdmitted);
    }

    @Test
    public void testDualStackSelectsSinglePreferredFamilyAndFallsBackToOnlyPresentFamily() {
        V1EndpointSlice ipv4Slice = slice("slice-v4", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IP_A, true, false, "pod-a")), List.of());
        V1EndpointSlice ipv6Slice = slice("slice-v6", "IPv6",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IPV6_A, true, false, "pod-a")), List.of());

        List<ServiceEndpoint> defaultFamily = discovery(List.of(ipv4Slice, ipv6Slice), null)
                .resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));
        Assertions.assertEquals(List.of(IP_A), defaultFamily.stream().map(ServiceEndpoint::address).toList());

        List<ServiceEndpoint> ipv6Preferred = discovery(List.of(ipv4Slice, ipv6Slice), null)
                .resolve(service(SERVICE_UID, List.of("IPv6", "IPv4")), portByName(PORT_NAME));
        Assertions.assertEquals(List.of(IPV6_A), ipv6Preferred.stream().map(ServiceEndpoint::address).toList());

        List<ServiceEndpoint> ipv6Only = discovery(List.of(ipv6Slice), null)
                .resolve(service(SERVICE_UID, List.of("IPv4")), portByName(PORT_NAME));
        Assertions.assertEquals(List.of(IPV6_A), ipv6Only.stream().map(ServiceEndpoint::address).toList());
    }

    @Test
    public void testEndpointsFallbackMapsNotReadyAddressesFiltersUdpAndReadsPodUid() {
        V1Endpoints fallback = endpoints(
                List.of(new CoreV1EndpointPort().name(PORT_NAME).port(PORT_8080).protocol("UDP"),
                        new CoreV1EndpointPort().name(PORT_NAME).port(PORT_8081).protocol("TCP")),
                List.of(new V1EndpointAddress().ip(IP_A).targetRef(new V1ObjectReference().kind("Pod").uid("pod-ready"))),
                List.of(new V1EndpointAddress().ip(IP_B).targetRef(new V1ObjectReference().kind("Pod").uid("pod-nr"))));
        ServiceEndpointDiscovery discovery = discovery(List.of(), fallback);

        List<ServiceEndpoint> resolved = discovery.resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));

        Assertions.assertEquals(List.of(
                new ServiceEndpoint(IP_A, PORT_8081, "pod-ready", EndpointState.ADMITTED),
                new ServiceEndpoint(IP_B, PORT_8081, "pod-nr", EndpointState.NOT_READY)), resolved);
    }

    @Test
    public void testEndpointsFallbackDistinguishesUdpOnlySubsetFromPortlessSubset() {
        V1Endpoints udpOnly = endpoints(
                List.of(new CoreV1EndpointPort().name("dns").port(53).protocol("UDP")),
                List.of(new V1EndpointAddress().ip(IP_A)), List.of());
        ServiceEndpointDiscovery discovery = discovery(List.of(), udpOnly);

        List<ServiceEndpoint> resolved = discovery.resolve(service(SERVICE_UID, List.of()),
                tcpPorts -> tcpPorts.isEmpty() ? new CoreV1EndpointPort().port(PORT_8080) : null);

        Assertions.assertTrue(resolved.isEmpty(), "UDP-only subset must not be treated as portless");
    }

    @Test
    public void testNonPodTargetRefDoesNotProduceInstanceId() {
        V1Endpoint endpoint = new V1Endpoint().addresses(List.of(IP_A))
                .conditions(new V1EndpointConditions().ready(true))
                .targetRef(new V1ObjectReference().kind("Node").uid("node-uid"));
        V1EndpointSlice slice = slice("slice-node", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint), List.of());

        List<ServiceEndpoint> resolved = discovery(List.of(slice), null)
                .resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));

        Assertions.assertNull(resolved.get(0).instanceId());
    }

    @Test
    public void testNullAddressTypeSliceIsSkipped() {
        V1EndpointSlice nullType = slice("slice-null-type", null,
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IP_A, true, false, "pod-a")), List.of());

        List<ServiceEndpoint> resolved = discovery(List.of(nullType), null)
                .resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));

        Assertions.assertTrue(resolved.isEmpty(), "Slice with null addressType must be skipped");
    }

    @Test
    public void testAddressesAreTrimmedUnbracketedAndIpv6LowercasedForDedup() {
        V1EndpointSlice v4Slice = slice("slice-v4-space", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(" 10.0.0.1 ", true, false, "pod-a"),
                        endpoint("10.0.0.1", true, false, "pod-a"),
                        endpoint("not-an-ip", true, false, "pod-bad"),
                        endpoint("2001:db8::9", true, false, "pod-wrong-family")),
                List.of());
        List<ServiceEndpoint> v4Resolved = discovery(List.of(v4Slice), null)
                .resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));
        Assertions.assertEquals(List.of(new ServiceEndpoint("10.0.0.1", PORT_8080, "pod-a", EndpointState.ADMITTED)),
                v4Resolved);

        V1EndpointSlice v6Expanded = slice("slice-v6-expanded", "IPv6",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint("2001:0DB8:0000:0000:0000:0000:0000:0001", true, false, "pod-v6"),
                        endpoint("10.0.0.99", true, false, "pod-v4-in-v6")),
                List.of());
        V1EndpointSlice v6Compressed = slice("slice-v6-compressed", "IPv6",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint("[2001:db8::1]", false, true, "pod-v6")),
                List.of());
        List<ServiceEndpoint> v6Resolved = discovery(List.of(v6Expanded, v6Compressed), null)
                .resolve(service(SERVICE_UID, List.of("IPv6")), portByName(PORT_NAME));
        Assertions.assertEquals(List.of(new ServiceEndpoint("2001:db8::1", PORT_8080, "pod-v6", EndpointState.DRAINING)),
                v6Resolved);
        Assertions.assertEquals("[2001:db8::1]:8080", v6Resolved.get(0).toAuthority());
    }

    @Test
    public void testNullPortTcpSliceEntryAllowsPortlessBinderWhileSkippingNamedBinder() {
        V1EndpointSlice tcpWildcard = slice("slice-tcp-null-port", "IPv4",
                List.of(new DiscoveryV1EndpointPort().protocol("TCP")),
                List.of(endpoint(IP_A, true, false, "pod-a")), List.of());
        ServiceEndpointDiscovery discovery = discovery(List.of(tcpWildcard), null);

        List<ServiceEndpoint> portlessResolved = discovery.resolve(service(SERVICE_UID, List.of()),
                tcpPorts -> tcpPorts.isEmpty() || tcpPorts.stream().anyMatch(p -> Objects.isNull(p.getPort()))
                        ? new CoreV1EndpointPort().port(PORT_8080) : null);
        Assertions.assertEquals(List.of(new ServiceEndpoint(IP_A, PORT_8080, "pod-a", EndpointState.ADMITTED)),
                portlessResolved);

        List<ServiceEndpoint> namedResolved = discovery.resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));
        Assertions.assertTrue(namedResolved.isEmpty());
    }

    @Test
    public void testInvalidNumericPortsRejectedAndMixedWildcardSliceSupported() {
        V1EndpointSlice invalidPorts = slice("slice-invalid-ports", "IPv4",
                List.of(slicePort(PORT_NAME, 0, "TCP"), slicePort("too-high", 65536, "TCP")),
                List.of(endpoint(IP_A, true, false, "pod-bad")), List.of());
        List<ServiceEndpoint> invalidResolved = discovery(List.of(invalidPorts), null)
                .resolve(service(SERVICE_UID, List.of()),
                        tcpPorts -> tcpPorts.isEmpty() ? new CoreV1EndpointPort().port(PORT_8080) : null);
        Assertions.assertTrue(invalidResolved.isEmpty(), "TCP/0 and TCP/65536 must be rejected, not treated as wildcard");

        V1EndpointSlice mixedWildcard = slice("slice-mixed-wildcard", "IPv4",
                List.of(new DiscoveryV1EndpointPort().protocol("TCP"), slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IP_B, true, false, "pod-mixed")), List.of());
        ServiceEndpointDiscovery mixedDiscovery = discovery(List.of(mixedWildcard), null);
        List<ServiceEndpoint> explicitMatch = mixedDiscovery.resolve(service(SERVICE_UID, List.of()),
                tcpPorts -> tcpPorts.stream().anyMatch(p -> Objects.isNull(p.getPort()))
                        ? new CoreV1EndpointPort().port(9090) : null);
        Assertions.assertEquals(List.of(new ServiceEndpoint(IP_B, 9090, "pod-mixed", EndpointState.ADMITTED)),
                explicitMatch);
        List<ServiceEndpoint> namedMatch = mixedDiscovery.resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));
        Assertions.assertEquals(List.of(new ServiceEndpoint(IP_B, PORT_8080, "pod-mixed", EndpointState.ADMITTED)),
                namedMatch);
    }

    @Test
    public void testStaleServiceOwnedEndpointsFallbackIsSkipped() {
        V1Endpoints staleEndpoints = endpoints(
                List.of(new CoreV1EndpointPort().name(PORT_NAME).port(PORT_8080).protocol("TCP")),
                List.of(new V1EndpointAddress().ip(IP_A)), List.of());
        staleEndpoints.getMetadata().ownerReferences(List.of(serviceOwner(OLD_SERVICE_UID)));

        List<ServiceEndpoint> resolved = discovery(List.of(), staleEndpoints)
                .resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));
        Assertions.assertTrue(resolved.isEmpty());

        V1Endpoints ownerlessEndpoints = endpoints(
                List.of(new CoreV1EndpointPort().name(PORT_NAME).port(PORT_8080).protocol("TCP")),
                List.of(new V1EndpointAddress().ip(IP_B)), List.of());
        List<ServiceEndpoint> ownerlessResolved = discovery(List.of(), ownerlessEndpoints)
                .resolve(service(SERVICE_UID, List.of()), portByName(PORT_NAME));
        Assertions.assertEquals(List.of(new ServiceEndpoint(IP_B, PORT_8080, null, EndpointState.ADMITTED)),
                ownerlessResolved);
    }

    @Test
    public void testScopedIpv6ZoneIdDoesNotThrowAndPreservesSiblingEndpoint() {
        V1EndpointSlice scopedSlice = slice("slice-v6-scoped", "IPv6",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint("fe80::1%no_such_zone_999", true, false, "pod-bad-zone"),
                        endpoint("fe80::1%1", true, false, "pod-num-zone"),
                        endpoint(IPV6_A, true, false, "pod-ok")),
                List.of());
        List<ServiceEndpoint> sliceResolved = discovery(List.of(scopedSlice), null)
                .resolve(service(SERVICE_UID, List.of("IPv6")), portByName(PORT_NAME));
        Assertions.assertEquals(List.of(new ServiceEndpoint(IPV6_A, PORT_8080, "pod-ok", EndpointState.ADMITTED)),
                sliceResolved);

        V1Endpoints scopedEndpoints = endpoints(
                List.of(new CoreV1EndpointPort().name(PORT_NAME).port(PORT_8080).protocol("TCP")),
                List.of(new V1EndpointAddress().ip("fe80::1%no_such_zone_999"),
                        new V1EndpointAddress().ip(IPV6_A)),
                List.of());
        List<ServiceEndpoint> fallbackResolved = discovery(List.of(), scopedEndpoints)
                .resolve(service(SERVICE_UID, List.of("IPv6")), portByName(PORT_NAME));
        Assertions.assertEquals(List.of(new ServiceEndpoint(IPV6_A, PORT_8080, null, EndpointState.ADMITTED)),
                fallbackResolved);
    }

    @Test
    public void testDualStackStalePrimarySliceFallsBackToOwnedSecondaryFamily() {
        V1EndpointSlice staleV4 = slice("slice-v4-stale", "IPv4",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IP_A, true, false, "pod-stale")), List.of(serviceOwner(OLD_SERVICE_UID)));
        V1EndpointSlice ownedV6 = slice("slice-v6-owned", "IPv6",
                List.of(slicePort(PORT_NAME, PORT_8080, "TCP")),
                List.of(endpoint(IPV6_A, true, false, "pod-v6")), List.of(serviceOwner(SERVICE_UID)));

        List<ServiceEndpoint> resolved = discovery(List.of(staleV4, ownedV6), null)
                .resolve(service(SERVICE_UID, List.of("IPv4", "IPv6")), portByName(PORT_NAME));

        Assertions.assertEquals(List.of(new ServiceEndpoint(IPV6_A, PORT_8080, "pod-v6", EndpointState.ADMITTED)),
                resolved);
    }

    private static ServiceEndpointDiscovery discovery(final List<V1EndpointSlice> slices, final V1Endpoints fallback) {
        Cache<V1EndpointSlice> sliceCache = new Cache<>();
        sliceCache.addIndexers(Map.of(ServiceEndpointDiscovery.SERVICE_NAME_INDEX,
                ServiceEndpointDiscovery::indexEndpointSliceByService));
        for (V1EndpointSlice slice : slices) {
            sliceCache.add(slice);
        }
        Cache<V1Endpoints> endpointsCache = new Cache<>();
        if (Objects.nonNull(fallback)) {
            endpointsCache.add(fallback);
        }
        return new ServiceEndpointDiscovery(sliceCache, new Lister<>(endpointsCache));
    }

    private static Function<List<CoreV1EndpointPort>, CoreV1EndpointPort> portByName(final String name) {
        return ports -> ports.stream()
                .filter(port -> name.equals(Objects.toString(port.getName(), "")))
                .findFirst().orElse(null);
    }

    private static V1Service service(final String uid, final List<String> ipFamilies) {
        V1ServiceSpec spec = new V1ServiceSpec();
        if (!ipFamilies.isEmpty()) {
            spec.ipFamilies(ipFamilies);
        }
        return new V1Service()
                .metadata(new V1ObjectMeta().namespace(NAMESPACE).name(SERVICE_NAME).uid(uid))
                .spec(spec);
    }

    private static V1OwnerReference serviceOwner(final String uid) {
        return new V1OwnerReference().apiVersion("v1").kind("Service").name(SERVICE_NAME).uid(uid);
    }

    private static DiscoveryV1EndpointPort slicePort(final String name, final int port, final String protocol) {
        return new DiscoveryV1EndpointPort().name(name).port(port).protocol(protocol);
    }

    private static V1Endpoint endpoint(final String ip, final Boolean ready, final Boolean terminating,
                                       final String podUid) {
        V1Endpoint endpoint = new V1Endpoint().addresses(List.of(ip))
                .conditions(new V1EndpointConditions().ready(ready).terminating(terminating));
        if (Objects.nonNull(podUid)) {
            endpoint.targetRef(new V1ObjectReference().kind("Pod").uid(podUid));
        }
        return endpoint;
    }

    private static V1EndpointSlice slice(final String name, final String addressType,
                                         final List<DiscoveryV1EndpointPort> ports,
                                         final List<V1Endpoint> endpoints,
                                         final List<V1OwnerReference> owners) {
        V1ObjectMeta metadata = new V1ObjectMeta()
                .namespace(NAMESPACE)
                .name(name)
                .labels(Map.of(SERVICE_LABEL, SERVICE_NAME));
        if (!owners.isEmpty()) {
            metadata.ownerReferences(owners);
        }
        return new V1EndpointSlice()
                .metadata(metadata)
                .addressType(addressType)
                .ports(ports)
                .endpoints(endpoints);
    }

    private static V1Endpoints endpoints(final List<CoreV1EndpointPort> ports,
                                         final List<V1EndpointAddress> addresses,
                                         final List<V1EndpointAddress> notReadyAddresses) {
        V1EndpointSubset subset = new V1EndpointSubset()
                .ports(ports)
                .addresses(addresses)
                .notReadyAddresses(notReadyAddresses);
        return new V1Endpoints()
                .metadata(new V1ObjectMeta().namespace(NAMESPACE).name(SERVICE_NAME))
                .subsets(List.of(subset));
    }
}
