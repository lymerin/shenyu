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
import io.kubernetes.client.informer.cache.Cache;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.models.CoreV1EndpointPort;
import io.kubernetes.client.openapi.models.DiscoveryV1EndpointPort;
import io.kubernetes.client.openapi.models.V1Endpoint;
import io.kubernetes.client.openapi.models.V1EndpointAddress;
import io.kubernetes.client.openapi.models.V1EndpointConditions;
import io.kubernetes.client.openapi.models.V1EndpointSlice;
import io.kubernetes.client.openapi.models.V1EndpointSubsetBuilder;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1EndpointsBuilder;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1ObjectReference;
import io.kubernetes.client.openapi.models.V1OwnerReference;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServiceBackendPort;
import io.kubernetes.client.openapi.models.V1ServicePort;
import io.kubernetes.client.openapi.models.V1ServiceSpec;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.k8s.common.IngressBackendPort;
import org.junit.jupiter.api.Test;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests for {@link EndpointSliceAggregator}, {@link EndpointAddressFamily},
 * {@link ResolvedEndpoint}, and {@link ServiceEndpointSnapshot}.
 */
public final class EndpointSliceAggregatorTest {

    private static final String NS = "default";

    private static final String SVC = "demo";

    @Test
    public void testMultiSliceSplitMergeProducesIdenticalSnapshot() {
        V1Endpoint ep1 = endpoint("10.0.0.1", "uid-1", conditions(true, true, false));
        V1Endpoint ep2 = endpoint("10.0.0.2", "uid-2", conditions(true, true, false));
        DiscoveryV1EndpointPort httpPort = port("http", 8080, "TCP");

        V1EndpointSlice combined = slice("demo-1", "IPv4", List.of(httpPort), List.of(ep2, ep1));
        V1EndpointSlice splitA = slice("demo-a", "IPv4", List.of(httpPort), List.of(ep1));
        V1EndpointSlice splitB = slice("demo-b", "IPv4", List.of(httpPort), List.of(ep2));

        ServiceEndpointSnapshot fromCombined = EndpointSliceAggregator.aggregate(NS, SVC, List.of(combined), null, true);
        ServiceEndpointSnapshot fromSplit = EndpointSliceAggregator.aggregate(NS, SVC, List.of(splitB, splitA), null, true);

        assertEquals(fromCombined, fromSplit);
        assertEquals(List.of("10.0.0.1:8080", "10.0.0.2:8080"),
                fromSplit.routableEndpoints().stream().map(ResolvedEndpoint::authority).toList());
    }

    @Test
    public void testCrossSliceDuplicateMergesConservativelyAndResolvesUidReplacement() {
        DiscoveryV1EndpointPort httpPort = port("http", 8080, "TCP");
        // Same Pod UID across two slices: one says terminating -> merged must be draining & non-routable.
        V1EndpointSlice s1 = slice("demo-a", "IPv4", List.of(httpPort),
                List.of(endpoint("10.0.0.1", "uid-1", conditions(true, true, false))));
        V1EndpointSlice s2 = slice("demo-b", "IPv4", List.of(httpPort),
                List.of(endpoint("10.0.0.1", "uid-1", conditions(false, true, true))));

        ServiceEndpointSnapshot merged = EndpointSliceAggregator.aggregate(NS, SVC, List.of(s1, s2), null, true);
        assertEquals(1, merged.endpoints().size());
        ResolvedEndpoint single = merged.endpoints().get(0);
        assertTrue(single.terminating());
        assertTrue(single.isDraining());
        assertFalse(single.routable());
        assertEquals("uid-1", single.targetUid());

        // Different Pod UIDs transiently sharing an IP: non-terminating replacement Pod wins in either order.
        V1EndpointSlice dying = slice("demo-old", "IPv4", List.of(httpPort),
                List.of(endpoint("10.0.0.9", "uid-old", conditions(false, true, true))));
        dying.getMetadata().setCreationTimestamp(OffsetDateTime.of(2026, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC));
        V1EndpointSlice replacement = slice("demo-new", "IPv4", List.of(httpPort),
                List.of(endpoint("10.0.0.9", "uid-new", conditions(true, true, false))));
        replacement.getMetadata().setCreationTimestamp(OffsetDateTime.of(2026, 1, 1, 0, 1, 0, 0, ZoneOffset.UTC));

        ServiceEndpointSnapshot order1 = EndpointSliceAggregator.aggregate(NS, SVC, List.of(dying, replacement), null, true);
        ServiceEndpointSnapshot order2 = EndpointSliceAggregator.aggregate(NS, SVC, List.of(replacement, dying), null, true);
        assertEquals(order1, order2);
        assertEquals("uid-new", order1.endpoints().get(0).targetUid());
        assertTrue(order1.endpoints().get(0).routable());

        // Three-slice permutation invariance: [old-ready, old-terminating, new-ready] in all 6 orders.
        V1EndpointSlice oldReady = slice("demo-a", "IPv4", List.of(httpPort),
                List.of(endpoint("10.0.0.10", "uid-old", conditions(true, true, false))));
        V1EndpointSlice oldTerminating = slice("demo-b", "IPv4", List.of(httpPort),
                List.of(endpoint("10.0.0.10", "uid-old", conditions(false, true, true))));
        V1EndpointSlice newReady = slice("demo-c", "IPv4", List.of(httpPort),
                List.of(endpoint("10.0.0.10", "uid-new", conditions(true, true, false))));
        List<List<V1EndpointSlice>> permutations = List.of(
                List.of(oldReady, oldTerminating, newReady),
                List.of(oldReady, newReady, oldTerminating),
                List.of(oldTerminating, oldReady, newReady),
                List.of(oldTerminating, newReady, oldReady),
                List.of(newReady, oldReady, oldTerminating),
                List.of(newReady, oldTerminating, oldReady));
        for (List<V1EndpointSlice> order : permutations) {
            ServiceEndpointSnapshot snap = EndpointSliceAggregator.aggregate(NS, SVC, order, null, true);
            assertEquals(1, snap.endpoints().size());
            assertEquals("uid-new", snap.endpoints().get(0).targetUid());
            assertTrue(snap.endpoints().get(0).routable());
        }
    }

    @Test
    public void testNamedPortsAcrossSlicesDifferentNumbersAndDualAliases() {
        // Two slices expose named port "http" on DIFFERENT numeric container ports (8080 vs 8081),
        // and sliceA also exposes a second alias "metrics" on 8080 + a UDP port to be filtered out.
        V1EndpointSlice sliceA = slice("demo-a", "IPv4",
                List.of(port("http", 8080, "TCP"), port("metrics", 8080, "TCP"), port("dns", 53, "UDP")),
                List.of(endpoint("10.0.0.1", "uid-1", null)));
        V1EndpointSlice sliceB = slice("demo-b", "IPv4",
                List.of(port("http", 8081, null)),
                List.of(endpoint("10.0.0.2", "uid-2", null)));

        V1Service service = new V1Service()
                .metadata(new V1ObjectMeta().namespace(NS).name(SVC))
                .spec(new V1ServiceSpec().ports(List.of(
                        new V1ServicePort().name("http").port(80).protocol("TCP").targetPort(new IntOrString("http-port")),
                        new V1ServicePort().name("metrics").port(9090).protocol("TCP").targetPort(new IntOrString(8080)))));

        ServiceEndpointSnapshot snapshot = EndpointSliceAggregator.aggregate(NS, SVC, List.of(sliceA, sliceB), service, true);

        // Requesting Service port 80 ("http") returns 10.0.0.1:8080 AND 10.0.0.2:8081.
        IngressBackendPort httpBackend = IngressBackendPort.from(new V1ServiceBackendPort().number(80));
        List<ResolvedEndpoint> httpEndpoints = snapshot.selectRoutableForPort(service, httpBackend, "TCP");
        assertEquals(List.of("10.0.0.1:8080", "10.0.0.2:8081"),
                httpEndpoints.stream().map(ResolvedEndpoint::authority).toList());

        // Requesting Service port "metrics" still preserves its alias on 10.0.0.1:8080.
        IngressBackendPort metricsBackend = IngressBackendPort.from(new V1ServiceBackendPort().name("metrics"));
        List<ResolvedEndpoint> metricsEndpoints = snapshot.selectRoutableForPort(service, metricsBackend, "TCP");
        assertEquals(List.of("10.0.0.1:8080"),
                metricsEndpoints.stream().map(ResolvedEndpoint::authority).toList());

        // Unnamed ServicePort with named targetPort: K8s emits EndpointSlice port with empty/null name.
        V1Service unnamedPortService = new V1Service()
                .metadata(new V1ObjectMeta().namespace(NS).name(SVC))
                .spec(new V1ServiceSpec().ports(List.of(
                        new V1ServicePort().port(80).protocol("TCP").targetPort(new IntOrString("http")))));
        V1EndpointSlice unnamedSlice = slice("demo-unnamed", "IPv4",
                List.of(port("", 8080, "TCP")),
                List.of(endpoint("10.0.0.3", "uid-3", null)));
        ServiceEndpointSnapshot unnamedSnap = EndpointSliceAggregator.aggregate(
                NS, SVC, List.of(unnamedSlice), unnamedPortService, true);
        List<ResolvedEndpoint> unnamedSelected = unnamedSnap.selectRoutableForPort(unnamedPortService, httpBackend, "TCP");
        assertEquals(List.of("10.0.0.3:8080"),
                unnamedSelected.stream().map(ResolvedEndpoint::authority).toList());
    }

    @Test
    public void testDualStackIpv6CanonicalizationAndIpFamiliesFiltering() {
        assertEquals(KubernetesIpFamilyPolicy.PRIMARY, KubernetesIpFamilyPolicy.parse(null));
        assertEquals(KubernetesIpFamilyPolicy.PRIMARY, KubernetesIpFamilyPolicy.parse("primary"));
        assertEquals(KubernetesIpFamilyPolicy.ALL, KubernetesIpFamilyPolicy.parse("all"));
        assertThrows(IllegalArgumentException.class, () -> KubernetesIpFamilyPolicy.parse("invalid"));

        DiscoveryV1EndpointPort httpPort = port("http", 8080, "TCP");
        V1EndpointSlice v4 = slice("demo-v4", "IPv4", List.of(httpPort),
                List.of(endpoint("10.0.0.1", "uid-1", null)));
        // Two equivalent textual forms of the same IPv6 address must deduplicate to canonical RFC 5952 form.
        V1EndpointSlice v6a = slice("demo-v6a", "IPv6", List.of(httpPort),
                List.of(endpoint("2001:0db8:0000:0000::0001", "uid-1", null)));
        V1EndpointSlice v6b = slice("demo-v6b", "IPv6", List.of(httpPort),
                List.of(endpoint("2001:db8::1", "uid-1", null)));
        V1EndpointSlice fqdn = slice("demo-fqdn", "FQDN", List.of(httpPort),
                List.of(endpoint("backend.example.com", null, null)));

        // PRIMARY policy (default) selects only ipFamilies[0]: [IPv6, IPv4] -> IPv6 only; [IPv4, IPv6] -> IPv4 only.
        V1Service v6PrimarySvc = new V1Service()
                .metadata(new V1ObjectMeta().namespace(NS).name(SVC))
                .spec(new V1ServiceSpec().ipFamilies(List.of("IPv6", "IPv4")));
        ServiceEndpointSnapshot v6PrimarySnap = EndpointSliceAggregator.aggregate(
                NS, SVC, List.of(v4, v6a, v6b, fqdn), v6PrimarySvc, true);
        assertEquals(List.of("[2001:db8::1]:8080"),
                v6PrimarySnap.routableEndpoints().stream().map(ResolvedEndpoint::authority).toList());

        V1Service v4PrimarySvc = new V1Service()
                .metadata(new V1ObjectMeta().namespace(NS).name(SVC))
                .spec(new V1ServiceSpec().ipFamilies(List.of("IPv4", "IPv6")));
        ServiceEndpointSnapshot v4PrimarySnap = EndpointSliceAggregator.aggregate(
                NS, SVC, List.of(v4, v6a, fqdn), v4PrimarySvc, true);
        assertEquals(List.of("10.0.0.1:8080"),
                v4PrimarySnap.routableEndpoints().stream().map(ResolvedEndpoint::authority).toList());

        // PRIMARY without Service metadata prefers IPv4 when present, and supports single-stack IPv6 when IPv4 is absent.
        assertEquals(List.of("10.0.0.1:8080"),
                EndpointSliceAggregator.aggregate(NS, SVC, List.of(v4, v6a, fqdn), null, true)
                        .routableEndpoints().stream().map(ResolvedEndpoint::authority).toList());
        assertEquals(List.of("[2001:db8::1]:8080"),
                EndpointSliceAggregator.aggregate(NS, SVC, List.of(v6a, v6b, fqdn), null, true)
                        .routableEndpoints().stream().map(ResolvedEndpoint::authority).toList());

        // Explicit ALL policy emits both families in spec.ipFamilies order.
        ServiceEndpointSnapshot allDualSnap = EndpointSliceAggregator.aggregate(
                NS, SVC, List.of(v4, v6a, v6b, fqdn), v6PrimarySvc,
                new EndpointSliceAggregator.AggregationOptions(true, KubernetesIpFamilyPolicy.ALL));
        assertEquals(List.of("[2001:db8::1]:8080", "10.0.0.1:8080"),
                allDualSnap.routableEndpoints().stream().map(ResolvedEndpoint::authority).toList());

        // Single-stack IPv4 Service filters out IPv6 slices under both PRIMARY and ALL.
        V1Service v4Only = new V1Service()
                .metadata(new V1ObjectMeta().namespace(NS).name(SVC))
                .spec(new V1ServiceSpec().ipFamilies(List.of("IPv4")));
        ServiceEndpointSnapshot v4Snap = EndpointSliceAggregator.aggregate(
                NS, SVC, List.of(v4, v6a, fqdn), v4Only,
                new EndpointSliceAggregator.AggregationOptions(true, KubernetesIpFamilyPolicy.ALL));
        assertEquals(List.of("10.0.0.1:8080"),
                v4Snap.routableEndpoints().stream().map(ResolvedEndpoint::authority).toList());
    }

    @Test
    public void testConditionsNullDefaultsTerminatingAndPublishNotReadyAddresses() {
        DiscoveryV1EndpointPort httpPort = port("http", 8080, "TCP");
        V1EndpointSlice s = slice("demo-cond", "IPv4", List.of(httpPort), List.of(
                endpoint("10.0.0.1", "uid-absent", null),
                endpoint("10.0.0.2", "uid-not-ready", conditions(false, false, false)),
                endpoint("10.0.0.3", "uid-draining", conditions(false, true, true))));

        V1Service defaultSvc = new V1Service().metadata(new V1ObjectMeta().namespace(NS).name(SVC));
        ServiceEndpointSnapshot defaultSnap = EndpointSliceAggregator.aggregate(NS, SVC, List.of(s), defaultSvc, true);
        assertEquals(List.of("10.0.0.1:8080"),
                defaultSnap.routableEndpoints().stream().map(ResolvedEndpoint::authority).toList());
        assertTrue(defaultSnap.endpoints().get(1).isNotReady());
        assertTrue(defaultSnap.endpoints().get(2).isDraining());

        // publishNotReadyAddresses=true admits not-ready (10.0.0.2) but NEVER terminating (10.0.0.3).
        V1Service publishNotReadySvc = new V1Service()
                .metadata(new V1ObjectMeta().namespace(NS).name(SVC))
                .spec(new V1ServiceSpec().publishNotReadyAddresses(true));
        ServiceEndpointSnapshot pnrSnap = EndpointSliceAggregator.aggregate(NS, SVC, List.of(s), publishNotReadySvc, true);
        assertEquals(List.of("10.0.0.1:8080", "10.0.0.2:8080"),
                pnrSnap.routableEndpoints().stream().map(ResolvedEndpoint::authority).toList());
    }

    @Test
    public void testStaleServiceOwnerUidIgnoredAndEmptySetsHandled() {
        DiscoveryV1EndpointPort httpPort = port("http", 8080, "TCP");
        V1EndpointSlice staleSlice = slice("demo-stale", "IPv4", List.of(httpPort),
                List.of(endpoint("10.0.0.1", "uid-1", null)));
        staleSlice.getMetadata().setOwnerReferences(List.of(
                new V1OwnerReference().kind("Service").name(SVC).uid("svc-uid-old")));

        V1EndpointSlice reassignedSlice = slice("demo-reassigned", "IPv4", List.of(httpPort),
                List.of(endpoint("10.0.0.3", "uid-3", null)));
        reassignedSlice.getMetadata().setOwnerReferences(List.of(
                new V1OwnerReference().kind("Service").name("other-svc").uid("other-svc-uid")));

        V1EndpointSlice currentSlice = slice("demo-curr", "IPv4", List.of(httpPort),
                List.of(endpoint("10.0.0.2", "uid-2", null)));
        currentSlice.getMetadata().setOwnerReferences(List.of(
                new V1OwnerReference().kind("Service").name(SVC).uid("svc-uid-new")));

        V1Service recreatedService = new V1Service()
                .metadata(new V1ObjectMeta().namespace(NS).name(SVC).uid("svc-uid-new"));

        ServiceEndpointSnapshot snap = EndpointSliceAggregator.aggregate(
                NS, SVC, List.of(staleSlice, reassignedSlice, currentSlice), recreatedService, true);
        assertEquals(List.of("10.0.0.2:8080"),
                snap.routableEndpoints().stream().map(ResolvedEndpoint::authority).toList());

        // Even when the Service object has no UID yet, a slice owned by another Service name is rejected.
        V1Service serviceWithoutUid = new V1Service()
                .metadata(new V1ObjectMeta().namespace(NS).name(SVC));
        ServiceEndpointSnapshot noUidSnap = EndpointSliceAggregator.aggregate(
                NS, SVC, List.of(reassignedSlice, currentSlice), serviceWithoutUid, true);
        assertEquals(List.of("10.0.0.2:8080"),
                noUidSnap.routableEndpoints().stream().map(ResolvedEndpoint::authority).toList());

        ServiceEndpointSnapshot emptySnap = EndpointSliceAggregator.aggregate(NS, SVC, List.of(), recreatedService, true);
        assertTrue(emptySnap.endpoints().isEmpty());
        assertTrue(emptySnap.isSynced());
    }

    @Test
    public void testTargetUidSanitizationRejectsInvalidAndOversizedInstanceIds() {
        assertNull(ResolvedEndpoint.sanitizeTargetUid(null));
        assertNull(ResolvedEndpoint.sanitizeTargetUid("   "));
        assertNull(ResolvedEndpoint.sanitizeTargetUid("ns:pod:1"));
        assertNull(ResolvedEndpoint.sanitizeTargetUid("pod/with/slash"));
        assertNull(ResolvedEndpoint.sanitizeTargetUid("pod with space"));
        assertNull(ResolvedEndpoint.sanitizeTargetUid("u".repeat(ResolvedEndpoint.MAX_TARGET_UID_LENGTH + 1)));
        assertEquals("pod-uid_1.a", ResolvedEndpoint.sanitizeTargetUid("  pod-uid_1.a  "));

        DiscoveryV1EndpointPort httpPort = port("http", 8080, "TCP");
        V1EndpointSlice slice = slice("uid-slice", "IPv4", List.of(httpPort), List.of(
                endpoint("10.0.0.1", "valid-uid-1", null),
                endpoint("10.0.0.2", "bad:colon:uid", null),
                endpoint("10.0.0.3", "x".repeat(ResolvedEndpoint.MAX_TARGET_UID_LENGTH + 1), null)));
        ServiceEndpointSnapshot sliceSnap = EndpointSliceAggregator.aggregate(NS, SVC, List.of(slice), null, true);
        assertEquals("valid-uid-1", sliceSnap.endpoints().get(0).targetUid());
        assertNull(sliceSnap.endpoints().get(1).targetUid());
        assertNull(sliceSnap.endpoints().get(2).targetUid());
        assertFalse(DiscoveryUpstreamConverter.hasLifecycleMetadata(
                List.of(sliceSnap.endpoints().get(1), sliceSnap.endpoints().get(2))));
        DiscoveryUpstreamData badConverted = DiscoveryUpstreamConverter.toDiscoveryUpstream(
                new ResolvedEndpoint("10.0.0.4", EndpointAddressFamily.IPV4, 8080, "http", "TCP",
                        true, true, false, true, "bad:uid"), "http://", 100);
        assertFalse(badConverted.getProps().contains("instanceId"));

        Cache<V1Endpoints> legacyCache = new Cache<>();
        legacyCache.add(new V1EndpointsBuilder()
                .withNewMetadata().withNamespace(NS).withName(SVC).endMetadata()
                .withSubsets(new V1EndpointSubsetBuilder()
                        .withAddresses(new V1EndpointAddress().ip("10.0.0.5")
                                .targetRef(new V1ObjectReference().uid("bad:legacy:uid")))
                        .withPorts(new CoreV1EndpointPort().port(8080).protocol("TCP"))
                        .build())
                .build());
        ServiceEndpointSnapshot legacySnap = new LegacyEndpointsDiscovery(new Lister<>(legacyCache))
                .resolve(NS, SVC, null);
        assertNull(legacySnap.endpoints().get(0).targetUid());
    }

    @Test
    public void testIngressPortMismatchFallsBackWhileGatewayApiStaysStrict() {
        V1Service service = new V1Service()
                .metadata(new V1ObjectMeta().namespace(NS).name(SVC))
                .spec(new V1ServiceSpec().ports(List.of(
                        new V1ServicePort().name("http").port(80).targetPort(new IntOrString(8080)).protocol("TCP"))));
        V1EndpointSlice slice = slice("port-fallback", "IPv4",
                List.of(port("http", 8080, "TCP")),
                List.of(endpoint("10.0.0.1", "uid-1", null)));
        ServiceEndpointSnapshot snapshot = EndpointSliceAggregator.aggregate(NS, SVC, List.of(slice), service, true);

        // Ingress specifies container port 8080 directly when Service maps 80 -> 8080: resolves to 8080.
        List<ResolvedEndpoint> containerPortMatched = snapshot.selectForIngressPort(
                service, IngressBackendPort.from(new V1ServiceBackendPort().number(8080)), "TCP");
        assertEquals(List.of("10.0.0.1:8080"),
                containerPortMatched.stream().map(ResolvedEndpoint::authority).toList());

        // Ingress specifies completely unmatched port: falls back to first TCP endpoint port (legacy semantics).
        List<ResolvedEndpoint> unmatchedFallback = snapshot.selectForIngressPort(
                service, IngressBackendPort.from(new V1ServiceBackendPort().number(9999)), "TCP");
        assertEquals(List.of("10.0.0.1:8080"),
                unmatchedFallback.stream().map(ResolvedEndpoint::authority).toList());

        // Gateway API selectForPort remains strict against Service.spec.ports.
        assertTrue(snapshot.selectForPort(
                service, IngressBackendPort.from(new V1ServiceBackendPort().number(8080)), "TCP").isEmpty());
    }

    @Test
    public void testNamedPortCollisionAndCrossPortFallbackGuard() {
        V1Service service = new V1Service()
                .metadata(new V1ObjectMeta().namespace(NS).name(SVC))
                .spec(new V1ServiceSpec().ports(List.of(
                        new V1ServicePort().name("api").port(80).targetPort(new IntOrString("http")).protocol("TCP"),
                        new V1ServicePort().name("http").port(9090).targetPort(new IntOrString(9090)).protocol("TCP"))));
        V1EndpointSlice metricsOnlySlice = slice("metrics-only", "IPv4",
                List.of(port("http", 9090, "TCP")),
                List.of(endpoint("10.0.0.1", "uid-1", null)));
        ServiceEndpointSnapshot snapshot = EndpointSliceAggregator.aggregate(
                NS, SVC, List.of(metricsOnlySlice), service, true);

        // Named targetPort on ServicePort "api" must not match another ServicePort literally named "http".
        assertTrue(snapshot.selectForPort(
                service, IngressBackendPort.from(new V1ServiceBackendPort().number(80)), "TCP").isEmpty());

        // Requested port matched Service.spec.ports ("api" -> 80) with no endpoints yet: must NOT cross-route to 9090.
        assertTrue(snapshot.selectForIngressPort(
                service, IngressBackendPort.from(new V1ServiceBackendPort().number(80)), "TCP").isEmpty());

        // Requested port absent from Service.spec.ports (e.g. 9999): still falls back to first TCP endpoint port.
        assertEquals(List.of("10.0.0.1:9090"), snapshot.selectForIngressPort(
                        service, IngressBackendPort.from(new V1ServiceBackendPort().number(9999)), "TCP")
                .stream().map(ResolvedEndpoint::authority).toList());
    }

    @Test
    public void testPortlessEndpointSliceRetainedAndBoundToTargetPort() {
        V1EndpointSlice portlessSlice = slice("portless-slice", "IPv4", List.of(),
                List.of(endpoint("10.0.0.9", "uid-9", null)));
        V1Service service = new V1Service()
                .metadata(new V1ObjectMeta().namespace(NS).name(SVC))
                .spec(new V1ServiceSpec().ports(List.of(
                        new V1ServicePort().name("http").port(80).targetPort(new IntOrString(8080)).protocol("TCP"))));
        ServiceEndpointSnapshot snapshot = EndpointSliceAggregator.aggregate(
                NS, SVC, List.of(portlessSlice), service, true);

        assertEquals(1, snapshot.endpoints().size());
        assertEquals(0, snapshot.endpoints().get(0).port());
        assertEquals(List.of("10.0.0.9:8080"), snapshot.selectRoutableForPort(
                        service, IngressBackendPort.from(new V1ServiceBackendPort().number(80)), "TCP")
                .stream().map(ResolvedEndpoint::authority).toList());
    }

    private static V1EndpointSlice slice(final String name,
                                         final String addressType,
                                         final List<DiscoveryV1EndpointPort> ports,
                                         final List<V1Endpoint> endpoints) {
        return new V1EndpointSlice()
                .metadata(new V1ObjectMeta()
                        .namespace(NS)
                        .name(name)
                        .labels(Map.of(EndpointSliceAggregator.SERVICE_NAME_LABEL, SVC)))
                .addressType(addressType)
                .ports(ports)
                .endpoints(endpoints);
    }

    private static DiscoveryV1EndpointPort port(final String name, final int number, final String protocol) {
        return new DiscoveryV1EndpointPort().name(name).port(number).protocol(protocol);
    }

    private static V1Endpoint endpoint(final String address, final String uid, final V1EndpointConditions conditions) {
        V1Endpoint ep = new V1Endpoint().addresses(List.of(address)).conditions(conditions);
        if (Objects.nonNull(uid)) {
            ep.targetRef(new V1ObjectReference().kind("Pod").uid(uid));
        }
        return ep;
    }

    private static V1EndpointConditions conditions(final Boolean ready, final Boolean serving, final Boolean terminating) {
        return new V1EndpointConditions().ready(ready).serving(serving).terminating(terminating);
    }
}
