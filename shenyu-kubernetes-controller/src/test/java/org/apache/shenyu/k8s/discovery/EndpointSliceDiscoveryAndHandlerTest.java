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
import io.kubernetes.client.informer.cache.Cache;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.models.CoreV1EndpointPort;
import io.kubernetes.client.openapi.models.DiscoveryV1EndpointPort;
import io.kubernetes.client.openapi.models.V1Endpoint;
import io.kubernetes.client.openapi.models.V1EndpointAddress;
import io.kubernetes.client.openapi.models.V1EndpointSlice;
import io.kubernetes.client.openapi.models.V1EndpointSubset;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1ObjectReference;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServiceSpec;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link EndpointSliceDiscovery}, {@link LegacyEndpointsDiscovery},
 * and {@link EndpointSliceEventHandler}.
 */
public final class EndpointSliceDiscoveryAndHandlerTest {

    @Test
    @SuppressWarnings("unchecked")
    public void testEndpointSliceDiscoveryIndexesByServiceAndTracksSyncState() {
        Cache<V1EndpointSlice> cache = new Cache<>();
        SharedIndexInformer<V1EndpointSlice> informer = mock(SharedIndexInformer.class);
        when(informer.getIndexer()).thenReturn(cache);
        doAnswer(inv -> {
            cache.addIndexers(inv.getArgument(0));
            return null;
        }).when(informer).addIndexers(anyMap());
        when(informer.hasSynced()).thenReturn(false, true, true);

        EndpointSliceDiscovery discovery = new EndpointSliceDiscovery(informer);
        assertFalse(discovery.hasSynced());

        V1EndpointSlice sliceA = new V1EndpointSlice()
                .metadata(new V1ObjectMeta().namespace("ns1").name("svc-a-1")
                        .labels(Map.of(EndpointSliceAggregator.SERVICE_NAME_LABEL, "svc-a")))
                .addressType("IPv4")
                .ports(List.of(new DiscoveryV1EndpointPort().name("http").port(8080).protocol("TCP")))
                .endpoints(List.of(new V1Endpoint().addresses(List.of("10.0.0.1"))));
        V1EndpointSlice sliceB = new V1EndpointSlice()
                .metadata(new V1ObjectMeta().namespace("ns1").name("svc-b-1")
                        .labels(Map.of(EndpointSliceAggregator.SERVICE_NAME_LABEL, "svc-b")))
                .addressType("IPv4")
                .ports(List.of(new DiscoveryV1EndpointPort().name("http").port(9090).protocol("TCP")))
                .endpoints(List.of(new V1Endpoint().addresses(List.of("10.0.0.2"))));

        cache.add(sliceA);
        cache.add(sliceB);

        clearInvocations(informer);
        ServiceEndpointSnapshot snapA = discovery.resolve("ns1", "svc-a", null);
        InOrder order = inOrder(informer);
        order.verify(informer).hasSynced();
        order.verify(informer).getIndexer();
        assertTrue(snapA.isSynced());
        assertEquals(List.of("10.0.0.1:8080"),
                snapA.routableEndpoints().stream().map(ResolvedEndpoint::authority).toList());

        // Relist / store update replaces sliceA with empty endpoints -> authoritative store reflects empty set.
        V1EndpointSlice emptySliceA = new V1EndpointSlice()
                .metadata(new V1ObjectMeta().namespace("ns1").name("svc-a-1")
                        .labels(Map.of(EndpointSliceAggregator.SERVICE_NAME_LABEL, "svc-a")))
                .addressType("IPv4")
                .ports(List.of(new DiscoveryV1EndpointPort().name("http").port(8080).protocol("TCP")))
                .endpoints(List.of());
        cache.update(emptySliceA);
        assertTrue(discovery.resolve("ns1", "svc-a", null).endpoints().isEmpty());
    }

    @Test
    public void testLegacyEndpointsDiscoveryProducesCompatibleSnapshot() {
        Cache<V1Endpoints> cache = new Cache<>();
        V1Endpoints endpoints = new V1Endpoints()
                .metadata(new V1ObjectMeta().namespace("default").name("legacy-svc"))
                .subsets(List.of(new V1EndpointSubset()
                        .ports(List.of(new CoreV1EndpointPort().name("http").port(8080).protocol("TCP")))
                        .addresses(List.of(new V1EndpointAddress().ip("2001:0db8::1")
                                .targetRef(new V1ObjectReference().uid("pod-1"))))
                        .notReadyAddresses(List.of(new V1EndpointAddress().ip("10.0.0.5")
                                .targetRef(new V1ObjectReference().uid("pod-2"))))));
        cache.add(endpoints);

        LegacyEndpointsDiscovery discovery = new LegacyEndpointsDiscovery(new Lister<>(cache));
        assertTrue(discovery.hasSynced());

        ServiceEndpointSnapshot defaultSnap = discovery.resolve("default", "legacy-svc", null);
        assertEquals(List.of("[2001:db8::1]:8080"),
                defaultSnap.routableEndpoints().stream().map(ResolvedEndpoint::authority).toList());
        assertEquals("pod-1", defaultSnap.routableEndpoints().get(0).targetUid());

        V1Service publishNotReady = new V1Service()
                .metadata(new V1ObjectMeta().namespace("default").name("legacy-svc"))
                .spec(new V1ServiceSpec().publishNotReadyAddresses(true));
        ServiceEndpointSnapshot pnrSnap = discovery.resolve("default", "legacy-svc", publishNotReady);
        assertEquals(List.of("10.0.0.5:8080", "[2001:db8::1]:8080"),
                pnrSnap.routableEndpoints().stream().map(ResolvedEndpoint::authority).toList());
    }

    @Test
    public void testEventHandlerNotifiesOldAndNewServiceOnLabelChangeAndTombstoneDelete() {
        List<String> notified = new ArrayList<>();
        EndpointSliceEventHandler handler = new EndpointSliceEventHandler((ns, svc) -> notified.add(ns + "/" + svc));

        V1EndpointSlice initial = new V1EndpointSlice()
                .metadata(new V1ObjectMeta().namespace("default").name("slice-1")
                        .labels(Map.of(EndpointSliceAggregator.SERVICE_NAME_LABEL, "svc-old")));
        handler.onAdd(initial);
        assertEquals(List.of("default/svc-old"), notified);

        // Label reassigned from svc-old -> svc-new: BOTH must be notified to clear ghost endpoints.
        notified.clear();
        V1EndpointSlice reassigned = new V1EndpointSlice()
                .metadata(new V1ObjectMeta().namespace("default").name("slice-1")
                        .labels(Map.of(EndpointSliceAggregator.SERVICE_NAME_LABEL, "svc-new")));
        handler.onUpdate(initial, reassigned);
        assertEquals(List.of("default/svc-old", "default/svc-new"), notified);

        // Delete event where tombstone lacks labels still notifies tracked svc-new.
        notified.clear();
        V1EndpointSlice tombstoneWithoutLabels = new V1EndpointSlice()
                .metadata(new V1ObjectMeta().namespace("default").name("slice-1"));
        handler.onDelete(tombstoneWithoutLabels, true);
        assertEquals(List.of("default/svc-new"), notified);
    }
}
