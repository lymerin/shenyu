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

package org.apache.shenyu.admin.listener.http;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.shenyu.admin.config.properties.HttpSyncProperties;
import org.apache.shenyu.admin.listener.AbstractDataChangedListener;
import org.apache.shenyu.admin.listener.ConfigDataCache;
import org.apache.shenyu.admin.model.vo.NamespaceVO;
import org.apache.shenyu.admin.service.AiProxyApiKeyService;
import org.apache.shenyu.admin.service.AppAuthService;
import org.apache.shenyu.admin.service.DiscoveryUpstreamService;
import org.apache.shenyu.admin.service.MetaDataService;
import org.apache.shenyu.admin.service.NamespacePluginService;
import org.apache.shenyu.admin.service.NamespaceService;
import org.apache.shenyu.admin.service.ProxySelectorService;
import org.apache.shenyu.admin.service.RuleService;
import org.apache.shenyu.admin.service.SelectorService;
import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.dto.ConfigData;
import org.apache.shenyu.common.dto.DiscoverySyncData;
import org.apache.shenyu.common.dto.DiscoverySyncPayload;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.enums.ConfigGroupEnum;
import org.apache.shenyu.common.enums.DataEventTypeEnum;
import org.apache.shenyu.common.utils.GsonUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockAsyncContext;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TimeZone;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Verifies HTTP long-polling compact Discovery negotiation, representation-isolated MD5 caches,
 * mixed-fleet anti-refresh-storm behavior, empty-snapshot clearing, and namespace isolation.
 */
public final class HttpCompactDiscoverySyncTest {

    private static final String NS_A = "http-compact-ns-a";

    private static final String NS_B = "http-compact-ns-b";

    private DiscoveryUpstreamService discoveryUpstreamService;

    private NamespaceService namespaceService;

    private HttpLongPollingDataChangedListener enabledListener;

    private HttpLongPollingDataChangedListener disabledListener;

    @BeforeEach
    public void setUp() {
        clearCache();
        discoveryUpstreamService = mock(DiscoveryUpstreamService.class);
        namespaceService = mock(NamespaceService.class);
        when(namespaceService.findByNamespaceId(anyString())).thenReturn(new NamespaceVO());

        HttpSyncProperties enabledProps = new HttpSyncProperties();
        enabledProps.setCompactDiscoveryPayload(true);
        enabledListener = createListener(enabledProps);

        HttpSyncProperties disabledProps = new HttpSyncProperties();
        disabledProps.setCompactDiscoveryPayload(false);
        disabledListener = createListener(disabledProps);
    }

    @AfterEach
    public void tearDown() {
        enabledListener.destroy();
        disabledListener.destroy();
        clearCache();
    }

    @Test
    public void testMixedFleetRepresentationIsolatedMd5PreventsRefreshStorm() throws Exception {
        DiscoverySyncData source = discovery(NS_A, "sel-1", "10.0.0.1:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 10, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 10, 1, 0)));
        final String originalSourceJson = GsonUtils.getInstance().toJson(source);
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(source));

        seedOtherGroups(enabledListener, NS_A);
        enabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(source), DataEventTypeEnum.UPDATE);

        ConfigData<?> legacy = enabledListener.fetchDiscoveryConfig(NS_A, false);
        ConfigData<?> compact = enabledListener.fetchDiscoveryConfig(NS_A, true);

        assertEquals(originalSourceJson, GsonUtils.getInstance().toJson(source));
        assertInstanceOf(DiscoverySyncData.class, legacy.getData().get(0));
        assertInstanceOf(DiscoverySyncPayload.class, compact.getData().get(0));
        assertNotEquals(legacy.getMd5(), compact.getMd5());

        // Jackson serialization (used by ConfigController) omits omitted fields and preserves dateCreated.
        ObjectMapper mapper = new ObjectMapper();
        mapper.setTimeZone(TimeZone.getDefault());
        JsonObject compactJson = JsonParser.parseString(mapper.writeValueAsString(compact)).getAsJsonObject();
        JsonObject item = compactJson.getAsJsonArray("data").get(0).getAsJsonObject();
        assertFalse(item.has("discoveryHandlerId"));
        assertEquals("tcp-route", item.get("selectorName").getAsString());
        JsonObject upstream = item.getAsJsonArray("upstreamDataList").get(0).getAsJsonObject();
        assertFalse(upstream.has("id"));
        assertFalse(upstream.has("dateUpdated"));
        assertFalse(upstream.has("discoveryHandlerId"));
        assertFalse(upstream.has("namespaceId"));
        assertEquals("2026-10-18 10:00:00", upstream.get("dateCreated").getAsString());

        // Both legacy and compact clients polling with their own MD5 report zero changed groups (no refresh storm).
        assertTrue(compareChangedGroups(enabledListener, NS_A, legacy, null).isEmpty());
        assertTrue(compareChangedGroups(enabledListener, NS_A, compact, Constants.COMPACT_DISCOVERY_PAYLOAD_V1).isEmpty());

        // Metadata-only DB update (dateUpdated changed, runtime fields unchanged): legacy MD5 changes, compact MD5 stays stable.
        DiscoverySyncData metadataOnly = discovery(NS_A, "sel-1", "10.0.0.1:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 10, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 10, 5, 0)));
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(metadataOnly));
        enabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(metadataOnly), DataEventTypeEnum.UPDATE);

        assertEquals(List.of(ConfigGroupEnum.DISCOVER_UPSTREAM), compareChangedGroups(enabledListener, NS_A, legacy, null));
        assertTrue(compareChangedGroups(enabledListener, NS_A, compact, Constants.COMPACT_DISCOVERY_PAYLOAD_V1).isEmpty());

        // Runtime field change updates both representations.
        DiscoverySyncData runtimeChanged = discovery(NS_A, "sel-1", "10.0.0.2:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 10, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 10, 6, 0)));
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(runtimeChanged));
        enabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(runtimeChanged), DataEventTypeEnum.UPDATE);

        assertEquals(List.of(ConfigGroupEnum.DISCOVER_UPSTREAM), compareChangedGroups(enabledListener, NS_A, compact, Constants.COMPACT_DISCOVERY_PAYLOAD_V1));
        ConfigData<?> compactAfter = enabledListener.fetchDiscoveryConfig(NS_A, true);
        assertTrue(compareChangedGroups(enabledListener, NS_A, compactAfter, Constants.COMPACT_DISCOVERY_PAYLOAD_V1).isEmpty());

        // Authoritative empty snapshot clears upstreams cleanly in compact cache too.
        DiscoverySyncData emptyUpstreams = discovery(NS_A, "sel-1", "10.0.0.2:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 10, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 10, 7, 0)));
        emptyUpstreams.setUpstreamDataList(Collections.emptyList());
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(emptyUpstreams));
        enabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(emptyUpstreams), DataEventTypeEnum.UPDATE);

        ConfigData<?> compactEmpty = enabledListener.fetchDiscoveryConfig(NS_A, true);
        JsonArray emptyList = JsonParser.parseString(mapper.writeValueAsString(compactEmpty)).getAsJsonObject()
                .getAsJsonArray("data").get(0).getAsJsonObject().getAsJsonArray("upstreamDataList");
        assertTrue(emptyList.isEmpty());
    }

    @Test
    public void testDisabledAdminAndUnknownCapabilityFallBackToLegacy() {
        DiscoverySyncData source = discovery(NS_A, "sel-legacy", "10.0.0.5:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 11, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 11, 1, 0)));
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(source));
        seedOtherGroups(disabledListener, NS_A);
        disabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(source), DataEventTypeEnum.UPDATE);

        // Admin disabled: compact-v1 client gets legacy representation and legacy MD5, so next poll does not loop.
        ConfigData<?> fromDisabled = disabledListener.fetchDiscoveryConfig(NS_A, true);
        assertInstanceOf(DiscoverySyncData.class, fromDisabled.getData().get(0));
        assertTrue(compareChangedGroups(disabledListener, NS_A, fromDisabled, Constants.COMPACT_DISCOVERY_PAYLOAD_V1).isEmpty());

        // Admin enabled, unknown capability "compact-v2": compared against legacy cache.
        clearCache();
        seedOtherGroups(enabledListener, NS_A);
        enabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(source), DataEventTypeEnum.UPDATE);
        ConfigData<?> legacy = enabledListener.fetchDiscoveryConfig(NS_A, false);
        assertTrue(compareChangedGroups(enabledListener, NS_A, legacy, "compact-v2").isEmpty());
    }

    @Test
    public void testNamespaceIsolationForCompactDiscoveryCache() {
        DiscoverySyncData dataA = discovery(NS_A, "sel-a", "10.0.0.1:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 12, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 12, 1, 0)));
        DiscoverySyncData dataB = discovery(NS_B, "sel-b", "10.0.0.2:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 12, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 12, 1, 0)));
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(dataA));
        when(discoveryUpstreamService.listAllByNamespaceId(NS_B)).thenReturn(Collections.singletonList(dataB));

        ConfigData<?> compactA = enabledListener.fetchDiscoveryConfig(NS_A, true);
        ConfigData<?> compactB = enabledListener.fetchDiscoveryConfig(NS_B, true);

        assertEquals("sel-a", ((DiscoverySyncPayload) compactA.getData().get(0)).selectorId());
        assertEquals("sel-b", ((DiscoverySyncPayload) compactB.getData().get(0)).selectorId());
        assertNotEquals(compactA.getMd5(), compactB.getMd5());
    }

    @Test
    public void testMetadataOnlyUpdateDoesNotWakeCompactLongPollingClient() throws Exception {
        DiscoverySyncData initial = discovery(NS_A, "sel-poll", "10.0.0.1:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 13, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 13, 1, 0)));
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(initial));
        seedOtherGroups(enabledListener, NS_A);
        enabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(initial), DataEventTypeEnum.UPDATE);

        ConfigData<?> legacy = enabledListener.fetchDiscoveryConfig(NS_A, false);
        ConfigData<?> compact = enabledListener.fetchDiscoveryConfig(NS_A, true);

        MockHttpServletResponse legacyResp = new MockHttpServletResponse();
        MockHttpServletRequest legacyReq = buildLongPollRequest(enabledListener, NS_A, legacy, null, legacyResp);
        MockHttpServletResponse compactResp = new MockHttpServletResponse();
        MockHttpServletRequest compactReq = buildLongPollRequest(
                enabledListener, NS_A, compact, Constants.COMPACT_DISCOVERY_PAYLOAD_V1, compactResp);

        enabledListener.doLongPolling(legacyReq, legacyResp);
        enabledListener.doLongPolling(compactReq, compactResp);
        awaitQueuedClients(enabledListener, NS_A, 2);

        // Metadata-only update (dateUpdated changed): wakes legacy client ONLY; compact client stays parked.
        DiscoverySyncData metadataOnly = discovery(NS_A, "sel-poll", "10.0.0.1:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 13, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 13, 5, 0)));
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(metadataOnly));
        enabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(metadataOnly), DataEventTypeEnum.UPDATE);

        awaitNonEmptyResponse(legacyResp);
        assertTrue(legacyResp.getContentAsString().contains("DISCOVER_UPSTREAM"));
        assertTrue(compactResp.getContentAsString().isEmpty());
        assertEquals(1, enabledListener.getClientsMap().get(NS_A).size());

        // Runtime change: now wakes the parked compact client.
        DiscoverySyncData runtimeChange = discovery(NS_A, "sel-poll", "10.0.0.9:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 13, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 13, 6, 0)));
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(runtimeChange));
        enabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(runtimeChange), DataEventTypeEnum.UPDATE);

        awaitNonEmptyResponse(compactResp);
        assertTrue(compactResp.getContentAsString().contains("DISCOVER_UPSTREAM"));
    }

    @Test
    public void testSourceAndLegacyFetchMutationIsolation() {
        Timestamp created = Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 15, 0, 0));
        DiscoverySyncData source = discovery(NS_A, "sel-mut", "10.0.0.1:8080",
                created, Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 15, 1, 0)));
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(source));
        enabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(source), DataEventTypeEnum.UPDATE);

        // Mutating source DTO and Timestamp after cache update must not affect cached legacy or compact fetches.
        source.setSelectorId("mutated-source");
        created.setTime(0L);

        DiscoverySyncData legacyFirst = (DiscoverySyncData) enabledListener.fetchDiscoveryConfig(NS_A, false).getData().get(0);
        assertEquals("sel-mut", legacyFirst.getSelectorId());
        legacyFirst.setSelectorId("mutated-fetched");
        DiscoverySyncData legacySecond = (DiscoverySyncData) enabledListener.fetchDiscoveryConfig(NS_A, false).getData().get(0);
        assertEquals("sel-mut", legacySecond.getSelectorId());

        DiscoverySyncPayload compact = (DiscoverySyncPayload) enabledListener.fetchDiscoveryConfig(NS_A, true).getData().get(0);
        assertEquals("sel-mut", compact.selectorId());
        assertEquals(Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 15, 0, 0)),
                compact.upstreamDataList().get(0).dateCreated());
    }

    @Test
    public void testParkedCompactClientRetainsFuturesAndLivenessDuringLegacyWakeup() throws Exception {
        DiscoverySyncData initial = discovery(NS_A, "sel-liveness", "10.0.0.1:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 16, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 16, 1, 0)));
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(initial));
        seedOtherGroups(enabledListener, NS_A);
        enabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(initial), DataEventTypeEnum.UPDATE);

        ConfigData<?> legacy = enabledListener.fetchDiscoveryConfig(NS_A, false);
        ConfigData<?> compact = enabledListener.fetchDiscoveryConfig(NS_A, true);

        MockHttpServletResponse legacyResp = new MockHttpServletResponse();
        MockHttpServletRequest legacyReq = buildLongPollRequest(enabledListener, NS_A, legacy, null, legacyResp);
        MockHttpServletResponse compactResp = new MockHttpServletResponse();
        MockHttpServletRequest compactReq = buildLongPollRequest(
                enabledListener, NS_A, compact, Constants.COMPACT_DISCOVERY_PAYLOAD_V1, compactResp);
        compactReq.addHeader("X-Real-PORT", "9195");

        enabledListener.doLongPolling(legacyReq, legacyResp);
        enabledListener.doLongPolling(compactReq, compactResp);
        awaitQueuedClients(enabledListener, NS_A, 2);

        Object compactClient = findParkedCompactClient(enabledListener, NS_A);
        assertNotNull(compactClient);
        ScheduledFuture<?> timeoutFuture = (ScheduledFuture<?>) ReflectionTestUtils.getField(compactClient, "asyncTimeoutFuture");
        ScheduledFuture<?> heartbeatFuture = (ScheduledFuture<?>) ReflectionTestUtils.getField(compactClient, "heartbeatFuture");
        assertNotNull(timeoutFuture);
        assertNotNull(heartbeatFuture);

        DiscoverySyncData metadataOnly = discovery(NS_A, "sel-liveness", "10.0.0.1:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 16, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 16, 5, 0)));
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(metadataOnly));
        enabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(metadataOnly), DataEventTypeEnum.UPDATE);

        awaitNonEmptyResponse(legacyResp);
        assertTrue(enabledListener.getClientsMap().get(NS_A).contains(compactClient));
        assertFalse(timeoutFuture.isCancelled());
        assertFalse(heartbeatFuture.isCancelled());

        ReflectionTestUtils.invokeMethod(compactClient, "refreshLiveness");
        assertTrue(enabledListener.getClientsMap().get(NS_A).contains(compactClient));
        assertFalse(timeoutFuture.isCancelled());
        assertFalse(heartbeatFuture.isCancelled());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLazyCompactCacheAndNullJsonForTypedSnapshot() {
        DiscoverySyncData source = discovery(NS_A, "sel-lazy", "10.0.0.7:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 17, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 17, 1, 0)));
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(source));

        enabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(source), DataEventTypeEnum.UPDATE);
        Map<String, ConfigDataCache> cache = (Map<String, ConfigDataCache>) ReflectionTestUtils.getField(
                AbstractDataChangedListener.class, "CACHE");
        String compactKey = HttpLongPollingDataChangedListener.buildCompactDiscoveryCacheKey(NS_A);
        assertFalse(cache.containsKey(compactKey));

        ConfigData<?> compact = enabledListener.fetchDiscoveryConfig(NS_A, true);
        assertEquals(1, compact.getData().size());
        ConfigDataCache compactCache = cache.get(compactKey);
        assertNotNull(compactCache);
        assertNotNull(compactCache.getData());
        assertNull(compactCache.getJson());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testOverlappingRebuildsKeepMonotonicLastModifyTime() {
        DiscoverySyncData initial = discovery(NS_A, "sel-mono", "10.0.0.1:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 18, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 18, 1, 0)));
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(initial));
        enabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(initial), DataEventTypeEnum.UPDATE);
        final ConfigData<?> firstCompact = enabledListener.fetchDiscoveryConfig(NS_A, true);

        Map<String, ConfigDataCache> cache = (Map<String, ConfigDataCache>) ReflectionTestUtils.getField(
                AbstractDataChangedListener.class, "CACHE");
        String legacyKey = HttpLongPollingDataChangedListener.buildCacheKey(NS_A, ConfigGroupEnum.DISCOVER_UPSTREAM.name());
        String compactKey = HttpLongPollingDataChangedListener.buildCompactDiscoveryCacheKey(NS_A);
        long seededTime = System.currentTimeMillis() + 5000L;
        cache.put(legacyKey, new ConfigDataCache(legacyKey, "[]", "seed-legacy", seededTime, NS_A));
        cache.put(compactKey, ConfigDataCache.create(compactKey, NS_A, "seed-compact", seededTime, Collections.emptyList()));

        DiscoverySyncData updated = discovery(NS_A, "sel-mono", "10.0.0.2:8080",
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 18, 0, 0)),
                Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 18, 2, 0)));
        when(discoveryUpstreamService.listAllByNamespaceId(NS_A)).thenReturn(Collections.singletonList(updated));
        enabledListener.onDiscoveryUpstreamChanged(Collections.singletonList(updated), DataEventTypeEnum.UPDATE);

        ConfigDataCache legacyAfter = cache.get(legacyKey);
        ConfigDataCache compactAfter = cache.get(compactKey);
        assertNotEquals("seed-legacy", legacyAfter.getMd5());
        assertNotEquals(firstCompact.getMd5(), compactAfter.getMd5());
        assertTrue(legacyAfter.getLastModifyTime() >= seededTime);
        assertTrue(compactAfter.getLastModifyTime() >= seededTime);
    }

    private Object findParkedCompactClient(final HttpLongPollingDataChangedListener listener, final String namespaceId) {
        for (Object client : listener.getClientsMap().get(namespaceId)) {
            if (Boolean.TRUE.equals(ReflectionTestUtils.getField(client, "compactDiscovery"))) {
                return client;
            }
        }
        return null;
    }

    private MockHttpServletRequest buildLongPollRequest(final HttpLongPollingDataChangedListener listener,
                                                        final String namespaceId,
                                                        final ConfigData<?> discoveryData,
                                                        final String capabilityHeader,
                                                        final MockHttpServletResponse response) {
        MockHttpServletRequest request = new MockHttpServletRequest() {
            @Override
            public jakarta.servlet.AsyncContext startAsync() {
                MockAsyncContext context = new MockAsyncContext(this, response);
                setAsyncContext(context);
                return context;
            }
        };
        request.setAsyncSupported(true);
        request.setParameter("namespaceId", namespaceId);
        if (Objects.nonNull(capabilityHeader)) {
            request.addHeader(Constants.X_SHENYU_DISCOVERY_PAYLOAD, capabilityHeader);
        }
        for (ConfigGroupEnum group : ConfigGroupEnum.values()) {
            ConfigData<?> cfg = group == ConfigGroupEnum.DISCOVER_UPSTREAM
                    ? discoveryData : listener.fetchConfig(group, namespaceId);
            request.setParameter(group.name(), cfg.getMd5() + "," + cfg.getLastModifyTime());
        }
        return request;
    }

    private void awaitQueuedClients(final HttpLongPollingDataChangedListener listener,
                                    final String namespaceId, final int expected) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 3000L;
        while (System.currentTimeMillis() < deadline) {
            BlockingQueue<?> queue = listener.getClientsMap().get(namespaceId);
            if (Objects.nonNull(queue) && queue.size() >= expected) {
                return;
            }
            new CountDownLatch(1).await(15L, TimeUnit.MILLISECONDS);
        }
    }

    private void awaitNonEmptyResponse(final MockHttpServletResponse response) throws Exception {
        long deadline = System.currentTimeMillis() + 3000L;
        while (System.currentTimeMillis() < deadline) {
            if (!response.getContentAsString().isEmpty()) {
                return;
            }
            new CountDownLatch(1).await(15L, TimeUnit.MILLISECONDS);
        }
    }

    @SuppressWarnings("unchecked")
    private List<ConfigGroupEnum> compareChangedGroups(final HttpLongPollingDataChangedListener listener,
                                                       final String namespaceId,
                                                       final ConfigData<?> discoveryData,
                                                       final String capabilityHeader) {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.setParameter("namespaceId", namespaceId);
        if (Objects.nonNull(capabilityHeader)) {
            request.addHeader(Constants.X_SHENYU_DISCOVERY_PAYLOAD, capabilityHeader);
        }
        for (ConfigGroupEnum group : ConfigGroupEnum.values()) {
            ConfigData<?> cfg = group == ConfigGroupEnum.DISCOVER_UPSTREAM
                    ? discoveryData : listener.fetchConfig(group, namespaceId);
            request.setParameter(group.name(), cfg.getMd5() + "," + cfg.getLastModifyTime());
        }
        return (List<ConfigGroupEnum>) ReflectionTestUtils.invokeMethod(listener, "compareChangedGroup", request);
    }

    private void seedOtherGroups(final HttpLongPollingDataChangedListener listener, final String namespaceId) {
        for (ConfigGroupEnum group : ConfigGroupEnum.values()) {
            if (group != ConfigGroupEnum.DISCOVER_UPSTREAM) {
                listener.fetchConfig(group, namespaceId);
            }
        }
    }

    private HttpLongPollingDataChangedListener createListener(final HttpSyncProperties props) {
        HttpLongPollingDataChangedListener listener = new HttpLongPollingDataChangedListener(props);
        ReflectionTestUtils.setField(listener, "appAuthService", mock(AppAuthService.class));
        ReflectionTestUtils.setField(listener, "namespacePluginService", mock(NamespacePluginService.class));
        ReflectionTestUtils.setField(listener, "ruleService", mock(RuleService.class));
        ReflectionTestUtils.setField(listener, "selectorService", mock(SelectorService.class));
        ReflectionTestUtils.setField(listener, "metaDataService", mock(MetaDataService.class));
        ReflectionTestUtils.setField(listener, "proxySelectorService", mock(ProxySelectorService.class));
        ReflectionTestUtils.setField(listener, "discoveryUpstreamService", discoveryUpstreamService);
        ReflectionTestUtils.setField(listener, "namespaceService", namespaceService);
        ReflectionTestUtils.setField(listener, "aiProxyApiKeyService", mock(AiProxyApiKeyService.class));
        return listener;
    }

    @SuppressWarnings("unchecked")
    private static void clearCache() {
        Map<String, ConfigDataCache> cache = (Map<String, ConfigDataCache>) ReflectionTestUtils.getField(
                AbstractDataChangedListener.class, "CACHE");
        if (Objects.nonNull(cache)) {
            cache.clear();
        }
    }

    private static DiscoverySyncData discovery(final String namespaceId, final String selectorId, final String url,
                                               final Timestamp created, final Timestamp updated) {
        DiscoveryUpstreamData upstream = new DiscoveryUpstreamData();
        upstream.setId("2111700000000000001");
        upstream.setDateCreated(created);
        upstream.setDateUpdated(updated);
        upstream.setDiscoveryHandlerId("2111700000000000000");
        upstream.setProtocol("http://");
        upstream.setUrl(url);
        upstream.setStatus(0);
        upstream.setWeight(100);
        upstream.setProps("{\"warmup\":600000}");
        upstream.setNamespaceId(namespaceId);

        DiscoverySyncData data = new DiscoverySyncData();
        data.setSelectorId(selectorId);
        data.setPluginName("divide");
        data.setSelectorName("tcp-route");
        data.setNamespaceId(namespaceId);
        data.setDiscoveryHandlerId("2111700000000000000");
        data.setUpstreamDataList(Collections.singletonList(upstream));
        return data;
    }
}
