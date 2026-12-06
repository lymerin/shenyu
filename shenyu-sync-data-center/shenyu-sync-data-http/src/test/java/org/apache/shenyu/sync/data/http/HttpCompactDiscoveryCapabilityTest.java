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

package org.apache.shenyu.sync.data.http;

import com.github.tomakehurst.wiremock.WireMockServer;
import okhttp3.OkHttpClient;
import org.apache.shenyu.common.config.ShenyuConfig;
import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.dto.ConfigData;
import org.apache.shenyu.common.dto.DiscoverySyncData;
import org.apache.shenyu.common.dto.DiscoverySyncPayload;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.dto.PluginData;
import org.apache.shenyu.common.enums.ConfigGroupEnum;
import org.apache.shenyu.common.exception.CommonErrorCode;
import org.apache.shenyu.common.utils.GsonUtils;
import org.apache.shenyu.sync.data.api.DiscoveryUpstreamDataSubscriber;
import org.apache.shenyu.sync.data.api.PluginDataSubscriber;
import org.apache.shenyu.sync.data.http.config.HttpConfig;
import org.apache.shenyu.sync.data.http.refresh.AbstractDataRefresh;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;
import wiremock.org.apache.hc.core5.http.ContentType;
import wiremock.org.apache.hc.core5.http.HttpHeaders;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.absent;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Verifies {@link HttpSyncDataService} compact-v1 capability header advertisement on both
 * {@code /configs/fetch} and {@code /configs/listener}, and decoding of compact Discovery snapshots.
 */
public final class HttpCompactDiscoveryCapabilityTest {

    private WireMockServer wireMockServer;

    private HttpSyncDataService service;

    @BeforeEach
    public void setUp() {
        clearGroupCache();
        wireMockServer = new WireMockServer(options().dynamicPort());
        wireMockServer.start();
        wireMockServer.stubFor(post(urlPathEqualTo("/platform/login"))
                .willReturn(aResponse()
                        .withHeader(HttpHeaders.CONTENT_TYPE, ContentType.APPLICATION_JSON.toString())
                        .withBody(loginJson())
                        .withStatus(200)));
        wireMockServer.stubFor(get(urlPathEqualTo("/configs/fetch"))
                .willReturn(aResponse()
                        .withHeader(HttpHeaders.CONTENT_TYPE, ContentType.APPLICATION_JSON.toString())
                        .withBody(compactFetchJson())
                        .withStatus(200)));
        wireMockServer.stubFor(post(urlPathEqualTo("/configs/listener"))
                .willReturn(aResponse()
                        .withHeader(HttpHeaders.CONTENT_TYPE, ContentType.APPLICATION_JSON.toString())
                        .withBody("{\"code\":200,\"message\":\"success\",\"data\":[]}")
                        .withStatus(200)));
    }

    @AfterEach
    public void tearDown() {
        if (Objects.nonNull(service)) {
            service.close();
            service = null;
        }
        if (Objects.nonNull(wireMockServer)) {
            wireMockServer.stop();
        }
        clearGroupCache();
    }

    @Test
    public void testCompactOptInAdvertisesCapabilityHeaderAndDecodesCompactDiscovery() throws Exception {
        HttpConfig config = baseConfig();
        assertFalse(config.isCompactDiscoveryPayload());
        config.setCompactDiscoveryPayload(true);
        assertTrue(config.isCompactDiscoveryPayload());

        DiscoveryUpstreamDataSubscriber subscriber = mock(DiscoveryUpstreamDataSubscriber.class);
        service = startService(config, subscriber);

        wireMockServer.verify(getRequestedFor(urlPathEqualTo("/configs/fetch"))
                .withHeader(Constants.X_SHENYU_DISCOVERY_PAYLOAD, equalTo(Constants.COMPACT_DISCOVERY_PAYLOAD_V1)));
        awaitListenerRequest();
        wireMockServer.verify(postRequestedFor(urlPathEqualTo("/configs/listener"))
                .withHeader(Constants.X_SHENYU_DISCOVERY_PAYLOAD, equalTo(Constants.COMPACT_DISCOVERY_PAYLOAD_V1)));

        ArgumentCaptor<DiscoverySyncData> captor = ArgumentCaptor.forClass(DiscoverySyncData.class);
        verify(subscriber).onSubscribe(captor.capture());
        DiscoverySyncData decoded = captor.getValue();
        assertEquals("sel-http", decoded.getSelectorId());
        assertEquals("tcp-http", decoded.getSelectorName());
        assertNull(decoded.getDiscoveryHandlerId());
        assertEquals(Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 14, 0, 0)),
                decoded.getUpstreamDataList().get(0).getDateCreated());
        assertEquals("10.1.0.1:8080", decoded.getUpstreamDataList().get(0).getUrl());
        assertNull(decoded.getUpstreamDataList().get(0).getId());
    }

    @Test
    public void testDefaultHttpSyncOmitsCompactCapabilityHeader() throws Exception {
        HttpConfig config = baseConfig();
        DiscoveryUpstreamDataSubscriber subscriber = mock(DiscoveryUpstreamDataSubscriber.class);
        service = startService(config, subscriber);

        wireMockServer.verify(getRequestedFor(urlPathEqualTo("/configs/fetch"))
                .withHeader(Constants.X_SHENYU_DISCOVERY_PAYLOAD, absent()));
        awaitListenerRequest();
        wireMockServer.verify(postRequestedFor(urlPathEqualTo("/configs/listener"))
                .withHeader(Constants.X_SHENYU_DISCOVERY_PAYLOAD, absent()));
    }

    @Test
    public void testHttpConfigEqualsHashCodeAndToStringIncludeCompactDiscoveryPayload() {
        HttpConfig first = baseConfig();
        HttpConfig second = baseConfig();
        assertEquals(first, second);
        assertEquals(first.hashCode(), second.hashCode());

        second.setCompactDiscoveryPayload(true);
        assertNotEquals(first, second);
        assertTrue(second.toString().contains("compactDiscoveryPayload=true"));
    }

    @Test
    public void testMixedAdminRollingCompactToggleConvergesWithoutRefreshLoop() throws Exception {
        WireMockServer adminB = new WireMockServer(options().dynamicPort());
        adminB.start();
        try {
            stubMixedAdminA();
            stubMixedAdminB(adminB);
            HttpConfig config = baseConfig();
            config.setUrl("http://localhost:" + wireMockServer.port() + ",http://localhost:" + adminB.port());
            config.setCompactDiscoveryPayload(true);
            service = startService(config, mock(DiscoveryUpstreamDataSubscriber.class));

            awaitServerListenerParam(wireMockServer, "compact-a,200");
            awaitServerListenerParam(adminB, "legacy-b,100");
            Thread.sleep(500L);

            assertEquals(1, wireMockServer.findAll(getRequestedFor(urlPathEqualTo("/configs/fetch"))).size());
            assertEquals(1, adminB.findAll(getRequestedFor(urlPathEqualTo("/configs/fetch"))).size());
        } finally {
            adminB.stop();
        }
    }

    @Test
    public void testFailedPluginRefreshDoesNotCommitUnappliedDiscoveryPollStamp() {
        wireMockServer.stubFor(get(urlPathEqualTo("/configs/fetch"))
                .willReturn(aResponse()
                        .withHeader(HttpHeaders.CONTENT_TYPE, ContentType.APPLICATION_JSON.toString())
                        .withHeader(Constants.X_SHENYU_DISCOVERY_PAYLOAD, Constants.COMPACT_DISCOVERY_PAYLOAD_V1)
                        .withBody(fetchJson("compact-1", 100L, true, false))
                        .withStatus(200)));
        HttpConfig config = baseConfig();
        config.setCompactDiscoveryPayload(true);
        PluginDataSubscriber pluginSubscriber = mock(PluginDataSubscriber.class);
        service = startService(config, pluginSubscriber, mock(DiscoveryUpstreamDataSubscriber.class));

        String serverUrl = config.getUrl();
        assertEquals("compact-1,100", ReflectionTestUtils.invokeMethod(
                service, "resolveLongPollGroupValue", serverUrl, ConfigGroupEnum.DISCOVER_UPSTREAM, null));

        doThrow(new RuntimeException("plugin boom")).when(pluginSubscriber).onSubscribe(any());
        wireMockServer.stubFor(get(urlPathEqualTo("/configs/fetch"))
                .willReturn(aResponse()
                        .withHeader(HttpHeaders.CONTENT_TYPE, ContentType.APPLICATION_JSON.toString())
                        .withHeader(Constants.X_SHENYU_DISCOVERY_PAYLOAD, Constants.COMPACT_DISCOVERY_PAYLOAD_V1)
                        .withBody(fetchJson("compact-2", 200L, true, true))
                        .withStatus(200)));

        ConfigGroupEnum[] groups = new ConfigGroupEnum[]{ConfigGroupEnum.PLUGIN, ConfigGroupEnum.DISCOVER_UPSTREAM};
        assertThrows(RuntimeException.class, () -> ReflectionTestUtils.invokeMethod(
                service, "doFetchGroupConfig", serverUrl, groups));
        assertEquals("compact-1,100", ReflectionTestUtils.invokeMethod(
                service, "resolveLongPollGroupValue", serverUrl, ConfigGroupEnum.DISCOVER_UPSTREAM, null));
    }

    private void stubMixedAdminA() {
        wireMockServer.stubFor(get(urlPathEqualTo("/configs/fetch"))
                .willReturn(aResponse()
                        .withHeader(HttpHeaders.CONTENT_TYPE, ContentType.APPLICATION_JSON.toString())
                        .withHeader(Constants.X_SHENYU_DISCOVERY_PAYLOAD, Constants.COMPACT_DISCOVERY_PAYLOAD_V1)
                        .withBody(fetchJson("compact-a", 200L, true))
                        .withStatus(200)));
        wireMockServer.stubFor(post(urlPathEqualTo("/configs/listener"))
                .willReturn(aResponse()
                        .withFixedDelay(150)
                        .withHeader(HttpHeaders.CONTENT_TYPE, ContentType.APPLICATION_JSON.toString())
                        .withBody("{\"code\":200,\"message\":\"success\",\"data\":[]}")
                        .withStatus(200)));
    }

    private void stubMixedAdminB(final WireMockServer adminB) {
        adminB.stubFor(post(urlPathEqualTo("/platform/login"))
                .willReturn(aResponse()
                        .withHeader(HttpHeaders.CONTENT_TYPE, ContentType.APPLICATION_JSON.toString())
                        .withBody(loginJson())
                        .withStatus(200)));
        adminB.stubFor(get(urlPathEqualTo("/configs/fetch"))
                .willReturn(aResponse()
                        .withHeader(HttpHeaders.CONTENT_TYPE, ContentType.APPLICATION_JSON.toString())
                        .withBody(fetchJson("legacy-b", 100L, false))
                        .withStatus(200)));
        adminB.stubFor(post(urlPathEqualTo("/configs/listener"))
                .atPriority(1)
                .withQueryParam(ConfigGroupEnum.DISCOVER_UPSTREAM.name(), equalTo("legacy-b,100"))
                .willReturn(aResponse()
                        .withFixedDelay(150)
                        .withHeader(HttpHeaders.CONTENT_TYPE, ContentType.APPLICATION_JSON.toString())
                        .withBody("{\"code\":200,\"message\":\"success\",\"data\":[]}")
                        .withStatus(200)));
        adminB.stubFor(post(urlPathEqualTo("/configs/listener"))
                .atPriority(2)
                .willReturn(aResponse()
                        .withHeader(HttpHeaders.CONTENT_TYPE, ContentType.APPLICATION_JSON.toString())
                        .withBody("{\"code\":200,\"message\":\"success\",\"data\":[\"DISCOVER_UPSTREAM\"]}")
                        .withStatus(200)));
    }

    private void awaitServerListenerParam(final WireMockServer server, final String expectedValue) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000L;
        while (System.currentTimeMillis() < deadline) {
            if (!server.findAll(postRequestedFor(urlPathEqualTo("/configs/listener"))
                    .withQueryParam(ConfigGroupEnum.DISCOVER_UPSTREAM.name(), equalTo(expectedValue))).isEmpty()) {
                return;
            }
            Thread.sleep(25L);
        }
        assertTrue(!server.findAll(postRequestedFor(urlPathEqualTo("/configs/listener"))
                .withQueryParam(ConfigGroupEnum.DISCOVER_UPSTREAM.name(), equalTo(expectedValue))).isEmpty(),
                "Expected listener param " + expectedValue + " on port " + server.port());
    }

    private void awaitListenerRequest() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000L;
        while (System.currentTimeMillis() < deadline) {
            if (!wireMockServer.findAll(postRequestedFor(urlPathEqualTo("/configs/listener"))).isEmpty()) {
                return;
            }
            Thread.sleep(25L);
        }
    }

    private HttpConfig baseConfig() {
        HttpConfig config = new HttpConfig();
        config.setUrl("http://localhost:" + wireMockServer.port());
        config.setUsername("admin");
        config.setPassword("123456");
        return config;
    }

    private HttpSyncDataService startService(final HttpConfig config, final DiscoveryUpstreamDataSubscriber subscriber) {
        return startService(config, mock(PluginDataSubscriber.class), subscriber);
    }

    private HttpSyncDataService startService(final HttpConfig config, final PluginDataSubscriber pluginSubscriber,
                                             final DiscoveryUpstreamDataSubscriber subscriber) {
        OkHttpClient client = new OkHttpClient.Builder()
                .connectTimeout(Duration.ofSeconds(3))
                .readTimeout(Duration.ofSeconds(3))
                .build();
        AccessTokenManager tokenManager = new AccessTokenManager(client, config);
        ShenyuConfig shenyuConfig = new ShenyuConfig();
        shenyuConfig.setNamespace(Constants.SYS_DEFAULT_NAMESPACE_ID);
        return new HttpSyncDataService(config, pluginSubscriber, client,
                Collections.emptyList(), Collections.emptyList(), Collections.emptyList(),
                Collections.singletonList(subscriber), Collections.emptyList(), tokenManager, shenyuConfig);
    }

    private static String loginJson() {
        Map<String, Object> tokenData = new HashMap<>();
        tokenData.put("token", "test-token");
        tokenData.put("expiredTime", 3600000L);
        Map<String, Object> response = new HashMap<>();
        response.put("code", CommonErrorCode.SUCCESSFUL);
        response.put("data", tokenData);
        return GsonUtils.getInstance().toJson(response);
    }

    private static String compactFetchJson() {
        return fetchJson("compact-md5", 100L, true);
    }

    private static String fetchJson(final String md5, final long modifyTime, final boolean compact) {
        return fetchJson(md5, modifyTime, compact, false);
    }

    private static String fetchJson(final String md5, final long modifyTime,
                                    final boolean compact, final boolean includePlugin) {
        DiscoveryUpstreamData upstream = new DiscoveryUpstreamData();
        upstream.setId("row-id");
        upstream.setDateCreated(Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 14, 0, 0)));
        upstream.setDateUpdated(Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 14, 1, 0)));
        upstream.setDiscoveryHandlerId("handler-id");
        upstream.setProtocol("http://");
        upstream.setUrl("10.1.0.1:8080");
        upstream.setStatus(0);
        upstream.setWeight(100);
        upstream.setProps("{\"warmup\":600000}");
        upstream.setNamespaceId(Constants.SYS_DEFAULT_NAMESPACE_ID);

        DiscoverySyncData source = new DiscoverySyncData();
        source.setSelectorId("sel-http");
        source.setPluginName("divide");
        source.setSelectorName("tcp-http");
        source.setNamespaceId(Constants.SYS_DEFAULT_NAMESPACE_ID);
        source.setDiscoveryHandlerId("handler-id");
        source.setUpstreamDataList(Collections.singletonList(upstream));

        Map<String, Object> groups = new HashMap<>();
        for (ConfigGroupEnum group : ConfigGroupEnum.values()) {
            if (group == ConfigGroupEnum.DISCOVER_UPSTREAM) {
                groups.put(group.name(), compact
                        ? new ConfigData<>(md5, modifyTime, Collections.singletonList(DiscoverySyncPayload.from(source)))
                        : new ConfigData<>(md5, modifyTime, Collections.singletonList(source)));
            } else if (includePlugin && group == ConfigGroupEnum.PLUGIN) {
                PluginData plugin = PluginData.builder().id("p1").name("divide").enabled(true).build();
                groups.put(group.name(), new ConfigData<>("plugin-" + md5, modifyTime, Collections.singletonList(plugin)));
            } else {
                groups.put(group.name(), new ConfigData<>("empty-md5", 100L, Collections.emptyList()));
            }
        }
        Map<String, Object> response = new HashMap<>();
        response.put("code", CommonErrorCode.SUCCESSFUL);
        response.put("data", groups);
        return GsonUtils.getInstance().toJson(response);
    }

    private static void clearGroupCache() {
        Map<?, ?> groupCache = (Map<?, ?>) ReflectionTestUtils.getField(AbstractDataRefresh.class, "GROUP_CACHE");
        if (Objects.nonNull(groupCache)) {
            groupCache.clear();
        }
    }
}
