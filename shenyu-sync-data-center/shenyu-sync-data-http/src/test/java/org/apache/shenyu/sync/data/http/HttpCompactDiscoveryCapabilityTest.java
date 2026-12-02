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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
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
        OkHttpClient client = new OkHttpClient.Builder()
                .connectTimeout(Duration.ofSeconds(3))
                .readTimeout(Duration.ofSeconds(3))
                .build();
        AccessTokenManager tokenManager = new AccessTokenManager(client, config);
        ShenyuConfig shenyuConfig = new ShenyuConfig();
        shenyuConfig.setNamespace(Constants.SYS_DEFAULT_NAMESPACE_ID);
        return new HttpSyncDataService(config, mock(PluginDataSubscriber.class), client,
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
                groups.put(group.name(), new ConfigData<>("compact-md5", 100L,
                        Collections.singletonList(DiscoverySyncPayload.from(source))));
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
