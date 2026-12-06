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

package org.apache.shenyu.sync.data.nacos;

import com.alibaba.nacos.api.config.ConfigService;
import com.alibaba.nacos.api.config.listener.Listener;
import org.apache.shenyu.common.config.ShenyuConfig;
import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.constant.NacosPathConstants;
import org.apache.shenyu.common.dto.DiscoverySyncData;
import org.apache.shenyu.common.dto.DiscoverySyncPayload;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.utils.GsonUtils;
import org.apache.shenyu.sync.data.api.DiscoveryUpstreamDataSubscriber;
import org.apache.shenyu.sync.data.api.DiscoveryUpstreamKey;
import org.apache.shenyu.sync.data.nacos.handler.NacosMockConfigService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * add test case for {@link NacosSyncDataService}.
 */
public final class NacosSyncDataServiceTest {

    private NacosSyncDataService nacosSyncDataService;

    @BeforeEach
    public void setup() {
        ConfigService configService = new NacosMockConfigService();
        ShenyuConfig shenyuConfig = new ShenyuConfig();
        nacosSyncDataService = new NacosSyncDataService(configService, null,
                Collections.emptyList(), Collections.emptyList(), Collections.emptyList(), Collections.emptyList(), shenyuConfig);
    }

    @Test
    public void testClose() {
        nacosSyncDataService.close();
    }

    @Test
    public void testCompactDiscoveryPayloadConsumeEmptyClearAndDelete() throws Exception {
        ConfigService mockConfig = mock(ConfigService.class);
        String ns = Constants.SYS_DEFAULT_NAMESPACE_ID;
        when(mockConfig.getConfigAndSignListener(
                eq(ns + "." + NacosPathConstants.PLUGIN_DATA_ID + ".list"), eq(NacosPathConstants.GROUP), anyLong(), any()))
                .thenReturn("[\"divide\"]");
        when(mockConfig.getConfigAndSignListener(
                eq(ns + "." + NacosPathConstants.DISCOVERY_DATA_ID + ".divide.list"), eq(NacosPathConstants.GROUP), anyLong(), any()))
                .thenReturn("[\"selector-nacos\"]");

        Timestamp created = Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 13, 0, 0));
        DiscoverySyncData source = compactSample(created);
        String compactJson = GsonUtils.getInstance().toJson(DiscoverySyncPayload.from(source));
        AtomicReference<Listener> discoveryListener = new AtomicReference<>();
        when(mockConfig.getConfigAndSignListener(
                eq(ns + "." + NacosPathConstants.DISCOVERY_DATA_ID + ".divide.selector-nacos"),
                eq(NacosPathConstants.GROUP), anyLong(), any()))
                .thenAnswer(invocation -> {
                    discoveryListener.set(invocation.getArgument(3));
                    return compactJson;
                });

        DiscoveryUpstreamDataSubscriber subscriber = mock(DiscoveryUpstreamDataSubscriber.class);
        ShenyuConfig shenyuConfig = new ShenyuConfig();
        shenyuConfig.setNamespace(ns);
        NacosSyncDataService service = new NacosSyncDataService(mockConfig, null,
                Collections.emptyList(), Collections.emptyList(), Collections.emptyList(),
                Collections.singletonList(subscriber), shenyuConfig);
        try {
            assertNotNull(discoveryListener.get());
            source.setUpstreamDataList(Collections.emptyList());
            discoveryListener.get().receiveConfigInfo(GsonUtils.getInstance().toJson(DiscoverySyncPayload.from(source)));

            ArgumentCaptor<DiscoverySyncData> captor = ArgumentCaptor.forClass(DiscoverySyncData.class);
            verify(subscriber, times(2)).onSubscribe(captor.capture());
            DiscoverySyncData first = captor.getAllValues().get(0);
            assertEquals("selector-nacos", first.getSelectorId());
            assertNull(first.getDiscoveryHandlerId());
            assertEquals(created, first.getUpstreamDataList().get(0).getDateCreated());
            assertNull(first.getUpstreamDataList().get(0).getId());
            assertTrue(captor.getAllValues().get(1).getUpstreamDataList().isEmpty());

            discoveryListener.get().receiveConfigInfo("");
            ArgumentCaptor<DiscoveryUpstreamKey> deleteCaptor = ArgumentCaptor.forClass(DiscoveryUpstreamKey.class);
            verify(subscriber).unSubscribe(deleteCaptor.capture());
            assertEquals("divide", deleteCaptor.getValue().pluginName());
            assertEquals("selector-nacos", deleteCaptor.getValue().selectorId());
        } finally {
            service.close();
        }
    }

    private DiscoverySyncData compactSample(final Timestamp created) {
        DiscoveryUpstreamData upstream = new DiscoveryUpstreamData();
        upstream.setId("row-nacos");
        upstream.setDateCreated(created);
        upstream.setDateUpdated(Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 13, 5, 0)));
        upstream.setDiscoveryHandlerId("handler-nacos");
        upstream.setProtocol("http://");
        upstream.setUrl("10.0.0.20:8080");
        upstream.setStatus(0);
        upstream.setWeight(50);
        upstream.setProps("{\"gray\":true}");
        upstream.setNamespaceId(Constants.SYS_DEFAULT_NAMESPACE_ID);

        DiscoverySyncData data = new DiscoverySyncData();
        data.setSelectorId("selector-nacos");
        data.setPluginName("divide");
        data.setSelectorName("nacos-route");
        data.setNamespaceId(Constants.SYS_DEFAULT_NAMESPACE_ID);
        data.setDiscoveryHandlerId("handler-nacos");
        data.setUpstreamDataList(Collections.singletonList(upstream));
        return data;
    }
}
