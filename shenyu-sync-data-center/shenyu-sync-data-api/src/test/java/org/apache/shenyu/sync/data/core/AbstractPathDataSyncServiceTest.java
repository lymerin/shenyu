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

package org.apache.shenyu.sync.data.core;

import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.constant.DefaultPathConstants;
import org.apache.shenyu.common.dto.AppAuthData;
import org.apache.shenyu.common.dto.DiscoverySyncData;
import org.apache.shenyu.common.dto.DiscoverySyncPayload;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.dto.ProxySelectorData;
import org.apache.shenyu.common.utils.GsonUtils;
import org.apache.shenyu.sync.data.api.AuthDataSubscriber;
import org.apache.shenyu.sync.data.api.DiscoveryUpstreamDataSubscriber;
import org.apache.shenyu.sync.data.api.DiscoveryUpstreamKey;
import org.apache.shenyu.sync.data.api.MetaDataSubscriber;
import org.apache.shenyu.sync.data.api.PluginDataSubscriber;
import org.apache.shenyu.sync.data.api.ProxySelectorDataSubscriber;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.mockito.junit.MockitoJUnitRunner;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@RunWith(MockitoJUnitRunner.class)
public class AbstractPathDataSyncServiceTest {

    @Mock
    private PluginDataSubscriber pluginDataSubscriber;

    @Mock
    private MetaDataSubscriber metaDataSubscriber;

    @Mock
    private AuthDataSubscriber authDataSubscriber;

    @Mock
    private ProxySelectorDataSubscriber proxySelectorDataSubscriber;

    @Mock
    private DiscoveryUpstreamDataSubscriber discoveryUpstreamDataSubscriber;

    private AbstractPathDataSyncService pathDataSyncService;

    @Before
    public void setUp() {

        MockitoAnnotations.openMocks(this);

        List<AuthDataSubscriber> authDataSubscribers = new ArrayList<>();
        authDataSubscribers.add(authDataSubscriber);

        pathDataSyncService = new AbstractPathDataSyncServiceImpl(
                pluginDataSubscriber,
                List.of(metaDataSubscriber),
                authDataSubscribers,
                List.of(proxySelectorDataSubscriber),
                List.of(discoveryUpstreamDataSubscriber)
        );
    }

    @Test
    public void testUnCacheAuthData() {

        String jsonData = "{\"appKey\":\"testApp\"}";

        pathDataSyncService.cacheAuthData(GsonUtils.getInstance().fromJson(jsonData, AppAuthData.class));
        pathDataSyncService.unCacheAuthData("/namespace/auths/testApp");

        verify(authDataSubscriber).unSubscribe(any());
    }

    @Test
    public void testUnCacheDiscoveryUpstreamData() {
        pathDataSyncService.event("/default", "/default/shenyu/discoveryUpstream/divide/selector-id", null,
                "/default/shenyu/discoveryUpstream", AbstractPathDataSyncService.EventType.DELETE);

        ArgumentCaptor<DiscoveryUpstreamKey> captor = ArgumentCaptor.forClass(DiscoveryUpstreamKey.class);
        verify(discoveryUpstreamDataSubscriber).unSubscribe(captor.capture());
        assertEquals("divide", captor.getValue().pluginName());
        assertEquals("selector-id", captor.getValue().selectorId());
    }

    @Test
    public void testDiscoveryUpstreamHandlerEvent() {

        String namespaceId = "/namespace";
        String registerPath = namespaceId + DefaultPathConstants.DISCOVERY_UPSTREAM;
        String updatePath = registerPath + "/divide/testSelectorId";
        String jsonData = "{\"pluginName\":\"divide\",\"selectorId\":\"testSelectorId\",\"selectorName\":\"testSelector\"}";

        pathDataSyncService.event(namespaceId, updatePath, jsonData, registerPath, AbstractPathDataSyncService.EventType.PUT);
        verify(discoveryUpstreamDataSubscriber).onSubscribe(any());

        pathDataSyncService.event(namespaceId, updatePath, null, registerPath, AbstractPathDataSyncService.EventType.DELETE);
        ArgumentCaptor<DiscoveryUpstreamKey> captor = ArgumentCaptor.forClass(DiscoveryUpstreamKey.class);
        verify(discoveryUpstreamDataSubscriber).unSubscribe(captor.capture());
        assertEquals("divide", captor.getValue().pluginName());
        assertEquals("testSelectorId", captor.getValue().selectorId());
    }


    @Test
    public void testRuleDeleteWithMalformedKeyIsSkipped() {
        // a rule leaf without the {selectorId}-{ruleId} pair must be skipped, not throw
        // IndexOutOfBoundsException from list.get(1) inside the sync listener
        assertDoesNotThrow(() -> pathDataSyncService.event("/default",
                "/default/shenyu/rule/divide/onlyone", null,
                "/default/shenyu/rule", AbstractPathDataSyncService.EventType.DELETE));
        verify(pluginDataSubscriber, never()).unRuleSubscribe(any());
    }

    @Test
    public void testProxySelectorEventsPreserveIdAndName() {
        String namespace = "/namespace";
        String registerPath = namespace + DefaultPathConstants.PROXY_SELECTOR;
        String updatePath = registerPath + "/tcp/selector-id";
        String json = "{\"id\":\"selector-id\",\"name\":\"listener-name\",\"pluginName\":\"tcp\"}";

        pathDataSyncService.event(namespace, updatePath, json, registerPath, AbstractPathDataSyncService.EventType.PUT);
        ArgumentCaptor<ProxySelectorData> added = ArgumentCaptor.forClass(ProxySelectorData.class);
        verify(proxySelectorDataSubscriber).onSubscribe(added.capture());
        assertEquals("selector-id", added.getValue().getId());
        assertEquals("listener-name", added.getValue().getName());

        pathDataSyncService.event(namespace, updatePath, null, registerPath, AbstractPathDataSyncService.EventType.DELETE);
        ArgumentCaptor<ProxySelectorData> deleted = ArgumentCaptor.forClass(ProxySelectorData.class);
        verify(proxySelectorDataSubscriber).unSubscribe(deleted.capture());
        assertEquals("selector-id", deleted.getValue().getId());
        assertEquals("tcp", deleted.getValue().getPluginName());
    }

    @Test
    public void testCompactDiscoveryUpstreamPutAndEmptyClear() {
        Timestamp created = Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 12, 0, 0));

        DiscoveryUpstreamData upstream = new DiscoveryUpstreamData();
        upstream.setId("db-row-1");
        upstream.setDateCreated(created);
        upstream.setDateUpdated(Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 12, 5, 0)));
        upstream.setDiscoveryHandlerId("handler-1");
        upstream.setProtocol("http://");
        upstream.setUrl("10.0.0.10:8080");
        upstream.setStatus(0);
        upstream.setWeight(80);
        upstream.setProps("{\"warmup\":30000}");
        upstream.setNamespaceId(Constants.SYS_DEFAULT_NAMESPACE_ID);

        DiscoverySyncData source = new DiscoverySyncData();
        source.setSelectorId("compactSelector");
        source.setPluginName("divide");
        source.setSelectorName("compactName");
        source.setNamespaceId(Constants.SYS_DEFAULT_NAMESPACE_ID);
        source.setDiscoveryHandlerId("handler-1");
        source.setUpstreamDataList(Collections.singletonList(upstream));

        String namespaceId = "/namespace";
        String registerPath = namespaceId + DefaultPathConstants.DISCOVERY_UPSTREAM;
        String updatePath = registerPath + "/divide/compactSelector";
        String compactJson = GsonUtils.getInstance().toJson(DiscoverySyncPayload.from(source));
        pathDataSyncService.event(namespaceId, updatePath, compactJson, registerPath, AbstractPathDataSyncService.EventType.PUT);

        source.setUpstreamDataList(Collections.emptyList());
        String emptyCompactJson = GsonUtils.getInstance().toJson(DiscoverySyncPayload.from(source));
        pathDataSyncService.event(namespaceId, updatePath, emptyCompactJson, registerPath, AbstractPathDataSyncService.EventType.PUT);

        ArgumentCaptor<DiscoverySyncData> captor = ArgumentCaptor.forClass(DiscoverySyncData.class);
        verify(discoveryUpstreamDataSubscriber, times(2)).onSubscribe(captor.capture());
        DiscoverySyncData first = captor.getAllValues().get(0);
        assertEquals("compactSelector", first.getSelectorId());
        assertEquals("compactName", first.getSelectorName());
        assertNull(first.getDiscoveryHandlerId());
        assertEquals(created, first.getUpstreamDataList().get(0).getDateCreated());
        assertEquals("10.0.0.10:8080", first.getUpstreamDataList().get(0).getUrl());
        assertEquals("{\"warmup\":30000}", first.getUpstreamDataList().get(0).getProps());
        assertNull(first.getUpstreamDataList().get(0).getId());
        assertNull(first.getUpstreamDataList().get(0).getDateUpdated());

        assertTrue(captor.getAllValues().get(1).getUpstreamDataList().isEmpty());
    }

    // Mock implementation
    static class AbstractPathDataSyncServiceImpl extends AbstractPathDataSyncService {

        AbstractPathDataSyncServiceImpl(final PluginDataSubscriber pluginDataSubscriber,
                                               final List<MetaDataSubscriber> metaDataSubscribers,
                                               final List<AuthDataSubscriber> authDataSubscribers,
                                               final List<ProxySelectorDataSubscriber> proxySelectorDataSubscribers,
                                               final List<DiscoveryUpstreamDataSubscriber> discoveryUpstreamDataSubscribers) {

            super(pluginDataSubscriber, metaDataSubscribers, authDataSubscribers,
                    proxySelectorDataSubscribers, discoveryUpstreamDataSubscribers);
        }

        @Override
        public void event(
                final String namespaceId,
                final String updatePath,
                final String updateData,
                final String registerPath,
                final EventType eventType
        ) {

            super.event(namespaceId, updatePath, updateData, registerPath, eventType);
        }

        @Override
        public void close() throws Exception {
            // for test.
        }
    }

}
