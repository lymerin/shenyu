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

package org.apache.shenyu.plugin.sync.data.websocket.handler;

import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.dto.DiscoverySyncData;
import org.apache.shenyu.common.dto.DiscoverySyncPayload;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.utils.GsonUtils;
import org.apache.shenyu.sync.data.api.DiscoveryUpstreamDataSubscriber;
import org.apache.shenyu.sync.data.api.DiscoveryUpstreamKey;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

public final class DiscoveryUpstreamDataHandlerTest {

    @Test
    public void testDoRefresh() {
        DiscoveryUpstreamDataSubscriber firstSubscriber = mock(DiscoveryUpstreamDataSubscriber.class);
        DiscoveryUpstreamDataSubscriber secondSubscriber = mock(DiscoveryUpstreamDataSubscriber.class);
        DiscoveryUpstreamDataHandler handler = new DiscoveryUpstreamDataHandler(Arrays.asList(firstSubscriber, secondSubscriber));
        DiscoverySyncData firstSelector = new DiscoverySyncData();
        firstSelector.setSelectorId("first");
        DiscoverySyncData secondSelector = new DiscoverySyncData();
        secondSelector.setSelectorId("second");

        handler.doRefresh(Collections.singletonList(firstSelector));
        handler.doRefresh(Collections.singletonList(secondSelector));

        InOrder inOrder = inOrder(firstSubscriber, secondSubscriber);
        inOrder.verify(firstSubscriber).refresh();
        inOrder.verify(secondSubscriber).refresh();
        inOrder.verify(firstSubscriber).onSubscribe(firstSelector);
        inOrder.verify(secondSubscriber).onSubscribe(firstSelector);
        inOrder.verify(firstSubscriber).refresh();
        inOrder.verify(secondSubscriber).refresh();
        inOrder.verify(firstSubscriber).onSubscribe(secondSelector);
        inOrder.verify(secondSubscriber).onSubscribe(secondSelector);
        verifyNoMoreInteractions(firstSubscriber, secondSubscriber);
    }

    @Test
    public void testDoDeleteUsesSelectorIdentity() {
        DiscoveryUpstreamDataSubscriber subscriber = mock(DiscoveryUpstreamDataSubscriber.class);
        DiscoverySyncData data = new DiscoverySyncData();
        data.setPluginName("tcp");
        data.setSelectorId("selector-id");
        data.setSelectorName("selector-name");
        DiscoveryUpstreamDataHandler handler = new DiscoveryUpstreamDataHandler(Collections.singletonList(subscriber));

        handler.doDelete(Collections.singletonList(data));

        verify(subscriber).unSubscribe(new DiscoveryUpstreamKey("tcp", "selector-id", "selector-name"));
    }

    @Test
    public void testCompactPayloadAndCompactDeleteDecodeCleanly() {
        DiscoveryUpstreamDataSubscriber subscriber = mock(DiscoveryUpstreamDataSubscriber.class);
        final DiscoveryUpstreamDataHandler handler = new DiscoveryUpstreamDataHandler(Collections.singletonList(subscriber));

        DiscoveryUpstreamData upstream = new DiscoveryUpstreamData();
        upstream.setId("row-id");
        upstream.setDateCreated(Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 9, 0, 0)));
        upstream.setDateUpdated(Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 9, 1, 0)));
        upstream.setDiscoveryHandlerId("handler-id");
        upstream.setProtocol("http://");
        upstream.setUrl("10.0.0.2:8080");
        upstream.setStatus(0);
        upstream.setWeight(80);
        upstream.setProps("{\"warmup\":300000}");
        upstream.setNamespaceId(Constants.SYS_DEFAULT_NAMESPACE_ID);

        DiscoverySyncData source = new DiscoverySyncData();
        source.setPluginName("divide");
        source.setSelectorId("sel-compact");
        source.setSelectorName("tcp-compact");
        source.setNamespaceId(Constants.SYS_DEFAULT_NAMESPACE_ID);
        source.setDiscoveryHandlerId("handler-id");
        source.setUpstreamDataList(Collections.singletonList(upstream));

        String compactUpdateJson = GsonUtils.getInstance().toJson(Collections.singletonList(DiscoverySyncPayload.from(source)));
        handler.handle(compactUpdateJson, "UPDATE");

        ArgumentCaptor<DiscoverySyncData> captor = ArgumentCaptor.forClass(DiscoverySyncData.class);
        verify(subscriber).onSubscribe(captor.capture());
        DiscoverySyncData decoded = captor.getValue();
        assertEquals("sel-compact", decoded.getSelectorId());
        assertEquals("tcp-compact", decoded.getSelectorName());
        assertNull(decoded.getDiscoveryHandlerId());
        assertEquals(upstream.getDateCreated(), decoded.getUpstreamDataList().get(0).getDateCreated());
        assertEquals("{\"warmup\":300000}", decoded.getUpstreamDataList().get(0).getProps());

        String compactDeleteJson = GsonUtils.getInstance().toJson(Collections.singletonList(DiscoverySyncPayload.forDelete(source)));
        handler.handle(compactDeleteJson, "DELETE");
        verify(subscriber).unSubscribe(new DiscoveryUpstreamKey("divide", "sel-compact", "tcp-compact"));
    }
}
