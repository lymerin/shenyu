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

package org.apache.shenyu.admin.listener;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.shenyu.common.dto.DiscoverySyncData;
import org.apache.shenyu.common.dto.DiscoverySyncPayload;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.enums.DataEventTypeEnum;
import org.apache.shenyu.common.utils.GsonUtils;
import org.junit.jupiter.api.Test;

import java.sql.Timestamp;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public final class AbstractPathDataChangedListenerTest {

    @Test
    public void testOnDiscoveryUpstreamChangedIgnoresDeleteWithEmptyPluginName() {
        DiscoverySyncData discoverySyncData = new DiscoverySyncData();
        discoverySyncData.setNamespaceId("default");
        discoverySyncData.setSelectorId("selector-id");
        discoverySyncData.setPluginName("");
        TestPathDataChangedListener listener = new TestPathDataChangedListener();

        listener.onDiscoveryUpstreamChanged(Collections.singletonList(discoverySyncData), DataEventTypeEnum.DELETE);

        assertNull(listener.deletedPath);
    }

    @Test
    public void testOnDiscoveryUpstreamChangedIgnoresUpdateWithEmptyPluginName() {
        DiscoverySyncData discoverySyncData = new DiscoverySyncData();
        discoverySyncData.setNamespaceId("default");
        discoverySyncData.setSelectorId("selector-id");
        discoverySyncData.setPluginName("");
        TestPathDataChangedListener listener = new TestPathDataChangedListener();

        listener.onDiscoveryUpstreamChanged(Collections.singletonList(discoverySyncData), DataEventTypeEnum.UPDATE);

        assertNull(listener.updatedPath);
    }

    @Test
    public void testOnDiscoveryUpstreamChangedIgnoresDeleteWithMissingSelectorId() {
        DiscoverySyncData discoverySyncData = new DiscoverySyncData();
        discoverySyncData.setNamespaceId("default");
        discoverySyncData.setPluginName("divide");
        TestPathDataChangedListener listener = new TestPathDataChangedListener();

        listener.onDiscoveryUpstreamChanged(Collections.singletonList(discoverySyncData), DataEventTypeEnum.DELETE);

        assertNull(listener.deletedPath);
    }

    @Test
    public void testOnDiscoveryUpstreamChangedIgnoresUpdateWithBlankSelectorId() {
        DiscoverySyncData discoverySyncData = new DiscoverySyncData();
        discoverySyncData.setNamespaceId("default");
        discoverySyncData.setSelectorId(" ");
        discoverySyncData.setPluginName("divide");
        TestPathDataChangedListener listener = new TestPathDataChangedListener();

        listener.onDiscoveryUpstreamChanged(Collections.singletonList(discoverySyncData), DataEventTypeEnum.UPDATE);

        assertNull(listener.updatedPath);
    }

    @Test
    public void testOnDiscoveryUpstreamChangedDeletesValidPath() {
        DiscoverySyncData discoverySyncData = new DiscoverySyncData();
        discoverySyncData.setNamespaceId("default");
        discoverySyncData.setSelectorId("selector-id");
        discoverySyncData.setPluginName("divide");
        TestPathDataChangedListener listener = new TestPathDataChangedListener();

        listener.onDiscoveryUpstreamChanged(Collections.singletonList(discoverySyncData), DataEventTypeEnum.DELETE);

        assertEquals("/default/shenyu/discoveryUpstream/divide/selector-id", listener.deletedPath);
    }

    @Test
    public void testOnDiscoveryUpstreamChangedUsesLegacyPayloadByDefault() {
        DiscoverySyncData discoverySyncData = createDiscoverySyncData();
        TestPathDataChangedListener listener = new TestPathDataChangedListener();

        listener.onDiscoveryUpstreamChanged(Collections.singletonList(discoverySyncData), DataEventTypeEnum.UPDATE);

        assertFalse(listener.isCompactDiscoveryPayload());
        assertEquals("/default/shenyu/discoveryUpstream/divide/selector-id", listener.updatedPath);
        assertSame(discoverySyncData, listener.updatedData);
    }

    @Test
    public void testOnDiscoveryUpstreamChangedProjectsCompactPayloadWhenEnabled() {
        DiscoverySyncData discoverySyncData = createDiscoverySyncData();
        TestPathDataChangedListener listener = new TestPathDataChangedListener(true);

        listener.onDiscoveryUpstreamChanged(Collections.singletonList(discoverySyncData), DataEventTypeEnum.UPDATE);

        assertTrue(listener.isCompactDiscoveryPayload());
        assertEquals("/default/shenyu/discoveryUpstream/divide/selector-id", listener.updatedPath);
        DiscoverySyncPayload payload = assertInstanceOf(DiscoverySyncPayload.class, listener.updatedData);
        String json = GsonUtils.getInstance().toJson(payload);
        JsonObject root = JsonParser.parseString(json).getAsJsonObject();
        assertFalse(root.has("discoveryHandlerId"));
        JsonObject upstreamJson = root.getAsJsonArray("upstreamDataList").get(0).getAsJsonObject();
        assertFalse(upstreamJson.has("id"));
        assertFalse(upstreamJson.has("dateUpdated"));
        assertFalse(upstreamJson.has("discoveryHandlerId"));
        assertFalse(upstreamJson.has("namespaceId"));

        // Source DTO must remain unmutated.
        assertEquals("handler-1", discoverySyncData.getDiscoveryHandlerId());
        assertEquals("up-1", discoverySyncData.getUpstreamDataList().get(0).getId());

        // Built-in path-based gateway subscribers decode via Gson into DiscoverySyncData.
        DiscoverySyncData decoded = GsonUtils.getInstance().fromJson(json, DiscoverySyncData.class);
        assertEquals("selector-id", decoded.getSelectorId());
        assertEquals("selector-name", decoded.getSelectorName());
        assertEquals("divide", decoded.getPluginName());
        assertEquals("default", decoded.getNamespaceId());
        assertEquals(1, decoded.getUpstreamDataList().size());
        DiscoveryUpstreamData decodedUpstream = decoded.getUpstreamDataList().get(0);
        assertEquals("http://", decodedUpstream.getProtocol());
        assertEquals("127.0.0.1:8080", decodedUpstream.getUrl());
        assertEquals(0, decodedUpstream.getStatus());
        assertEquals(50, decodedUpstream.getWeight());
        assertEquals("{\"warmupTime\":\"10\"}", decodedUpstream.getProps());
        assertNotNull(decodedUpstream.getDateCreated());
        assertNull(decodedUpstream.getId());
        assertNull(decodedUpstream.getDateUpdated());
    }

    @Test
    public void testOnDiscoveryUpstreamChangedCompactPreservesEmptyListAndDeletePath() {
        DiscoverySyncData discoverySyncData = createDiscoverySyncData();
        discoverySyncData.setUpstreamDataList(Collections.emptyList());
        TestPathDataChangedListener listener = new TestPathDataChangedListener(true);

        listener.onDiscoveryUpstreamChanged(Collections.singletonList(discoverySyncData), DataEventTypeEnum.UPDATE);

        DiscoverySyncPayload payload = assertInstanceOf(DiscoverySyncPayload.class, listener.updatedData);
        DiscoverySyncData decoded = GsonUtils.getInstance().fromJson(
                GsonUtils.getInstance().toJson(payload), DiscoverySyncData.class);
        assertNotNull(decoded.getUpstreamDataList());
        assertTrue(decoded.getUpstreamDataList().isEmpty());

        listener.onDiscoveryUpstreamChanged(Collections.singletonList(discoverySyncData), DataEventTypeEnum.DELETE);
        assertEquals("/default/shenyu/discoveryUpstream/divide/selector-id", listener.deletedPath);
    }

    private static DiscoverySyncData createDiscoverySyncData() {
        DiscoveryUpstreamData upstream = DiscoveryUpstreamData.builder()
                .id("up-1")
                .discoveryHandlerId("handler-1")
                .protocol("http://")
                .url("127.0.0.1:8080")
                .status(0)
                .weight(50)
                .props("{\"warmupTime\":\"10\"}")
                .namespaceId("default")
                .dateCreated(Timestamp.valueOf("2026-01-02 03:04:05"))
                .dateUpdated(Timestamp.valueOf("2026-01-02 04:05:06"))
                .build();
        DiscoverySyncData data = new DiscoverySyncData();
        data.setDiscoveryHandlerId("handler-1");
        data.setSelectorId("selector-id");
        data.setSelectorName("selector-name");
        data.setPluginName("divide");
        data.setNamespaceId("default");
        data.setUpstreamDataList(Collections.singletonList(upstream));
        return data;
    }

    private static final class TestPathDataChangedListener extends AbstractPathDataChangedListener {

        private String deletedPath;

        private String updatedPath;

        private Object updatedData;

        private TestPathDataChangedListener() {
        }

        private TestPathDataChangedListener(final boolean compactDiscoveryPayload) {
            setCompactDiscoveryPayload(compactDiscoveryPayload);
        }

        @Override
        public void createOrUpdate(final String pluginPath, final Object data) {
            updatedPath = pluginPath;
            updatedData = data;
        }

        @Override
        public void deleteNode(final String pluginPath) {
            deletedPath = pluginPath;
        }

        @Override
        public void deletePathRecursive(final String selectorParentPath) {
        }
    }
}
