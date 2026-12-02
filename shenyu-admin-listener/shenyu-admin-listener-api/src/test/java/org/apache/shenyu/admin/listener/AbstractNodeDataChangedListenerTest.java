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
import org.apache.shenyu.common.constant.DefaultNodeConstants;
import org.apache.shenyu.common.dto.DiscoverySyncData;
import org.apache.shenyu.common.dto.DiscoverySyncPayload;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.dto.PluginData;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.enums.DataEventTypeEnum;
import org.apache.shenyu.common.utils.GsonUtils;
import org.junit.jupiter.api.Test;

import java.sql.Timestamp;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.shenyu.common.constant.Constants.SYS_DEFAULT_NAMESPACE_ID;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public final class AbstractNodeDataChangedListenerTest {

    private static final String NAMESPACE_ID = "namespace";

    private static final String FIRST_PLUGIN = "firstPlugin";

    private static final String SECOND_PLUGIN = "secondPlugin";

    private static final String RETAINED_ID = "retained";

    private static final String ADDED_ID = "added";

    private static final String STALE_ID = "stale";

    @Test
    public void testOnSelectorChangedRefreshReplacesPluginSelectorIds() {
        TestNodeDataChangedListener listener = new TestNodeDataChangedListener();
        listener.putConfig(selectorListKey(FIRST_PLUGIN), Arrays.asList(RETAINED_ID, STALE_ID));
        listener.putConfig(selectorListKey(SECOND_PLUGIN), Arrays.asList(RETAINED_ID, STALE_ID));
        listener.putConfig(selectorDataKey(FIRST_PLUGIN, STALE_ID), new SelectorData());
        listener.putConfig(selectorDataKey(SECOND_PLUGIN, STALE_ID), new SelectorData());

        listener.onSelectorChanged(Arrays.asList(
                selectorData(FIRST_PLUGIN, RETAINED_ID),
                selectorData(SECOND_PLUGIN, RETAINED_ID),
                selectorData(FIRST_PLUGIN, ADDED_ID)), DataEventTypeEnum.REFRESH);

        assertEquals(Arrays.asList(RETAINED_ID, ADDED_ID), listener.config(selectorListKey(FIRST_PLUGIN)));
        assertEquals(Arrays.asList(RETAINED_ID), listener.config(selectorListKey(SECOND_PLUGIN)));
        assertNull(listener.config(selectorDataKey(FIRST_PLUGIN, STALE_ID)));
        assertNull(listener.config(selectorDataKey(SECOND_PLUGIN, STALE_ID)));
        assertTrue(listener.wasDeleted(selectorDataKey(FIRST_PLUGIN, STALE_ID)));
        assertTrue(listener.wasDeleted(selectorDataKey(SECOND_PLUGIN, STALE_ID)));
    }

    @Test
    public void testOnPluginChangedRefreshWithEqualCardinalityRemovesStaleEntries() {
        TestNodeDataChangedListener listener = new TestNodeDataChangedListener();
        final String configKeyPrefix = NAMESPACE_ID + DefaultNodeConstants.JOIN_POINT + "plugin" + DefaultNodeConstants.JOIN_POINT;
        listener.putConfig(configKeyPrefix + DefaultNodeConstants.LIST_STR, Arrays.asList("A", "B", "C", "D"));
        listener.putConfig(configKeyPrefix + "A", pluginData("A"));
        listener.putConfig(configKeyPrefix + "B", pluginData("B"));

        listener.onPluginChanged(Arrays.asList(
                pluginData("C"), pluginData("D"), pluginData("E"), pluginData("F")), DataEventTypeEnum.REFRESH);

        assertNull(listener.config(configKeyPrefix + "A"));
        assertNull(listener.config(configKeyPrefix + "B"));
        assertTrue(listener.wasDeleted(configKeyPrefix + "A"));
        assertTrue(listener.wasDeleted(configKeyPrefix + "B"));
    }

    @Test
    public void testOnSelectorChangedWithNullNamespaceUsesDefaultNamespace() {
        TestNodeDataChangedListener listener = new TestNodeDataChangedListener();
        SelectorData selectorData = SelectorData.builder()
                .pluginName(FIRST_PLUGIN)
                .id(ADDED_ID)
                .build();

        listener.onSelectorChanged(Collections.singletonList(selectorData), DataEventTypeEnum.UPDATE);

        final String configKeyPrefix = SYS_DEFAULT_NAMESPACE_ID + DefaultNodeConstants.JOIN_POINT + "selector" + DefaultNodeConstants.JOIN_POINT;
        assertEquals(Collections.singletonList(ADDED_ID),
                listener.config(configKeyPrefix + FIRST_PLUGIN + DefaultNodeConstants.POINT_LIST));
        assertEquals(selectorData,
                listener.config(configKeyPrefix + FIRST_PLUGIN + DefaultNodeConstants.JOIN_POINT + ADDED_ID));
    }

    @Test
    public void testOnDiscoveryUpstreamChangedUsesLegacyPayloadByDefault() {
        TestNodeDataChangedListener listener = new TestNodeDataChangedListener();
        DiscoverySyncData discoverySyncData = discoverySyncData(FIRST_PLUGIN, ADDED_ID);

        listener.onDiscoveryUpstreamChanged(Collections.singletonList(discoverySyncData), DataEventTypeEnum.UPDATE);

        assertFalse(listener.isCompactDiscoveryPayload());
        assertEquals(Collections.singletonList(ADDED_ID), listener.config(discoveryListKey(FIRST_PLUGIN)));
        assertSame(discoverySyncData, listener.config(discoveryDataKey(FIRST_PLUGIN, ADDED_ID)));
    }

    @Test
    public void testOnDiscoveryUpstreamChangedProjectsCompactPayloadAcrossUpdateRefreshAndDelete() {
        TestNodeDataChangedListener listener = new TestNodeDataChangedListener(true);
        listener.putConfig(discoveryListKey(FIRST_PLUGIN), Arrays.asList(RETAINED_ID, STALE_ID));
        listener.putConfig(discoveryDataKey(FIRST_PLUGIN, STALE_ID), discoverySyncData(FIRST_PLUGIN, STALE_ID));

        DiscoverySyncData retained = discoverySyncData(FIRST_PLUGIN, RETAINED_ID);
        DiscoverySyncData emptyUpstreams = discoverySyncData(FIRST_PLUGIN, ADDED_ID);
        emptyUpstreams.setUpstreamDataList(Collections.emptyList());

        listener.onDiscoveryUpstreamChanged(Arrays.asList(retained, emptyUpstreams), DataEventTypeEnum.REFRESH);

        assertTrue(listener.isCompactDiscoveryPayload());
        assertEquals(Arrays.asList(RETAINED_ID, ADDED_ID), listener.config(discoveryListKey(FIRST_PLUGIN)));
        assertNull(listener.config(discoveryDataKey(FIRST_PLUGIN, STALE_ID)));
        assertTrue(listener.wasDeleted(discoveryDataKey(FIRST_PLUGIN, STALE_ID)));

        DiscoverySyncPayload payload = assertInstanceOf(
                DiscoverySyncPayload.class, listener.config(discoveryDataKey(FIRST_PLUGIN, RETAINED_ID)));
        String json = GsonUtils.getInstance().toJson(payload);
        JsonObject root = JsonParser.parseString(json).getAsJsonObject();
        assertFalse(root.has("discoveryHandlerId"));
        JsonObject upstreamJson = root.getAsJsonArray("upstreamDataList").get(0).getAsJsonObject();
        assertFalse(upstreamJson.has("id"));
        assertFalse(upstreamJson.has("dateUpdated"));
        assertFalse(upstreamJson.has("discoveryHandlerId"));
        assertFalse(upstreamJson.has("namespaceId"));

        // Source DTO remains unmutated and gateway decoding works transparently.
        assertEquals("handler-1", retained.getDiscoveryHandlerId());
        DiscoverySyncData decoded = GsonUtils.getInstance().fromJson(json, DiscoverySyncData.class);
        assertEquals(RETAINED_ID, decoded.getSelectorId());
        assertEquals(FIRST_PLUGIN, decoded.getPluginName());
        assertEquals(NAMESPACE_ID, decoded.getNamespaceId());
        assertEquals(1, decoded.getUpstreamDataList().size());
        assertEquals("127.0.0.1:8080", decoded.getUpstreamDataList().get(0).getUrl());
        assertNotNull(decoded.getUpstreamDataList().get(0).getDateCreated());

        // Empty list preserves clearing semantics.
        DiscoverySyncPayload emptyPayload = assertInstanceOf(
                DiscoverySyncPayload.class, listener.config(discoveryDataKey(FIRST_PLUGIN, ADDED_ID)));
        DiscoverySyncData decodedEmpty = GsonUtils.getInstance().fromJson(
                GsonUtils.getInstance().toJson(emptyPayload), DiscoverySyncData.class);
        assertNotNull(decodedEmpty.getUpstreamDataList());
        assertTrue(decodedEmpty.getUpstreamDataList().isEmpty());

        // DELETE removes exact dataId and updates list key.
        listener.onDiscoveryUpstreamChanged(Collections.singletonList(retained), DataEventTypeEnum.DELETE);
        assertTrue(listener.wasDeleted(discoveryDataKey(FIRST_PLUGIN, RETAINED_ID)));
        assertEquals(Collections.singletonList(ADDED_ID), listener.config(discoveryListKey(FIRST_PLUGIN)));
    }

    private static DiscoverySyncData discoverySyncData(final String pluginName, final String selectorId) {
        DiscoveryUpstreamData upstream = DiscoveryUpstreamData.builder()
                .id("up-" + selectorId)
                .discoveryHandlerId("handler-1")
                .protocol("http://")
                .url("127.0.0.1:8080")
                .status(0)
                .weight(50)
                .props("{\"warmupTime\":\"10\"}")
                .namespaceId(NAMESPACE_ID)
                .dateCreated(Timestamp.valueOf("2026-01-02 03:04:05"))
                .dateUpdated(Timestamp.valueOf("2026-01-02 04:05:06"))
                .build();
        DiscoverySyncData data = new DiscoverySyncData();
        data.setDiscoveryHandlerId("handler-1");
        data.setNamespaceId(NAMESPACE_ID);
        data.setPluginName(pluginName);
        data.setSelectorId(selectorId);
        data.setSelectorName("selector-" + selectorId);
        data.setUpstreamDataList(Collections.singletonList(upstream));
        return data;
    }

    private static String discoveryListKey(final String pluginName) {
        return NAMESPACE_ID + ".discovery." + pluginName + DefaultNodeConstants.POINT_LIST;
    }

    private static String discoveryDataKey(final String pluginName, final String selectorId) {
        return NAMESPACE_ID + ".discovery." + pluginName + DefaultNodeConstants.JOIN_POINT + selectorId;
    }

    private static PluginData pluginData(final String name) {
        return PluginData.builder()
                .namespaceId(NAMESPACE_ID)
                .name(name)
                .build();
    }

    private static SelectorData selectorData(final String pluginName, final String selectorId) {
        return SelectorData.builder()
                .namespaceId(NAMESPACE_ID)
                .pluginName(pluginName)
                .id(selectorId)
                .build();
    }

    private static String selectorListKey(final String pluginName) {
        return NAMESPACE_ID + ".selector." + pluginName + DefaultNodeConstants.POINT_LIST;
    }

    private static String selectorDataKey(final String pluginName, final String selectorId) {
        return NAMESPACE_ID + ".selector." + pluginName + DefaultNodeConstants.JOIN_POINT + selectorId;
    }

    private static final class TestNodeDataChangedListener extends AbstractNodeDataChangedListener {

        private final Map<String, Object> configs = new HashMap<>();

        private final Set<String> deletedDataIds = new HashSet<>();

        private TestNodeDataChangedListener() {
            this(false);
        }

        private TestNodeDataChangedListener(final boolean compactDiscoveryPayload) {
            super(new ChangeData("plugin", "selector", "rule", "auth", "meta", "proxy.selector", "discovery"));
            setCompactDiscoveryPayload(compactDiscoveryPayload);
        }

        @Override
        public void doPublishConfig(final String dataId, final Object data) {
            configs.put(dataId, data);
        }

        @Override
        protected void doDelConfig(final String dataId) {
            configs.remove(dataId);
            deletedDataIds.add(dataId);
        }

        @Override
        public String getConfig(final String dataId) {
            return Optional.ofNullable(configs.get(dataId))
                    .map(GsonUtils.getInstance()::toJson)
                    .orElse(null);
        }

        private void putConfig(final String dataId, final Object data) {
            configs.put(dataId, data);
        }

        private Object config(final String dataId) {
            return configs.get(dataId);
        }

        private boolean wasDeleted(final String dataId) {
            return deletedDataIds.contains(dataId);
        }
    }
}
