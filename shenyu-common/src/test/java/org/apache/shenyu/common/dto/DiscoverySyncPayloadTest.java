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

package org.apache.shenyu.common.dto;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.utils.GsonUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link DiscoverySyncPayload}.
 */
public final class DiscoverySyncPayloadTest {

    @Test
    public void testFromProjectsRuntimeFieldsWithoutMutatingSource() {
        DiscoverySyncData source = sampleDiscovery();
        String originalJson = GsonUtils.getInstance().toJson(source);

        DiscoverySyncPayload payload = DiscoverySyncPayload.from(source);
        String compactJson = GsonUtils.getInstance().toJson(payload);

        assertEquals(originalJson, GsonUtils.getInstance().toJson(source));
        JsonObject root = JsonParser.parseString(compactJson).getAsJsonObject();
        assertFalse(root.has("discoveryHandlerId"));
        assertEquals("selector-1", root.get("selectorId").getAsString());
        assertEquals("divide", root.get("pluginName").getAsString());
        assertEquals("tcp-route", root.get("selectorName").getAsString());
        assertEquals(Constants.SYS_DEFAULT_NAMESPACE_ID, root.get("namespaceId").getAsString());

        JsonObject upstream = root.getAsJsonArray("upstreamDataList").get(0).getAsJsonObject();
        assertFalse(upstream.has("id"));
        assertFalse(upstream.has("dateUpdated"));
        assertFalse(upstream.has("discoveryHandlerId"));
        assertFalse(upstream.has("namespaceId"));
        assertEquals("http://", upstream.get("protocol").getAsString());
        assertEquals("10.0.0.1:8080", upstream.get("url").getAsString());
        assertEquals(0, upstream.get("status").getAsInt());
        assertEquals(100, upstream.get("weight").getAsInt());
        assertEquals("{\"warmup\":600000,\"healthCheckEnabled\":false}", upstream.get("props").getAsString());
    }

    @Test
    public void testGsonAndJacksonBothDecodeIntoIdenticalDiscoverySyncData() throws Exception {
        DiscoverySyncData source = sampleDiscovery();
        DiscoverySyncPayload payload = DiscoverySyncPayload.from(source);

        String gsonJson = GsonUtils.getInstance().toJson(payload);
        ObjectMapper mapper = new ObjectMapper();
        mapper.setTimeZone(TimeZone.getDefault());
        String jacksonJson = mapper.writeValueAsString(payload);

        DiscoverySyncData fromGson = GsonUtils.getInstance().fromJson(gsonJson, DiscoverySyncData.class);
        DiscoverySyncData fromJackson = GsonUtils.getInstance().fromJson(jacksonJson, DiscoverySyncData.class);

        for (DiscoverySyncData decoded : List.of(fromGson, fromJackson)) {
            assertEquals("selector-1", decoded.getSelectorId());
            assertEquals("divide", decoded.getPluginName());
            assertEquals("tcp-route", decoded.getSelectorName());
            assertEquals(Constants.SYS_DEFAULT_NAMESPACE_ID, decoded.getNamespaceId());
            assertNull(decoded.getDiscoveryHandlerId());
            assertEquals(1, decoded.getUpstreamDataList().size());
            DiscoveryUpstreamData actual = decoded.getUpstreamDataList().get(0);
            DiscoveryUpstreamData expected = source.getUpstreamDataList().get(0);
            assertEquals(expected.getDateCreated(), actual.getDateCreated());
            assertEquals(expected.getProtocol(), actual.getProtocol());
            assertEquals(expected.getUrl(), actual.getUrl());
            assertEquals(expected.getStatus(), actual.getStatus());
            assertEquals(expected.getWeight(), actual.getWeight());
            assertEquals(expected.getProps(), actual.getProps());
            assertNull(actual.getId());
            assertNull(actual.getDateUpdated());
            assertNull(actual.getDiscoveryHandlerId());
            assertNull(actual.getNamespaceId());
        }
    }

    @Test
    public void testForDeleteOmitsUpstreamsAndRetainsSelectorIdentity() {
        DiscoverySyncData source = sampleDiscovery();
        DiscoverySyncPayload deletePayload = DiscoverySyncPayload.forDelete(source);

        String json = GsonUtils.getInstance().toJson(deletePayload);
        JsonObject root = JsonParser.parseString(json).getAsJsonObject();
        assertFalse(root.has("upstreamDataList"));
        assertFalse(root.has("discoveryHandlerId"));
        assertEquals("selector-1", root.get("selectorId").getAsString());
        assertEquals("divide", root.get("pluginName").getAsString());
        assertEquals("tcp-route", root.get("selectorName").getAsString());
        assertEquals(Constants.SYS_DEFAULT_NAMESPACE_ID, root.get("namespaceId").getAsString());
        assertEquals(1, source.getUpstreamDataList().size());
    }

    @Test
    public void testEmptyAndNullUpstreamListsAndNullSourceHandledCleanly() {
        assertNull(DiscoverySyncPayload.from(null));
        assertNull(DiscoverySyncPayload.forDelete(null));

        DiscoverySyncData empty = sampleDiscovery();
        empty.setUpstreamDataList(Collections.emptyList());
        JsonObject emptyRoot = JsonParser.parseString(
                GsonUtils.getInstance().toJson(DiscoverySyncPayload.from(empty))).getAsJsonObject();
        assertTrue(emptyRoot.getAsJsonArray("upstreamDataList").isEmpty());

        DiscoverySyncData withNullEntry = sampleDiscovery();
        List<DiscoveryUpstreamData> list = new ArrayList<>(withNullEntry.getUpstreamDataList());
        list.add(null);
        withNullEntry.setUpstreamDataList(list);
        DiscoverySyncPayload projected = DiscoverySyncPayload.from(withNullEntry);
        assertEquals(2, projected.upstreamDataList().size());
        assertNull(projected.upstreamDataList().get(1));
    }

    @ParameterizedTest
    @CsvSource({"UTC, 2026-12-03 00:00:00", "GMT+08:00, 2026-12-03 08:00:00"})
    public void jacksonCreationTimeCanBeReadByTheGateway(final String adminTimeZone,
                                                         final String expectedLocalTime) throws JsonProcessingException {
        ObjectMapper mapper = new ObjectMapper().disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .setTimeZone(TimeZone.getTimeZone(adminTimeZone));
        DiscoverySyncData source = new DiscoverySyncData();
        DiscoveryUpstreamData upstream = new DiscoveryUpstreamData();
        upstream.setDateCreated(Timestamp.from(Instant.parse("2026-12-03T00:00:00.456Z")));
        source.setUpstreamDataList(List.of(upstream, new DiscoveryUpstreamData()));

        DiscoverySyncData full = GsonUtils.getGson().fromJson(mapper.writeValueAsString(source), DiscoverySyncData.class);
        String compactJson = mapper.writeValueAsString(DiscoverySyncPayload.from(source));
        DiscoverySyncData compact = GsonUtils.getGson().fromJson(compactJson, DiscoverySyncData.class);

        Timestamp legacyTime = full.getUpstreamDataList().get(0).getDateCreated();
        assertEquals(Timestamp.valueOf(expectedLocalTime), legacyTime);
        assertEquals(legacyTime, compact.getUpstreamDataList().get(0).getDateCreated());
        assertNull(compact.getUpstreamDataList().get(1).getDateCreated());
    }

    private DiscoverySyncData sampleDiscovery() {
        DiscoveryUpstreamData upstream = new DiscoveryUpstreamData();
        upstream.setId("2111700000000000001");
        upstream.setDateCreated(Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 12, 30, 45)));
        upstream.setDateUpdated(Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 12, 31, 0)));
        upstream.setDiscoveryHandlerId("2111700000000000000");
        upstream.setProtocol("http://");
        upstream.setUrl("10.0.0.1:8080");
        upstream.setStatus(0);
        upstream.setWeight(100);
        upstream.setProps("{\"warmup\":600000,\"healthCheckEnabled\":false}");
        upstream.setNamespaceId(Constants.SYS_DEFAULT_NAMESPACE_ID);

        DiscoverySyncData data = new DiscoverySyncData();
        data.setSelectorId("selector-1");
        data.setPluginName("divide");
        data.setSelectorName("tcp-route");
        data.setNamespaceId(Constants.SYS_DEFAULT_NAMESPACE_ID);
        data.setDiscoveryHandlerId("2111700000000000000");
        data.setUpstreamDataList(Collections.singletonList(upstream));
        return data;
    }
}
