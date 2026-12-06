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

package org.apache.shenyu.sync.data.apollo;

import com.ctrip.framework.apollo.Config;
import com.ctrip.framework.apollo.ConfigChangeListener;
import com.ctrip.framework.apollo.enums.PropertyChangeType;
import com.ctrip.framework.apollo.model.ConfigChange;
import com.ctrip.framework.apollo.model.ConfigChangeEvent;
import org.apache.shenyu.common.config.ShenyuConfig;
import org.apache.shenyu.common.constant.ApolloPathConstants;
import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.dto.AppAuthData;
import org.apache.shenyu.common.dto.DiscoverySyncData;
import org.apache.shenyu.common.dto.DiscoverySyncPayload;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.dto.PluginData;
import org.apache.shenyu.common.dto.ProxySelectorData;
import org.apache.shenyu.common.dto.RuleData;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.utils.GsonUtils;
import org.apache.shenyu.sync.data.api.AuthDataSubscriber;
import org.apache.shenyu.sync.data.api.DiscoveryUpstreamDataSubscriber;
import org.apache.shenyu.sync.data.api.DiscoveryUpstreamKey;
import org.apache.shenyu.sync.data.api.MetaDataSubscriber;
import org.apache.shenyu.sync.data.api.PluginDataSubscriber;
import org.apache.shenyu.sync.data.api.ProxySelectorDataSubscriber;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Test case for {@link ApolloDataService}.
 */
@ExtendWith(MockitoExtension.class)
class ApolloDataServiceTest {

    private static final String NAMESPACE = "shenyu";

    @Mock
    private Config configService;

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

    private ShenyuConfig shenyuConfig;

    private ConfigChangeListener capturedListener;

    @BeforeEach
    void setUp() {
        shenyuConfig = new ShenyuConfig();
        shenyuConfig.setNamespace(NAMESPACE);

        lenient().when(configService.getProperty(anyString(), any())).thenReturn("[]");
    }

    @Test
    void testConstructorAndClose() {
        final ApolloDataService apolloDataService = new ApolloDataService(
                configService,
                pluginDataSubscriber,
                Collections.singletonList(metaDataSubscriber),
                Collections.singletonList(authDataSubscriber),
                Collections.singletonList(proxySelectorDataSubscriber),
                Collections.singletonList(discoveryUpstreamDataSubscriber),
                shenyuConfig
        );

        ArgumentCaptor<ConfigChangeListener> listenerCaptor = ArgumentCaptor.forClass(ConfigChangeListener.class);
        verify(configService).addChangeListener(listenerCaptor.capture(), anySet(), eq(ApolloPathConstants.pathKeySet(NAMESPACE)));

        capturedListener = listenerCaptor.getValue();
        assertNotNull(capturedListener);

        apolloDataService.close();
        verify(configService).removeChangeListener(capturedListener);
    }

    @Test
    void testCloseWithNullListener() {
        lenient().when(configService.getProperty(anyString(), any())).thenReturn(null);

        ApolloDataService apolloDataService = new ApolloDataService(
                configService,
                null,
                Collections.emptyList(),
                Collections.emptyList(),
                Collections.emptyList(),
                Collections.emptyList(),
                shenyuConfig
        );

        apolloDataService.close();
        verify(configService, times(1)).removeChangeListener(any());
    }

    @Test
    void testPluginDataChange() {
        ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.PLUGIN_DATA_ID + ".test-plugin",
                "{\"id\":\"1\",\"name\":\"test\"}",
                PropertyChangeType.MODIFIED
        );

        capturedListener.onChange(event);
        verify(pluginDataSubscriber, times(1)).onSubscribe(any());
    }

    @Test
    void testPluginDataAdd() {
        ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.PLUGIN_DATA_ID + ".new-plugin",
                "{\"id\":\"2\",\"name\":\"new\"}",
                PropertyChangeType.ADDED
        );

        capturedListener.onChange(event);
        verify(pluginDataSubscriber, times(1)).onSubscribe(any());
    }

    @Test
    void testPluginDataDeleted() {
        ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.PLUGIN_DATA_ID + ".test-plugin",
                null,
                PropertyChangeType.DELETED
        );

        capturedListener.onChange(event);
        ArgumentCaptor<PluginData> captor = ArgumentCaptor.forClass(PluginData.class);
        verify(pluginDataSubscriber, times(1)).unSubscribe(captor.capture());
        assertEquals("test-plugin", captor.getValue().getName());
    }

    @ParameterizedTest
    @EnumSource(PropertyChangeType.class)
    void testPluginDataKeyEndingWithList(final PropertyChangeType changeType) {
        createApolloDataService();

        final ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.PLUGIN_DATA_ID + ".blacklist",
                PropertyChangeType.DELETED.equals(changeType) ? null : "{\"name\":\"blacklist\"}",
                changeType
        );

        capturedListener.onChange(event);
        final ArgumentCaptor<PluginData> captor = ArgumentCaptor.forClass(PluginData.class);
        if (PropertyChangeType.DELETED.equals(changeType)) {
            verify(pluginDataSubscriber).unSubscribe(captor.capture());
        } else {
            verify(pluginDataSubscriber).onSubscribe(captor.capture());
        }
        assertEquals("blacklist", captor.getValue().getName());
    }

    @Test
    void testSelectorDataChange() {
        ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.SELECTOR_DATA_ID + ".test-plugin.test-selector",
                "{\"id\":\"1\",\"name\":\"test\"}",
                PropertyChangeType.MODIFIED
        );

        capturedListener.onChange(event);
        verify(pluginDataSubscriber, times(1)).onSelectorSubscribe(any());
    }

    @ParameterizedTest
    @EnumSource(PropertyChangeType.class)
    void testSelectorDataKeyEndingWithList(final PropertyChangeType changeType) {
        createApolloDataService();

        final ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.SELECTOR_DATA_ID + ".test-plugin.selector-whitelist",
                PropertyChangeType.DELETED.equals(changeType) ? null : "{\"id\":\"selector-whitelist\",\"pluginName\":\"test-plugin\"}",
                changeType
        );

        capturedListener.onChange(event);
        final ArgumentCaptor<SelectorData> captor = ArgumentCaptor.forClass(SelectorData.class);
        if (PropertyChangeType.DELETED.equals(changeType)) {
            verify(pluginDataSubscriber).unSelectorSubscribe(captor.capture());
        } else {
            verify(pluginDataSubscriber).onSelectorSubscribe(captor.capture());
        }
        assertEquals("selector-whitelist", captor.getValue().getId());
        assertEquals("test-plugin", captor.getValue().getPluginName());
    }

    @Test
    void testRuleDataChange() {
        ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.RULE_DATA_ID + ".test-plugin.test-selector.test-rule",
                "{\"id\":\"1\",\"name\":\"test\"}",
                PropertyChangeType.MODIFIED
        );

        capturedListener.onChange(event);
        verify(pluginDataSubscriber, times(1)).onRuleSubscribe(any());
    }

    @Test
    void testRuleDataDeleted() {
        ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.RULE_DATA_ID + ".test-plugin.test-selector.test-rule",
                null,
                PropertyChangeType.DELETED
        );

        capturedListener.onChange(event);
        ArgumentCaptor<RuleData> captor = ArgumentCaptor.forClass(RuleData.class);
        verify(pluginDataSubscriber, times(1)).unRuleSubscribe(captor.capture());
        assertEquals("test-plugin", captor.getValue().getPluginName());
        assertEquals("test-selector", captor.getValue().getSelectorId());
        assertEquals("test-rule", captor.getValue().getId());
    }

    @Test
    void testAuthDataChange() {
        ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.AUTH_DATA_ID + ".test-auth",
                "{\"appKey\":\"test\"}",
                PropertyChangeType.MODIFIED
        );

        capturedListener.onChange(event);
        verify(authDataSubscriber, times(1)).onSubscribe(any());
    }

    @ParameterizedTest
    @EnumSource(PropertyChangeType.class)
    void testAuthDataKeyEndingWithList(final PropertyChangeType changeType) {
        createApolloDataService();

        final ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.AUTH_DATA_ID + ".whitelist",
                PropertyChangeType.DELETED.equals(changeType) ? null : "{\"appKey\":\"whitelist\"}",
                changeType
        );

        capturedListener.onChange(event);
        final ArgumentCaptor<AppAuthData> captor = ArgumentCaptor.forClass(AppAuthData.class);
        if (PropertyChangeType.DELETED.equals(changeType)) {
            verify(authDataSubscriber).unSubscribe(captor.capture());
        } else {
            verify(authDataSubscriber).onSubscribe(captor.capture());
        }
        assertEquals("whitelist", captor.getValue().getAppKey());
    }

    @Test
    void testMetaDataChange() {
        ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.META_DATA_ID + ".test-meta",
                "{\"id\":\"1\",\"path\":\"/test\"}",
                PropertyChangeType.MODIFIED
        );

        capturedListener.onChange(event);
        verify(metaDataSubscriber, times(1)).onSubscribe(any());
    }

    @Test
    void testProxySelectorDataChange() {
        ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.PROXY_SELECTOR_DATA_ID + ".test-plugin.test-proxy",
                "{\"id\":\"1\",\"name\":\"test\"}",
                PropertyChangeType.MODIFIED
        );

        capturedListener.onChange(event);
        verify(proxySelectorDataSubscriber, times(1)).onSubscribe(any());
    }

    @Test
    void testProxySelectorDataDeleted() {
        ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.PROXY_SELECTOR_DATA_ID + ".test-plugin.selector-id",
                null,
                PropertyChangeType.DELETED
        );

        capturedListener.onChange(event);
        ArgumentCaptor<ProxySelectorData> captor = ArgumentCaptor.forClass(ProxySelectorData.class);
        verify(proxySelectorDataSubscriber, times(1)).unSubscribe(captor.capture());
        assertEquals("test-plugin", captor.getValue().getPluginName());
        assertEquals("selector-id", captor.getValue().getId());
    }

    @Test
    void testDiscoveryDataChange() {
        ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.DISCOVERY_DATA_ID + ".test-plugin.test-discovery",
                "{\"name\":\"test\"}",
                PropertyChangeType.MODIFIED
        );

        capturedListener.onChange(event);
        verify(discoveryUpstreamDataSubscriber, times(1)).onSubscribe(any());
    }

    @Test
    void testCompactDiscoveryPayloadConsumeEmptyClearAndDelete() {
        createApolloDataService();
        Timestamp created = Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 15, 0, 0));
        DiscoveryUpstreamData upstream = new DiscoveryUpstreamData();
        upstream.setId("row-apollo");
        upstream.setDateCreated(created);
        upstream.setDateUpdated(Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 15, 5, 0)));
        upstream.setDiscoveryHandlerId("handler-apollo");
        upstream.setProtocol("http://");
        upstream.setUrl("10.0.0.30:8080");
        upstream.setStatus(0);
        upstream.setWeight(60);
        upstream.setProps("{\"warmup\":5000}");
        upstream.setNamespaceId(Constants.SYS_DEFAULT_NAMESPACE_ID);

        DiscoverySyncData source = new DiscoverySyncData();
        source.setSelectorId("selector-apollo");
        source.setPluginName("divide");
        source.setSelectorName("apollo-route");
        source.setNamespaceId(Constants.SYS_DEFAULT_NAMESPACE_ID);
        source.setDiscoveryHandlerId("handler-apollo");
        source.setUpstreamDataList(Collections.singletonList(upstream));

        String key = NAMESPACE + "." + ApolloPathConstants.DISCOVERY_DATA_ID + ".divide.selector-apollo";
        capturedListener.onChange(mockConfigChangeEvent(
                key, GsonUtils.getInstance().toJson(DiscoverySyncPayload.from(source)), PropertyChangeType.MODIFIED));

        source.setUpstreamDataList(Collections.emptyList());
        capturedListener.onChange(mockConfigChangeEvent(
                key, GsonUtils.getInstance().toJson(DiscoverySyncPayload.from(source)), PropertyChangeType.MODIFIED));

        ArgumentCaptor<DiscoverySyncData> captor = ArgumentCaptor.forClass(DiscoverySyncData.class);
        verify(discoveryUpstreamDataSubscriber, times(2)).onSubscribe(captor.capture());
        DiscoverySyncData first = captor.getAllValues().get(0);
        assertEquals("selector-apollo", first.getSelectorId());
        assertNull(first.getDiscoveryHandlerId());
        assertEquals(created, first.getUpstreamDataList().get(0).getDateCreated());
        assertNull(first.getUpstreamDataList().get(0).getId());
        assertTrue(captor.getAllValues().get(1).getUpstreamDataList().isEmpty());

        capturedListener.onChange(mockConfigChangeEvent(key, null, PropertyChangeType.DELETED));
        ArgumentCaptor<DiscoveryUpstreamKey> deleteCaptor = ArgumentCaptor.forClass(DiscoveryUpstreamKey.class);
        verify(discoveryUpstreamDataSubscriber).unSubscribe(deleteCaptor.capture());
        assertEquals("divide", deleteCaptor.getValue().pluginName());
        assertEquals("selector-apollo", deleteCaptor.getValue().selectorId());
    }

    @ParameterizedTest
    @EnumSource(PropertyChangeType.class)
    void testListKeySkipped(final PropertyChangeType changeType) {
        ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mockConfigChangeEvent(
                NAMESPACE + "." + ApolloPathConstants.PLUGIN_DATA_ID + ".list",
                "[\"test-plugin\"]",
                changeType
        );

        capturedListener.onChange(event);
        verifyNoInteractions(pluginDataSubscriber);
    }

    @Test
    void testChangeKeyWithoutNamespacePrefixIgnored() {
        ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mockConfigChangeEvent(
                "other-namespace." + ApolloPathConstants.PLUGIN_DATA_ID + ".test-plugin",
                "{\"id\":\"1\",\"name\":\"test\"}",
                PropertyChangeType.MODIFIED
        );

        capturedListener.onChange(event);
        verifyNoInteractions(pluginDataSubscriber);
    }

    @Test
    void testNullConfigChange() {
        final ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mock(ConfigChangeEvent.class);
        Set<String> keys = new HashSet<>();
        keys.add("test-key");
        when(event.changedKeys()).thenReturn(keys);
        when(event.getChange("test-key")).thenReturn(null);

        capturedListener.onChange(event);
        // Should handle null config change gracefully
        assertNotNull(apolloDataService);
    }

    @Test
    void testExceptionInChangeHandler() {
        final ApolloDataService apolloDataService = createApolloDataService();

        ConfigChangeEvent event = mock(ConfigChangeEvent.class);
        Set<String> keys = new HashSet<>();
        keys.add(NAMESPACE + "." + ApolloPathConstants.PLUGIN_DATA_ID + ".test");
        when(event.changedKeys()).thenReturn(keys);
        when(event.getChange(anyString())).thenThrow(new RuntimeException("Test exception"));

        capturedListener.onChange(event);
        // Should handle exception gracefully
        assertNotNull(apolloDataService);
    }

    private ApolloDataService createApolloDataService() {
        ApolloDataService service = new ApolloDataService(
                configService,
                pluginDataSubscriber,
                Collections.singletonList(metaDataSubscriber),
                Collections.singletonList(authDataSubscriber),
                Collections.singletonList(proxySelectorDataSubscriber),
                Collections.singletonList(discoveryUpstreamDataSubscriber),
                shenyuConfig
        );

        ArgumentCaptor<ConfigChangeListener> listenerCaptor = ArgumentCaptor.forClass(ConfigChangeListener.class);
        verify(configService).addChangeListener(listenerCaptor.capture(), anySet(), eq(ApolloPathConstants.pathKeySet(NAMESPACE)));
        capturedListener = listenerCaptor.getValue();

        return service;
    }

    private ConfigChangeEvent mockConfigChangeEvent(final String key, final String newValue, final PropertyChangeType changeType) {
        ConfigChangeEvent event = mock(ConfigChangeEvent.class);
        ConfigChange configChange = mock(ConfigChange.class);

        Set<String> keys = new HashSet<>();
        keys.add(key);

        when(event.changedKeys()).thenReturn(keys);
        when(event.getChange(key)).thenReturn(configChange);
        when(configChange.getNewValue()).thenReturn(newValue);
        lenient().when(configChange.getChangeType()).thenReturn(changeType);

        return event;
    }
}

