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

package org.apache.shenyu.admin.listener.apollo;

import org.apache.shenyu.admin.config.ApolloSyncConfiguration;
import org.apache.shenyu.admin.config.properties.ApolloProperties;
import org.apache.shenyu.admin.service.SyncDataService;
import org.apache.shenyu.common.constant.ApolloPathConstants;
import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.dto.DiscoverySyncData;
import org.apache.shenyu.common.dto.DiscoverySyncPayload;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.enums.DataEventTypeEnum;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.support.PropertySourcesPlaceholderConfigurer;
import org.springframework.core.env.MapPropertySource;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ContextConfiguration(classes = {ApolloDataChangedListener.class})
@RunWith(SpringJUnit4ClassRunner.class)
public class ApolloDataChangedListenerTest {

    @MockBean
    private ApolloClient apolloClient;

    @Autowired
    private ApolloDataChangedListener apolloDataChangedListener;

    /**
     * Method under test: {@link ApolloDataChangedListener#ApolloDataChangedListener(ApolloClient)}.
     */
    @Test
    public void testConstructor() {
        ApolloProperties apolloConfig = new ApolloProperties();
        apolloConfig.setAppId("42");
        apolloConfig.setClusterName("Cluster Name");
        apolloConfig.setEnv("Env");
        apolloConfig.setMeta("Meta");
        apolloConfig.setNamespace("Namespace");
        apolloConfig.setPortalUrl("http://localhost:8080");
        apolloConfig.setToken("ABC123");
        new ApolloDataChangedListener(new ApolloClient(apolloConfig));
    }

    /**
     * Method under test: {@link ApolloDataChangedListener#doPublishConfig(String, Object)}.
     */
    @Test
    public void testPublishConfig() {
        doNothing().when(apolloClient)
                .createOrUpdateItem(Mockito.any(), Mockito.<Object>any(), Mockito.any());
        doNothing().when(apolloClient).publishNamespace(Mockito.any(), Mockito.any());
        apolloDataChangedListener.doPublishConfig("42", "Data");
        verify(apolloClient).createOrUpdateItem(Mockito.any(), Mockito.<Object>any(), Mockito.any());
        verify(apolloClient).publishNamespace(Mockito.any(), Mockito.any());
    }

    /**
     * Method under test: {@link ApolloDataChangedListener#getConfig(String)}.
     */
    @Test
    public void testGetConfig() {
        when(apolloClient.getItemValue(Mockito.any())).thenReturn("42");
        assertEquals("42", apolloDataChangedListener.getConfig("42"));
        verify(apolloClient).getItemValue(Mockito.any());
    }

    /**
     * Method under test: {@link ApolloDataChangedListener#getConfig(String)}.
     */
    @Test
    public void testGetConfig2() {
        when(apolloClient.getItemValue(Mockito.any())).thenReturn("");
        assertEquals("", apolloDataChangedListener.getConfig("42"));
        verify(apolloClient).getItemValue(Mockito.any());
    }

    @Test
    public void testOnDiscoveryUpstreamChangedCompactOptIn() {
        when(apolloClient.getItemValue(anyString())).thenReturn(null);
        DiscoverySyncData discoverySyncData = new DiscoverySyncData();
        discoverySyncData.setDiscoveryHandlerId("handler-1");
        discoverySyncData.setNamespaceId(Constants.SYS_DEFAULT_NAMESPACE_ID);
        discoverySyncData.setPluginName("divide");
        discoverySyncData.setSelectorId("selector-1");
        discoverySyncData.setUpstreamDataList(Collections.singletonList(
                DiscoveryUpstreamData.builder().id("up-1").url("127.0.0.1:8080").build()));

        assertFalse(apolloDataChangedListener.isCompactDiscoveryPayload());
        ApolloDataChangedListener compactListener = new ApolloDataChangedListener(apolloClient);
        compactListener.setCompactDiscoveryPayload(true);
        assertTrue(compactListener.isCompactDiscoveryPayload());
        compactListener.onDiscoveryUpstreamChanged(Collections.singletonList(discoverySyncData), DataEventTypeEnum.UPDATE);

        String dataId = Constants.SYS_DEFAULT_NAMESPACE_ID + "." + ApolloPathConstants.DISCOVERY_DATA_ID + ".divide.selector-1";
        verify(apolloClient).createOrUpdateItem(eq(dataId), isA(DiscoverySyncPayload.class), anyString());
    }

    @Test
    public void testSyncConfigurationSpringPropertyBinding() {
        assertFalse(loadCompactFlag(null));
        assertFalse(loadCompactFlag("false"));
        assertTrue(loadCompactFlag("true"));
    }

    private static boolean loadCompactFlag(final String compactProperty) {
        Map<String, Object> props = new HashMap<>();
        props.put("shenyu.sync.apollo.meta", "http://localhost:8080");
        props.put("shenyu.sync.apollo.portalUrl", "http://localhost:8070");
        props.put("shenyu.sync.apollo.token", "token");
        props.put("shenyu.sync.apollo.appId", "shenyu");
        props.put("shenyu.sync.apollo.env", "dev");
        props.put("shenyu.sync.apollo.clusterName", "default");
        props.put("shenyu.sync.apollo.namespace", "application");
        if (Objects.nonNull(compactProperty)) {
            props.put("shenyu.sync.apollo.compact-discovery-payload", compactProperty);
        }
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", props));
            context.registerBean(SyncDataService.class, () -> Mockito.mock(SyncDataService.class));
            context.register(PropertySourcesPlaceholderConfigurer.class, ApolloSyncConfiguration.class);
            context.refresh();
            return context.getBean(ApolloDataChangedListener.class).isCompactDiscoveryPayload();
        }
    }
}

