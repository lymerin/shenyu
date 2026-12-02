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

package org.apache.shenyu.admin.config;

import org.apache.shenyu.admin.listener.etcd.EtcdDataDataChangedListener;
import org.apache.shenyu.admin.service.SyncDataService;
import org.apache.shenyu.infra.etcd.client.EtcdClient;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.support.PropertySourcesPlaceholderConfigurer;
import org.springframework.core.env.MapPropertySource;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

public class EtcdSyncConfigurationTest {

    @Test
    public void testEtcdDataChangedListener() {
        EtcdSyncConfiguration etcdListener = new EtcdSyncConfiguration();
        EtcdClient client = mock(EtcdClient.class);
        assertNotNull(etcdListener.etcdDataChangedListener(client));
    }

    @Test
    public void testEtcdDataChangedListenerSpringPropertyBinding() {
        assertFalse(loadCompactFlag(null));
        assertFalse(loadCompactFlag("false"));
        assertTrue(loadCompactFlag("true"));
    }

    private static boolean loadCompactFlag(final String compactProperty) {
        Map<String, Object> props = new HashMap<>();
        props.put("shenyu.sync.etcd.url", "http://localhost:2379");
        if (Objects.nonNull(compactProperty)) {
            props.put("shenyu.sync.etcd.compact-discovery-payload", compactProperty);
        }
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", props));
            context.registerBean(EtcdClient.class, () -> mock(EtcdClient.class));
            context.registerBean(SyncDataService.class, () -> mock(SyncDataService.class));
            context.register(PropertySourcesPlaceholderConfigurer.class, EtcdSyncConfiguration.class);
            context.refresh();
            return context.getBean(EtcdDataDataChangedListener.class).isCompactDiscoveryPayload();
        }
    }
    
    @Test
    public void testEtcdDataInit() {
        EtcdSyncConfiguration etcdListener = new EtcdSyncConfiguration();
        EtcdClient client = mock(EtcdClient.class);
        assertNotNull(etcdListener.etcdDataChangedInit(client));
    }
    
}
