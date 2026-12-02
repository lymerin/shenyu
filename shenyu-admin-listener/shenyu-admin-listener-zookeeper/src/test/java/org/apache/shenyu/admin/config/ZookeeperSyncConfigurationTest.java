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

import org.apache.curator.test.TestingServer;
import org.apache.shenyu.admin.listener.zookeeper.ZookeeperDataChangedListener;
import org.apache.shenyu.admin.service.SyncDataService;
import org.apache.shenyu.infra.zookeeper.client.ZookeeperClient;
import org.apache.shenyu.infra.zookeeper.config.ZookeeperConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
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

public class ZookeeperSyncConfigurationTest {
    
    private static TestingServer zkServer;
    
    private static ZookeeperClient zkClient;
    
    @BeforeAll
    public static void setUpBeforeClass() throws Exception {
        zkServer = new TestingServer();
        ZookeeperConfig config = ZookeeperConfig.builder()
                .url(zkServer.getConnectString())
                .maxSleepTimeMilliseconds(3000)
                .baseSleepTimeMilliseconds(3000)
                .connectionTimeoutMilliseconds(3000)
                .sessionTimeoutMilliseconds(3000)
                .maxRetries(3)
                .build();
        zkClient = new ZookeeperClient(config);
    }
    
    @AfterAll
    public static void tearDown() throws Exception {
        zkClient.close();
        zkServer.stop();
    }
    
    @Test
    public void testZookeeperDataChangedListener() {
        ZookeeperSyncConfiguration zookeeperListener = new ZookeeperSyncConfiguration();
        assertNotNull(zookeeperListener.zookeeperDataChangedListener(zkClient));
    }

    @Test
    public void testZookeeperDataChangedListenerSpringPropertyBinding() {
        assertFalse(loadCompactFlag(null));
        assertFalse(loadCompactFlag("false"));
        assertTrue(loadCompactFlag("true"));
    }

    private static boolean loadCompactFlag(final String compactProperty) {
        Map<String, Object> props = new HashMap<>();
        props.put("shenyu.sync.zookeeper.url", "localhost:2181");
        if (Objects.nonNull(compactProperty)) {
            props.put("shenyu.sync.zookeeper.compact-discovery-payload", compactProperty);
        }
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", props));
            context.registerBean(ZookeeperClient.class, () -> mock(ZookeeperClient.class));
            context.registerBean(SyncDataService.class, () -> mock(SyncDataService.class));
            context.register(PropertySourcesPlaceholderConfigurer.class, ZookeeperSyncConfiguration.class);
            context.refresh();
            return context.getBean(ZookeeperDataChangedListener.class).isCompactDiscoveryPayload();
        }
    }
    
    @Test
    public void testZookeeperDataInit() {
        ZookeeperSyncConfiguration zookeeperListener = new ZookeeperSyncConfiguration();
        assertNotNull(zookeeperListener.zookeeperDataChangedInit(zkClient));
    }
    
    @AfterEach
    public void after() {
        zkClient.close();
    }

}
