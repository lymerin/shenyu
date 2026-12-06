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

package org.apache.shenyu.admin.controller;

import org.apache.shenyu.admin.exception.ShenyuAdminException;
import org.apache.shenyu.admin.listener.http.HttpLongPollingDataChangedListener;
import org.apache.shenyu.admin.model.vo.NamespaceVO;
import org.apache.shenyu.admin.service.MachineAccessPolicy;
import org.apache.shenyu.admin.service.NamespaceService;
import org.apache.shenyu.admin.utils.ShenyuResultMessage;
import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.dto.ConfigData;
import org.apache.shenyu.common.dto.DiscoverySyncData;
import org.apache.shenyu.common.dto.DiscoverySyncPayload;
import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.enums.ConfigGroupEnum;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.Collections;

import static org.apache.shenyu.common.constant.Constants.SYS_DEFAULT_NAMESPACE_ID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.core.Is.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Test cases for ConfigController.
 */
@ExtendWith(MockitoExtension.class)
public final class ConfigControllerTest {

    private MockMvc mockMvc;

    @InjectMocks
    private ConfigController configController;

    @Mock
    private HttpLongPollingDataChangedListener mockLongPollingListener;

    @Mock
    private NamespaceService namespaceService;

    @Mock
    private MachineAccessPolicy machineAccessPolicy;

    @BeforeEach
    public void setUp() {
        this.mockMvc = MockMvcBuilders.standaloneSetup(configController).build();
    }

    @Test
    public void testFetchConfigs() throws Exception {
        // Configure HttpLongPollingDataChangedListener.fetchConfig(...).
        final ConfigData<?> configData = new ConfigData<>("md5-value1", 0L, Collections.emptyList());
        final NamespaceVO namespaceVO = new NamespaceVO();
        doReturn(configData).when(mockLongPollingListener).fetchConfig(ConfigGroupEnum.APP_AUTH, SYS_DEFAULT_NAMESPACE_ID);
        doReturn(namespaceVO).when(namespaceService).findByNamespaceId(SYS_DEFAULT_NAMESPACE_ID);
        // Run the test
        final MockHttpServletResponse response = mockMvc.perform(get("/configs/fetch")
                        .param("groupKeys", new String[]{ConfigGroupEnum.APP_AUTH.toString()})
                        .param("namespaceId", SYS_DEFAULT_NAMESPACE_ID)
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.message", is(ShenyuResultMessage.SUCCESS)))
                .andExpect(jsonPath("$.data['APP_AUTH'].md5", is("md5-value1")))
                .andReturn().getResponse();

        // Verify the results
        assertThat(response.getStatus()).isEqualTo(HttpStatus.OK.value());
        verify(machineAccessPolicy).requireSync(SYS_DEFAULT_NAMESPACE_ID);
    }

    @Test
    public void testFetchDiscoveryConfigsNegotiatesCompactHeader() throws Exception {
        DiscoveryUpstreamData upstream = new DiscoveryUpstreamData();
        upstream.setId("row-1");
        upstream.setDateCreated(Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 9, 30, 0)));
        upstream.setDateUpdated(Timestamp.valueOf(LocalDateTime.of(2026, 10, 18, 9, 31, 0)));
        upstream.setDiscoveryHandlerId("handler-1");
        upstream.setProtocol("http://");
        upstream.setUrl("10.0.0.1:8080");
        upstream.setStatus(0);
        upstream.setWeight(100);
        upstream.setProps("{}");
        upstream.setNamespaceId(SYS_DEFAULT_NAMESPACE_ID);
        DiscoverySyncData source = new DiscoverySyncData();
        source.setSelectorId("sel-1");
        source.setPluginName("divide");
        source.setSelectorName("tcp-1");
        source.setNamespaceId(SYS_DEFAULT_NAMESPACE_ID);
        source.setDiscoveryHandlerId("handler-1");
        source.setUpstreamDataList(Collections.singletonList(upstream));

        final ConfigData<DiscoverySyncPayload> compactData = new ConfigData<>(
                "compact-md5", 100L, Collections.singletonList(DiscoverySyncPayload.from(source)));
        doReturn(true).when(mockLongPollingListener).isCompactDiscoveryPayloadEnabled();
        doReturn(compactData).when(mockLongPollingListener).fetchDiscoveryConfig(SYS_DEFAULT_NAMESPACE_ID, true);
        doReturn(new NamespaceVO()).when(namespaceService).findByNamespaceId(SYS_DEFAULT_NAMESPACE_ID);

        mockMvc.perform(get("/configs/fetch")
                        .param("groupKeys", new String[]{ConfigGroupEnum.DISCOVER_UPSTREAM.toString()})
                        .param("namespaceId", SYS_DEFAULT_NAMESPACE_ID)
                        .header(Constants.X_SHENYU_DISCOVERY_PAYLOAD, Constants.COMPACT_DISCOVERY_PAYLOAD_V1)
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(header().string(Constants.X_SHENYU_DISCOVERY_PAYLOAD, Constants.COMPACT_DISCOVERY_PAYLOAD_V1))
                .andExpect(jsonPath("$.data['DISCOVER_UPSTREAM'].md5", is("compact-md5")))
                .andExpect(jsonPath("$.data['DISCOVER_UPSTREAM'].data[0].selectorId", is("sel-1")))
                .andExpect(jsonPath("$.data['DISCOVER_UPSTREAM'].data[0].discoveryHandlerId").doesNotExist())
                .andExpect(jsonPath("$.data['DISCOVER_UPSTREAM'].data[0].upstreamDataList[0].id").doesNotExist())
                .andExpect(jsonPath("$.data['DISCOVER_UPSTREAM'].data[0].upstreamDataList[0].url", is("10.0.0.1:8080")));
        verify(mockLongPollingListener).fetchDiscoveryConfig(SYS_DEFAULT_NAMESPACE_ID, true);

        doReturn(false).when(mockLongPollingListener).isCompactDiscoveryPayloadEnabled();
        mockMvc.perform(get("/configs/fetch")
                        .param("groupKeys", new String[]{ConfigGroupEnum.DISCOVER_UPSTREAM.toString()})
                        .param("namespaceId", SYS_DEFAULT_NAMESPACE_ID)
                        .header(Constants.X_SHENYU_DISCOVERY_PAYLOAD, Constants.COMPACT_DISCOVERY_PAYLOAD_V1)
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(header().doesNotExist(Constants.X_SHENYU_DISCOVERY_PAYLOAD));
    }

    @Test
    public void testFetchConfigsRejectsNonMemberCaller() throws Exception {
        doReturn(new NamespaceVO()).when(namespaceService).findByNamespaceId(SYS_DEFAULT_NAMESPACE_ID);
        org.mockito.Mockito.doThrow(new ShenyuAdminException("Machine auth check failed"))
                .when(machineAccessPolicy).requireSync(SYS_DEFAULT_NAMESPACE_ID);
        assertThat(org.junit.jupiter.api.Assertions.assertThrows(jakarta.servlet.ServletException.class,
                () -> mockMvc.perform(get("/configs/fetch")
                        .param("groupKeys", new String[]{ConfigGroupEnum.APP_AUTH.toString()})
                        .param("namespaceId", SYS_DEFAULT_NAMESPACE_ID)
                        .accept(MediaType.APPLICATION_JSON))).getCause()).isInstanceOf(ShenyuAdminException.class);
        verify(mockLongPollingListener, org.mockito.Mockito.never())
                .fetchConfig(any(ConfigGroupEnum.class), any(String.class));
    }

    @Test
    public void testListener() throws Exception {
        // Run the test
        final MockHttpServletResponse response = mockMvc.perform(post("/configs/listener")
                        .accept(MediaType.APPLICATION_JSON))
                .andReturn().getResponse();

        // Verify the results
        assertThat(response.getStatus()).isEqualTo(HttpStatus.OK.value());
        verify(mockLongPollingListener).doLongPolling(any(HttpServletRequest.class), any(HttpServletResponse.class));
        verify(machineAccessPolicy).requireSync(null);
    }
}
