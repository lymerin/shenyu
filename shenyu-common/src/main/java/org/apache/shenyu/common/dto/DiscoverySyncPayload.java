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

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.shenyu.common.utils.DateUtils;

import java.sql.Timestamp;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Compact gateway-facing projection of {@link DiscoverySyncData}.
 *
 * <p>Omits Admin persistence/binding fields ({@code discoveryHandlerId}, per-upstream {@code id},
 * {@code dateUpdated}, {@code discoveryHandlerId}, and repeated {@code namespaceId}) while
 * retaining all runtime fields required by built-in gateway handlers without mutating the source
 * {@link DiscoverySyncData}.</p>
 *
 * @param selectorId selector identity
 * @param pluginName plugin handler identity
 * @param selectorName selector name used by TCP routing and deletion identity
 * @param namespaceId namespace identity
 * @param upstreamDataList runtime upstream configuration, or {@code null} on compact delete payloads
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record DiscoverySyncPayload(String selectorId, String pluginName, String selectorName,
                                   String namespaceId, List<UpstreamPayload> upstreamDataList) {

    /**
     * Project a full runtime Discovery item without mutating the source object or interpreting
     * plugin-specific {@code props}.
     *
     * @param data source Discovery data
     * @return compact gateway payload, or {@code null} when {@code data} is {@code null}
     */
    public static DiscoverySyncPayload from(final DiscoverySyncData data) {
        if (Objects.isNull(data)) {
            return null;
        }
        List<UpstreamPayload> upstreams = Objects.isNull(data.getUpstreamDataList()) ? null
                : Collections.unmodifiableList(data.getUpstreamDataList().stream()
                .map(UpstreamPayload::from)
                .collect(Collectors.toList()));
        return new DiscoverySyncPayload(data.getSelectorId(), data.getPluginName(), data.getSelectorName(),
                data.getNamespaceId(), upstreams);
    }

    /**
     * Project a Discovery deletion event, retaining only the identity fields needed to remove
     * selector upstreams and omitting {@code upstreamDataList}.
     *
     * @param data source Discovery data
     * @return compact deletion payload, or {@code null} when {@code data} is {@code null}
     */
    public static DiscoverySyncPayload forDelete(final DiscoverySyncData data) {
        if (Objects.isNull(data)) {
            return null;
        }
        return new DiscoverySyncPayload(data.getSelectorId(), data.getPluginName(), data.getSelectorName(),
                data.getNamespaceId(), null);
    }

    /**
     * Runtime fields understood by the built-in gateway handlers.
     *
     * @param dateCreated creation timestamp used for load-balancer warmup
     * @param protocol protocol prefix
     * @param url upstream address
     * @param status manual health status
     * @param weight load-balancing weight
     * @param props opaque plugin metadata
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record UpstreamPayload(@JsonFormat(pattern = DateUtils.DATE_FORMAT_DATETIME) Timestamp dateCreated,
                                  String protocol, String url, int status, int weight, String props) {

        private static UpstreamPayload from(final DiscoveryUpstreamData data) {
            if (Objects.isNull(data)) {
                return null;
            }
            Timestamp created = Objects.isNull(data.getDateCreated()) ? null : new Timestamp(data.getDateCreated().getTime());
            return new UpstreamPayload(created, data.getProtocol(),
                    data.getUrl(), data.getStatus(), data.getWeight(), data.getProps());
        }
    }
}
