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

package org.apache.shenyu.k8s.discovery;

import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.utils.GsonUtils;

import java.sql.Timestamp;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Converts {@link ResolvedEndpoint} entries into {@link DiscoveryUpstreamData} payloads
 * carrying {@code #8042} draining/notReady admission flags and {@code instanceId} identity.
 */
public final class DiscoveryUpstreamConverter {

    private static final String PROP_WARMUP = "warmup";

    private static final String PROP_UPSTREAM_HOST = "upstreamHost";

    private static final String PROP_DRAINING = "draining";

    private static final String PROP_NOT_READY = "notReady";

    private static final String PROP_INSTANCE_ID = "instanceId";

    private static final String ZERO_STR = "0";

    private static final String TRUE_STR = "true";

    private DiscoveryUpstreamConverter() {
    }

    /**
     * Whether any endpoint carries lifecycle or Pod incarnation metadata that cannot be
     * represented in a plain {@code SelectorData.handle} JSON payload.
     *
     * @param endpoints resolved endpoints
     * @return true when draining, not-ready, or targetUid metadata is present
     */
    public static boolean hasLifecycleMetadata(final List<ResolvedEndpoint> endpoints) {
        if (Objects.isNull(endpoints) || endpoints.isEmpty()) {
            return false;
        }
        return endpoints.stream().anyMatch(endpoint ->
                !endpoint.routable() || Objects.nonNull(ResolvedEndpoint.sanitizeTargetUid(endpoint.targetUid())));
    }

    /**
     * Convert a resolved Kubernetes endpoint into a {@link DiscoveryUpstreamData} entry.
     *
     * @param endpoint resolved endpoint
     * @param protocol upstream protocol prefix (e.g. {@code http://}, {@code ws://})
     * @param weight upstream weight
     * @return discovery upstream data carrying readiness, draining, and instance identity props
     */
    public static DiscoveryUpstreamData toDiscoveryUpstream(final ResolvedEndpoint endpoint,
                                                            final String protocol,
                                                            final int weight) {
        DiscoveryUpstreamData data = new DiscoveryUpstreamData();
        data.setUrl(endpoint.authority());
        data.setProtocol(protocol);
        data.setWeight(weight);
        data.setStatus(0);
        Map<String, String> props = new LinkedHashMap<>();
        props.put(PROP_WARMUP, ZERO_STR);
        props.put(PROP_UPSTREAM_HOST, "");
        if (endpoint.isDraining()) {
            props.put(PROP_DRAINING, TRUE_STR);
        } else if (!endpoint.routable()) {
            // Covers both !ready/!terminating and terminating/!serving so non-routable endpoints never admit new traffic.
            props.put(PROP_NOT_READY, TRUE_STR);
        }
        String sanitizedUid = ResolvedEndpoint.sanitizeTargetUid(endpoint.targetUid());
        if (Objects.nonNull(sanitizedUid)) {
            props.put(PROP_INSTANCE_ID, sanitizedUid);
        }
        data.setProps(GsonUtils.getInstance().toJson(props));
        Timestamp epoch = new Timestamp(0L);
        data.setDateCreated(epoch);
        data.setDateUpdated(epoch);
        return data;
    }

    /**
     * Build a synthetic routable discovery upstream entry (e.g. Gateway API fail-target loopback).
     *
     * @param url authority URL
     * @param protocol upstream protocol prefix
     * @param weight upstream weight
     * @return discovery upstream data
     */
    public static DiscoveryUpstreamData syntheticUpstream(final String url,
                                                          final String protocol,
                                                          final int weight) {
        DiscoveryUpstreamData data = new DiscoveryUpstreamData();
        data.setUrl(url);
        data.setProtocol(protocol);
        data.setWeight(weight);
        data.setStatus(0);
        Map<String, String> props = new LinkedHashMap<>();
        props.put(PROP_WARMUP, ZERO_STR);
        props.put(PROP_UPSTREAM_HOST, "");
        data.setProps(GsonUtils.getInstance().toJson(props));
        Timestamp epoch = new Timestamp(0L);
        data.setDateCreated(epoch);
        data.setDateUpdated(epoch);
        return data;
    }
}
