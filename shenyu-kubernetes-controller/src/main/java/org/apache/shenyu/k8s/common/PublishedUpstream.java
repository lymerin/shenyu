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

package org.apache.shenyu.k8s.common;

import org.apache.commons.lang3.StringUtils;

import java.util.Objects;

/**
 * Immutable structured upstream entry published separately from {@code SelectorData.handle}.
 *
 * <p>Only {@code DivideUpstreamDataHandler} and {@code WebSocketUpstreamDataHandler} currently
 * recognize {@code draining} and {@code notReady}; {@code GrpcDiscoveryUpstreamDataHandler}
 * ignores them and treats entries as normal upstreams.</p>
 *
 * @param url upstream address, such as {@code host:port} or {@code [ipv6]:port}
 * @param protocol upstream protocol prefix, such as {@code http://} or {@code ws://}
 * @param weight upstream load-balancing weight
 * @param instanceId optional Pod UID isolating health and breaker state across address reuse
 * @param draining whether the endpoint is terminating and excluded from new selections
 * @param notReady whether the endpoint is not ready and excluded from new selections
 */
public record PublishedUpstream(String url, String protocol, int weight,
                                String instanceId, boolean draining, boolean notReady) {

    /**
     * Create a normalized admitted upstream entry with non-null URL and protocol strings.
     *
     * @param url upstream address, may be null
     * @param protocol upstream protocol prefix, may be null
     * @param weight upstream load-balancing weight
     * @return normalized {@link PublishedUpstream}
     */
    public static PublishedUpstream of(final String url, final String protocol, final int weight) {
        return of(url, protocol, weight, null, false, false);
    }

    /**
     * Create a normalized upstream entry carrying optional lifecycle identity and admission flags.
     *
     * @param url upstream address, may be null
     * @param protocol upstream protocol prefix, may be null
     * @param weight upstream load-balancing weight
     * @param instanceId optional Pod UID, blank values are normalized to {@code null}
     * @param draining whether the endpoint is draining
     * @param notReady whether the endpoint is not ready
     * @return normalized {@link PublishedUpstream}
     */
    public static PublishedUpstream of(final String url, final String protocol, final int weight,
                                       final String instanceId, final boolean draining, final boolean notReady) {
        return new PublishedUpstream(
                Objects.requireNonNullElse(url, ""),
                Objects.requireNonNullElse(protocol, ""),
                weight,
                StringUtils.trimToNull(instanceId),
                draining,
                notReady);
    }

    /**
     * Whether this upstream may receive new traffic.
     *
     * @return {@code true} when neither draining nor not-ready
     */
    public boolean isAdmitted() {
        return !draining && !notReady;
    }
}
