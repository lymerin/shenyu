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
 */
public final class PublishedUpstream {

    private final String url;

    private final String protocol;

    private final int weight;

    private final String instanceId;

    private final boolean draining;

    private final boolean notReady;

    private PublishedUpstream(final String url, final String protocol, final int weight,
                              final String instanceId, final ExclusionState exclusion) {
        this.url = Objects.requireNonNullElse(url, "");
        this.protocol = Objects.requireNonNullElse(protocol, "");
        this.instanceId = StringUtils.trimToNull(instanceId);
        this.draining = exclusion == ExclusionState.DRAINING;
        this.notReady = exclusion == ExclusionState.NOT_READY;
        this.weight = exclusion == ExclusionState.NONE ? Math.max(0, weight) : 0;
    }

    /**
     * Create a normalized admitted upstream entry with non-null URL and protocol strings.
     *
     * @param url upstream address, may be null
     * @param protocol upstream protocol prefix, may be null
     * @param weight upstream load-balancing weight (negative values clamp to {@code 0})
     * @return normalized {@link PublishedUpstream}
     */
    public static PublishedUpstream of(final String url, final String protocol, final int weight) {
        return admitted(url, protocol, weight, null);
    }

    /**
     * Create a normalized admitted upstream entry eligible to receive new traffic.
     *
     * @param url upstream address, may be null
     * @param protocol upstream protocol prefix, may be null
     * @param weight upstream load-balancing weight (negative values clamp to {@code 0})
     * @param instanceId optional Pod UID, blank values are normalized to {@code null}
     * @return normalized admitted {@link PublishedUpstream}
     */
    public static PublishedUpstream admitted(final String url, final String protocol, final int weight,
                                             final String instanceId) {
        return new PublishedUpstream(url, protocol, weight, instanceId, ExclusionState.NONE);
    }

    /**
     * Create a normalized excluded upstream entry with weight {@code 0} and mutually exclusive
     * {@code draining}/{@code notReady} flags.
     *
     * @param url upstream address, may be null
     * @param protocol upstream protocol prefix, may be null
     * @param instanceId optional Pod UID, blank values are normalized to {@code null}
     * @param draining {@code true} for draining, {@code false} for not-ready
     * @return normalized excluded {@link PublishedUpstream}
     */
    public static PublishedUpstream excluded(final String url, final String protocol,
                                             final String instanceId, final boolean draining) {
        ExclusionState state = draining ? ExclusionState.DRAINING : ExclusionState.NOT_READY;
        return new PublishedUpstream(url, protocol, 0, instanceId, state);
    }

    /**
     * Compare optional Pod instance IDs, ordering non-null values before {@code null}
     * and lexicographically otherwise.
     *
     * @param left first instance ID, may be null
     * @param right second instance ID, may be null
     * @return negative, zero, or positive comparison result
     */
    public static int compareInstanceId(final String left, final String right) {
        if (Objects.equals(left, right)) {
            return 0;
        }
        if (Objects.isNull(left)) {
            return 1;
        }
        if (Objects.isNull(right)) {
            return -1;
        }
        return left.compareTo(right);
    }

    /**
     * Upstream address, such as {@code host:port} or {@code [ipv6]:port}.
     *
     * @return normalized non-null upstream address
     */
    public String url() {
        return url;
    }

    /**
     * Upstream protocol prefix, such as {@code http://} or {@code ws://}.
     *
     * @return normalized non-null protocol prefix
     */
    public String protocol() {
        return protocol;
    }

    /**
     * Upstream load-balancing weight ({@code 0} for excluded upstreams).
     *
     * @return non-negative weight
     */
    public int weight() {
        return weight;
    }

    /**
     * Optional Pod UID isolating health and breaker state across address reuse.
     *
     * @return trimmed Pod UID, or {@code null} when absent
     */
    public String instanceId() {
        return instanceId;
    }

    /**
     * Whether the endpoint is terminating and excluded from new selections.
     *
     * @return {@code true} when draining
     */
    public boolean draining() {
        return draining;
    }

    /**
     * Whether the endpoint is not ready and excluded from new selections.
     *
     * @return {@code true} when not ready
     */
    public boolean notReady() {
        return notReady;
    }

    /**
     * Whether this upstream may receive new traffic.
     *
     * @return {@code true} when neither draining nor not-ready
     */
    public boolean isAdmitted() {
        return !draining && !notReady;
    }

    @Override
    public boolean equals(final Object obj) {
        if (this == obj) {
            return true;
        }
        if (Objects.isNull(obj) || getClass() != obj.getClass()) {
            return false;
        }
        PublishedUpstream that = (PublishedUpstream) obj;
        if (weight != that.weight || draining != that.draining || notReady != that.notReady) {
            return false;
        }
        return url.equals(that.url) && protocol.equals(that.protocol)
                && Objects.equals(instanceId, that.instanceId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(url, protocol, weight, instanceId, draining, notReady);
    }

    @Override
    public String toString() {
        return "PublishedUpstream[url=" + url
                + ", protocol=" + protocol
                + ", weight=" + weight
                + ", instanceId=" + instanceId
                + ", draining=" + draining
                + ", notReady=" + notReady + "]";
    }

    private enum ExclusionState {
        NONE,
        DRAINING,
        NOT_READY
    }
}
