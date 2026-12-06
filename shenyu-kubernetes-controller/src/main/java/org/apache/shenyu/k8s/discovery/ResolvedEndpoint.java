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

import java.util.Comparator;
import java.util.Objects;

/**
 * Immutable normalized backend endpoint aggregated from Kubernetes EndpointSlices or Endpoints.
 *
 * @param normalizedAddress canonical IPv4 or RFC 5952 compressed IPv6 literal
 * @param addressFamily IPv4 or IPv6
 * @param port resolved container target port
 * @param portName optional EndpointSlice / Endpoints port name alias
 * @param protocol uppercase transport protocol (defaults to {@code TCP})
 * @param ready Kubernetes ready condition (defaults to {@code true} when absent)
 * @param serving Kubernetes serving condition (falls back to {@code ready} when absent)
 * @param terminating Kubernetes terminating condition (defaults to {@code false} when absent)
 * @param routable whether this endpoint may receive new traffic
 * @param targetUid optional {@code targetRef.uid} identifying the backing Pod incarnation
 */
public record ResolvedEndpoint(String normalizedAddress,
                               EndpointAddressFamily addressFamily,
                               int port,
                               String portName,
                               String protocol,
                               boolean ready,
                               boolean serving,
                               boolean terminating,
                               boolean routable,
                               String targetUid) implements Comparable<ResolvedEndpoint> {

    /**
     * Maximum accepted length for {@code targetRef.uid} / {@code instanceId}.
     */
    public static final int MAX_TARGET_UID_LENGTH = 128;

    private static final Comparator<ResolvedEndpoint> CANONICAL_ORDER = Comparator
            .comparing(ResolvedEndpoint::addressFamily)
            .thenComparing(ResolvedEndpoint::normalizedAddress)
            .thenComparingInt(ResolvedEndpoint::port)
            .thenComparing(ResolvedEndpoint::protocol)
            .thenComparing(endpoint -> Objects.requireNonNullElse(endpoint.portName(), ""));

    /**
     * Format as {@code host:port}, wrapping IPv6 literals in square brackets.
     *
     * @return authority string suitable for upstream URLs
     */
    public String authority() {
        if (addressFamily == EndpointAddressFamily.IPV6) {
            return "[" + normalizedAddress + "]:" + port;
        }
        return normalizedAddress + ":" + port;
    }

    /**
     * Return a copy of this endpoint bound to the given numeric port.
     *
     * @param resolvedPort positive container port
     * @return copy with the given port
     */
    public ResolvedEndpoint withPort(final int resolvedPort) {
        return new ResolvedEndpoint(normalizedAddress, addressFamily, resolvedPort, portName, protocol,
                ready, serving, terminating, routable, targetUid);
    }

    /**
     * Whether this endpoint is terminating while still serving in-flight requests.
     *
     * @return true when terminating and serving
     */
    public boolean isDraining() {
        return terminating && serving;
    }

    /**
     * Whether this endpoint is alive (not terminating) yet not eligible for new traffic.
     *
     * @return true when non-terminating and not routable
     */
    public boolean isNotReady() {
        return !terminating && !routable;
    }

    @Override
    public int compareTo(final ResolvedEndpoint other) {
        return CANONICAL_ORDER.compare(this, other);
    }

    /**
     * Validate and normalize an endpoint {@code targetRef.uid} used as {@code instanceId}.
     * Rejects blank, oversized, or delimiter/whitespace/non-ASCII strings by returning {@code null}.
     *
     * @param rawUid raw {@code targetRef.uid} value
     * @return sanitized identifier, or {@code null} when absent or invalid
     */
    public static String sanitizeTargetUid(final String rawUid) {
        if (Objects.isNull(rawUid)) {
            return null;
        }
        String trimmed = rawUid.trim();
        if (trimmed.isEmpty() || trimmed.length() > MAX_TARGET_UID_LENGTH) {
            return null;
        }
        for (int i = 0; i < trimmed.length(); i++) {
            if (!isAllowedTargetUidChar(trimmed.charAt(i))) {
                return null;
            }
        }
        return trimmed;
    }

    private static boolean isAllowedTargetUidChar(final char ch) {
        if ((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z')) {
            return true;
        }
        if (ch >= '0' && ch <= '9') {
            return true;
        }
        return ch == '.' || ch == '_' || ch == '-';
    }
}
