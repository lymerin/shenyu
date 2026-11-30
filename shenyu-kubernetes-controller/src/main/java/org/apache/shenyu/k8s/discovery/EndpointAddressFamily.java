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

import com.google.common.net.InetAddresses;
import org.apache.commons.lang3.StringUtils;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.util.Objects;

/**
 * IP address family supported by Kubernetes EndpointSlice discovery.
 */
public enum EndpointAddressFamily {

    /**
     * IPv4 address family.
     */
    IPV4("IPv4"),

    /**
     * IPv6 address family.
     */
    IPV6("IPv6");

    private final String kubernetesValue;

    EndpointAddressFamily(final String kubernetesValue) {
        this.kubernetesValue = kubernetesValue;
    }

    /**
     * Get the Kubernetes API value ({@code IPv4} or {@code IPv6}).
     *
     * @return Kubernetes addressType / ipFamily value
     */
    public String kubernetesValue() {
        return kubernetesValue;
    }

    /**
     * Map a Kubernetes {@code addressType} or {@code ipFamily} value to an {@link EndpointAddressFamily}.
     * Unsupported values such as {@code FQDN} return {@code null}.
     *
     * @param value Kubernetes addressType or ipFamily string
     * @return matching address family, or {@code null} when unsupported
     */
    public static EndpointAddressFamily fromKubernetesValue(final String value) {
        if (StringUtils.isBlank(value)) {
            return null;
        }
        String trimmed = value.trim();
        if (IPV4.kubernetesValue.equalsIgnoreCase(trimmed)) {
            return IPV4;
        }
        if (IPV6.kubernetesValue.equalsIgnoreCase(trimmed)) {
            return IPV6;
        }
        return null;
    }

    /**
     * Parse and normalize an IP literal without performing DNS lookups.
     * IPv6 literals are returned in RFC 5952 compressed form.
     *
     * @param rawAddress raw address string from Kubernetes
     * @param expectedFamily expected family, or {@code null} to accept either IPv4 or IPv6
     * @return canonical IP string, or {@code null} when invalid or mismatched with {@code expectedFamily}
     */
    public static String normalizeAddress(final String rawAddress, final EndpointAddressFamily expectedFamily) {
        if (StringUtils.isBlank(rawAddress)) {
            return null;
        }
        String candidate = stripBrackets(rawAddress.trim());
        if (!InetAddresses.isInetAddress(candidate)) {
            return null;
        }
        InetAddress parsed = InetAddresses.forString(candidate);
        EndpointAddressFamily actualFamily = detectFamily(parsed);
        if (Objects.isNull(actualFamily)) {
            return null;
        }
        if (Objects.nonNull(expectedFamily) && actualFamily != expectedFamily) {
            return null;
        }
        return InetAddresses.toAddrString(parsed);
    }

    /**
     * Detect the address family of an IP literal without performing DNS lookups.
     *
     * @param rawAddress raw address string
     * @return detected family, or {@code null} when not a valid IPv4/IPv6 literal
     */
    public static EndpointAddressFamily detectFamily(final String rawAddress) {
        if (StringUtils.isBlank(rawAddress)) {
            return null;
        }
        String candidate = stripBrackets(rawAddress.trim());
        if (!InetAddresses.isInetAddress(candidate)) {
            return null;
        }
        return detectFamily(InetAddresses.forString(candidate));
    }

    private static EndpointAddressFamily detectFamily(final InetAddress address) {
        if (address instanceof Inet4Address) {
            return IPV4;
        }
        if (address instanceof Inet6Address) {
            return IPV6;
        }
        return null;
    }

    private static String stripBrackets(final String value) {
        if (value.startsWith("[") && value.endsWith("]") && value.length() > 2) {
            return value.substring(1, value.length() - 1);
        }
        return value;
    }
}
