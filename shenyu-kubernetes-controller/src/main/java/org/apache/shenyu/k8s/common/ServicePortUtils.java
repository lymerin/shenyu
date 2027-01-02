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
 * Shared Kubernetes Service and Endpoint port helpers usable by both Gateway API and Ingress paths.
 */
public final class ServicePortUtils {

    private static final String TCP_PROTOCOL = "TCP";

    private ServicePortUtils() {
    }

    /**
     * Check whether a Service or endpoint port protocol is TCP (treating {@code null} as TCP).
     *
     * @param protocol Kubernetes port protocol, may be null
     * @return {@code true} when {@code protocol} is null or {@code TCP} (case-insensitive)
     */
    public static boolean isTcpProtocol(final String protocol) {
        return Objects.isNull(protocol) || TCP_PROTOCOL.equalsIgnoreCase(protocol);
    }

    /**
     * Normalize an optional Service or endpoint port name by trimming and collapsing blank values to {@code ""}.
     *
     * @param portName Kubernetes port name, may be null
     * @return trimmed port name, or empty string when null or blank
     */
    public static String normalizePortName(final String portName) {
        return StringUtils.isBlank(portName) ? "" : portName.trim();
    }
}
