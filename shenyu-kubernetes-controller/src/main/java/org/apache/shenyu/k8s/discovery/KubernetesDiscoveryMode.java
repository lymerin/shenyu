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

import java.util.Locale;
import java.util.Objects;

/**
 * Backend service discovery mode for the Kubernetes controller.
 */
public enum KubernetesDiscoveryMode {

    /**
     * Probe {@code discovery.k8s.io/v1} {@code endpointslices} at startup and fall back to
     * legacy {@code core/v1} {@code endpoints} with a warning if unavailable or unauthorized.
     */
    AUTO,

    /**
     * Require {@code discovery.k8s.io/v1} {@code endpointslices}; fail fast at startup if
     * unavailable or unauthorized.
     */
    ENDPOINTSLICE,

    /**
     * Use legacy {@code core/v1} {@code endpoints} directly without probing EndpointSlices.
     */
    ENDPOINTS;

    /**
     * Parse a configuration value (case-insensitive); blanks default to {@link #AUTO}.
     *
     * @param raw raw property value
     * @return parsed discovery mode
     * @throws IllegalArgumentException when the value is unrecognized
     */
    public static KubernetesDiscoveryMode parse(final String raw) {
        if (Objects.isNull(raw) || raw.isBlank()) {
            return AUTO;
        }
        String normalized = raw.trim().toUpperCase(Locale.ROOT).replace("-", "").replace("_", "");
        return switch (normalized) {
            case "AUTO" -> AUTO;
            case "ENDPOINTSLICE" -> ENDPOINTSLICE;
            case "ENDPOINTS" -> ENDPOINTS;
            default -> throw new IllegalArgumentException(
                    "Invalid shenyu.k8s.discovery.mode value '" + raw
                            + "'; expected one of AUTO, ENDPOINTSLICE, ENDPOINTS");
        };
    }
}
