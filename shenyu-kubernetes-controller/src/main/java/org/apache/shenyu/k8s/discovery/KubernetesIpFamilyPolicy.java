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
 * Policy controlling which IP address families are published from dual-stack Kubernetes Services.
 */
public enum KubernetesIpFamilyPolicy {

    /**
     * Publish only the Service's primary IP address family ({@code Service.spec.ipFamilies[0]}, or
     * IPv4-first when Service metadata is unavailable), preserving legacy {@code core/v1 Endpoints}
     * one-endpoint-per-Pod semantics.
     */
    PRIMARY,

    /**
     * Publish all configured IP address families from {@code Service.spec.ipFamilies} (or both IPv4
     * and IPv6 when Service metadata is unavailable).
     */
    ALL;

    /**
     * Parse a configuration value (case-insensitive); {@code null} or blank defaults to {@link #PRIMARY}.
     *
     * @param raw raw property value
     * @return parsed IP family policy
     * @throws IllegalArgumentException when the value is unrecognized
     */
    public static KubernetesIpFamilyPolicy parse(final String raw) {
        if (Objects.isNull(raw) || raw.isBlank()) {
            return PRIMARY;
        }
        String normalized = raw.trim().toUpperCase(Locale.ROOT).replace("-", "").replace("_", "");
        return switch (normalized) {
            case "PRIMARY" -> PRIMARY;
            case "ALL" -> ALL;
            default -> throw new IllegalArgumentException(
                    "Invalid " + KubernetesDiscoverySupport.IP_FAMILY_POLICY_PROPERTY + " value '" + raw
                            + "'; expected one of PRIMARY, ALL");
        };
    }
}
