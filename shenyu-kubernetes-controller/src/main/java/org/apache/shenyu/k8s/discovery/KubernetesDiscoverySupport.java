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

import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.openapi.apis.DiscoveryV1Api;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.HttpURLConnection;
import java.util.Objects;

/**
 * Startup capability probe for selecting between {@code discovery.k8s.io/v1} EndpointSlices
 * and legacy {@code core/v1} Endpoints.
 */
public final class KubernetesDiscoverySupport {

    /** Configuration property controlling backend discovery mode ({@code AUTO | ENDPOINTSLICE | ENDPOINTS}). */
    public static final String DISCOVERY_MODE_PROPERTY = "shenyu.k8s.discovery.mode";

    private static final Logger LOG = LoggerFactory.getLogger(KubernetesDiscoverySupport.class);

    private static final int PROBE_LIMIT = 1;

    private KubernetesDiscoverySupport() {
    }

    /**
     * Resolve the effective discovery mode ({@link KubernetesDiscoveryMode#ENDPOINTSLICE} or
     * {@link KubernetesDiscoveryMode#ENDPOINTS}) using the given {@link ApiClient}.
     *
     * @param apiClient Kubernetes API client
     * @param configuredMode configured mode (null treated as {@link KubernetesDiscoveryMode#AUTO})
     * @return effective concrete mode (never {@link KubernetesDiscoveryMode#AUTO})
     * @throws IllegalStateException when {@link KubernetesDiscoveryMode#ENDPOINTSLICE} is explicitly
     *                               requested and the probe fails, or when {@link KubernetesDiscoveryMode#AUTO}
     *                               encounters a transient non-403/404 API failure
     */
    public static KubernetesDiscoveryMode resolveMode(final ApiClient apiClient,
                                                      final KubernetesDiscoveryMode configuredMode) {
        return resolveMode(configuredMode, () -> probeEndpointSliceApi(apiClient));
    }

    /**
     * Resolve the effective discovery mode using a supplied EndpointSlice probe (facilitates unit testing).
     *
     * @param configuredMode configured mode (null treated as {@link KubernetesDiscoveryMode#AUTO})
     * @param probe probe invoking a lightweight EndpointSlice list call
     * @return effective concrete mode (never {@link KubernetesDiscoveryMode#AUTO})
     */
    public static KubernetesDiscoveryMode resolveMode(final KubernetesDiscoveryMode configuredMode,
                                                      final EndpointSliceProbe probe) {
        KubernetesDiscoveryMode effective = Objects.isNull(configuredMode) ? KubernetesDiscoveryMode.AUTO : configuredMode;
        if (effective == KubernetesDiscoveryMode.ENDPOINTS) {
            LOG.info("Kubernetes backend discovery mode explicitly set to ENDPOINTS (legacy core/v1)");
            return KubernetesDiscoveryMode.ENDPOINTS;
        }
        try {
            probe.probe();
            LOG.info("Kubernetes backend discovery using discovery.k8s.io/v1 EndpointSlices (configured: {})", effective);
            return KubernetesDiscoveryMode.ENDPOINTSLICE;
        } catch (ApiException e) {
            if (effective == KubernetesDiscoveryMode.ENDPOINTSLICE) {
                throw new IllegalStateException(
                        "Kubernetes EndpointSlice discovery is explicitly configured (shenyu.k8s.discovery.mode=ENDPOINTSLICE), "
                                + "but discovery.k8s.io/v1 endpointslices probe failed (HTTP " + e.getCode()
                                + "). Verify Kubernetes >= 1.21 and RBAC get/list/watch on discovery.k8s.io/endpointslices.", e);
            }
            if (isFallbackStatus(e.getCode())) {
                LOG.warn("Kubernetes discovery.k8s.io/v1 endpointslices probe failed (HTTP {}: {}); "
                                + "falling back to legacy core/v1 Endpoints. Grant RBAC get/list/watch on "
                                + "discovery.k8s.io/endpointslices to enable EndpointSlice discovery.",
                        e.getCode(), e.getMessage());
                return KubernetesDiscoveryMode.ENDPOINTS;
            }
            throw new IllegalStateException(
                    "Kubernetes discovery.k8s.io/v1 endpointslices probe failed with transient error (HTTP "
                            + e.getCode() + "); refusing to fall back to legacy core/v1 Endpoints.", e);
        }
    }

    private static boolean isFallbackStatus(final int statusCode) {
        return statusCode == HttpURLConnection.HTTP_FORBIDDEN || statusCode == HttpURLConnection.HTTP_NOT_FOUND;
    }

    private static void probeEndpointSliceApi(final ApiClient apiClient) throws ApiException {
        Objects.requireNonNull(apiClient, "apiClient must not be null");
        new DiscoveryV1Api(apiClient).listEndpointSliceForAllNamespaces(
                null, null, null, null, PROBE_LIMIT, null, null, null, null, null, null);
    }

    /**
     * Lightweight probe abstraction for verifying EndpointSlice API availability and RBAC.
     */
    @FunctionalInterface
    public interface EndpointSliceProbe {

        /**
         * Execute the probe.
         *
         * @throws ApiException when EndpointSlice listing is unavailable or unauthorized
         */
        void probe() throws ApiException;
    }
}
