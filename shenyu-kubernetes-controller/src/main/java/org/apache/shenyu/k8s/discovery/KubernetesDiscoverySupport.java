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

    /** Configuration property controlling EndpointSlice dual-stack address family selection ({@code PRIMARY | ALL}). */
    public static final String IP_FAMILY_POLICY_PROPERTY = "shenyu.k8s.discovery.ip-family-policy";

    private static final Logger LOG = LoggerFactory.getLogger(KubernetesDiscoverySupport.class);

    private static final int PROBE_LIMIT = 1;

    private static final int DEFAULT_PROBE_MAX_ATTEMPTS = 4;

    private static final long DEFAULT_PROBE_INITIAL_BACKOFF_MILLIS = 250L;

    private static final long MAX_PROBE_BACKOFF_MILLIS = 2000L;

    private static final ProbeRetryPolicy DEFAULT_RETRY_POLICY = new ProbeRetryPolicy(
            DEFAULT_PROBE_MAX_ATTEMPTS, DEFAULT_PROBE_INITIAL_BACKOFF_MILLIS, Thread::sleep);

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
     *                               requested and the probe fails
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
        return resolveMode(configuredMode, probe, DEFAULT_RETRY_POLICY);
    }

    /**
     * Resolve the effective discovery mode using a supplied probe and retry policy.
     *
     * @param configuredMode configured mode (null treated as {@link KubernetesDiscoveryMode#AUTO})
     * @param probe probe invoking a lightweight EndpointSlice list call
     * @param retryPolicy retry policy applied to transient non-403/404 probe failures
     * @return effective concrete mode (never {@link KubernetesDiscoveryMode#AUTO})
     * @throws IllegalStateException when {@link KubernetesDiscoveryMode#ENDPOINTSLICE} is explicitly
     *                               requested and the probe fails
     */
    public static KubernetesDiscoveryMode resolveMode(final KubernetesDiscoveryMode configuredMode,
                                                      final EndpointSliceProbe probe,
                                                      final ProbeRetryPolicy retryPolicy) {
        Objects.requireNonNull(probe, "probe must not be null");
        Objects.requireNonNull(retryPolicy, "retryPolicy must not be null");
        KubernetesDiscoveryMode effective = Objects.isNull(configuredMode) ? KubernetesDiscoveryMode.AUTO : configuredMode;
        if (effective == KubernetesDiscoveryMode.ENDPOINTS) {
            LOG.info("Kubernetes backend discovery mode explicitly set to ENDPOINTS (legacy core/v1)");
            return KubernetesDiscoveryMode.ENDPOINTS;
        }
        return executeProbeWithRetry(effective, probe, retryPolicy);
    }

    private static KubernetesDiscoveryMode executeProbeWithRetry(final KubernetesDiscoveryMode effective,
                                                                 final EndpointSliceProbe probe,
                                                                 final ProbeRetryPolicy retryPolicy) {
        ApiException lastException = null;
        int attemptsMade = 0;
        long backoffMillis = retryPolicy.initialBackoffMillis();
        for (int attempt = 1; attempt <= retryPolicy.maxAttempts(); attempt++) {
            attemptsMade = attempt;
            try {
                probe.probe();
                LOG.info("Kubernetes backend discovery using discovery.k8s.io/v1 EndpointSlices (configured: {})", effective);
                return KubernetesDiscoveryMode.ENDPOINTSLICE;
            } catch (ApiException e) {
                if (isFallbackStatus(e.getCode())) {
                    return handleNonRetryableFailure(effective, e);
                }
                lastException = e;
                if (attempt < retryPolicy.maxAttempts() && !sleepBeforeRetry(retryPolicy, backoffMillis, attempt, e)) {
                    break;
                }
                backoffMillis = Math.min(MAX_PROBE_BACKOFF_MILLIS, backoffMillis * 2);
            }
        }
        return handleExhaustedTransientFailures(effective, attemptsMade, lastException);
    }

    private static KubernetesDiscoveryMode handleNonRetryableFailure(final KubernetesDiscoveryMode effective,
                                                                     final ApiException exception) {
        if (effective == KubernetesDiscoveryMode.ENDPOINTSLICE) {
            throw new IllegalStateException(
                    "Kubernetes EndpointSlice discovery is explicitly configured (shenyu.k8s.discovery.mode=ENDPOINTSLICE), "
                            + "but discovery.k8s.io/v1 endpointslices probe failed (HTTP " + exception.getCode()
                            + "). Verify Kubernetes >= 1.21 and RBAC get/list/watch on discovery.k8s.io/endpointslices.",
                    exception);
        }
        LOG.warn("Kubernetes discovery.k8s.io/v1 endpointslices probe failed (HTTP {}: {}); "
                        + "falling back to legacy core/v1 Endpoints. Grant RBAC get/list/watch on "
                        + "discovery.k8s.io/endpointslices to enable EndpointSlice discovery.",
                exception.getCode(), exception.getMessage());
        return KubernetesDiscoveryMode.ENDPOINTS;
    }

    private static boolean sleepBeforeRetry(final ProbeRetryPolicy retryPolicy,
                                            final long backoffMillis,
                                            final int attempt,
                                            final ApiException exception) {
        LOG.warn("Kubernetes discovery.k8s.io/v1 endpointslices probe attempt {}/{} failed transiently (HTTP {}: {}); "
                        + "retrying in {} ms",
                attempt, retryPolicy.maxAttempts(), exception.getCode(), exception.getMessage(), backoffMillis);
        if (backoffMillis <= 0L) {
            return true;
        }
        try {
            retryPolicy.sleeper().sleep(backoffMillis);
            return true;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static KubernetesDiscoveryMode handleExhaustedTransientFailures(final KubernetesDiscoveryMode effective,
                                                                          final int maxAttempts,
                                                                          final ApiException lastException) {
        int statusCode = Objects.nonNull(lastException) ? lastException.getCode() : 0;
        String message = Objects.nonNull(lastException) ? lastException.getMessage() : "unknown error";
        if (effective == KubernetesDiscoveryMode.ENDPOINTSLICE) {
            throw new IllegalStateException(
                    "Kubernetes EndpointSlice discovery is explicitly configured (shenyu.k8s.discovery.mode=ENDPOINTSLICE), "
                            + "but discovery.k8s.io/v1 endpointslices probe failed after " + maxAttempts
                            + " attempt(s) (HTTP " + statusCode + ").", lastException);
        }
        LOG.warn("Kubernetes discovery.k8s.io/v1 endpointslices probe failed after {} attempt(s) with transient error "
                        + "(HTTP {}: {}); falling back to legacy core/v1 Endpoints so startup is not blocked. "
                        + "Set shenyu.k8s.discovery.mode=ENDPOINTSLICE to fail fast.",
                maxAttempts, statusCode, message);
        return KubernetesDiscoveryMode.ENDPOINTS;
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

    /**
     * Sleep callback used between transient probe retries.
     */
    @FunctionalInterface
    public interface BackoffSleeper {

        /**
         * Pause for the given backoff interval.
         *
         * @param millis milliseconds to sleep
         * @throws InterruptedException if interrupted while waiting
         */
        void sleep(long millis) throws InterruptedException;
    }

    /**
     * Retry policy for transient startup probe failures.
     *
     * @param maxAttempts total probe attempts (>= 1)
     * @param initialBackoffMillis initial delay in milliseconds before retry (>= 0)
     * @param sleeper sleep callback between attempts
     */
    public record ProbeRetryPolicy(int maxAttempts, long initialBackoffMillis, BackoffSleeper sleeper) {

        /**
         * Validate retry policy bounds.
         */
        public ProbeRetryPolicy {
            if (maxAttempts < 1) {
                throw new IllegalArgumentException("maxAttempts must be >= 1");
            }
            if (initialBackoffMillis < 0) {
                throw new IllegalArgumentException("initialBackoffMillis must be >= 0");
            }
            Objects.requireNonNull(sleeper, "sleeper must not be null");
        }
    }
}
