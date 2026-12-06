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

import io.kubernetes.client.informer.SharedIndexInformer;
import io.kubernetes.client.openapi.models.V1EndpointSlice;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1Service;
import org.apache.commons.lang3.StringUtils;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * {@link ServiceEndpointDiscovery} backed by a {@code discovery.k8s.io/v1} {@link V1EndpointSlice}
 * {@link SharedIndexInformer} indexed by {@code namespace/serviceName}.
 */
public final class EndpointSliceDiscovery implements ServiceEndpointDiscovery {

    public static final String SERVICE_NAME_INDEX = "serviceName";

    private final SharedIndexInformer<V1EndpointSlice> sliceInformer;

    private final KubernetesIpFamilyPolicy ipFamilyPolicy;

    /**
     * Create an EndpointSlice discovery view using {@link KubernetesIpFamilyPolicy#PRIMARY} and
     * register the {@code serviceName} secondary index on the supplied informer (must be called
     * before the informer starts).
     *
     * @param sliceInformer EndpointSlice shared index informer
     */
    public EndpointSliceDiscovery(final SharedIndexInformer<V1EndpointSlice> sliceInformer) {
        this(sliceInformer, KubernetesIpFamilyPolicy.PRIMARY);
    }

    /**
     * Create an EndpointSlice discovery view with an explicit IP family policy and register the
     * {@code serviceName} secondary index on the supplied informer (must be called before the informer starts).
     *
     * @param sliceInformer EndpointSlice shared index informer
     * @param ipFamilyPolicy dual-stack IP family selection policy (null defaults to {@link KubernetesIpFamilyPolicy#PRIMARY})
     */
    public EndpointSliceDiscovery(final SharedIndexInformer<V1EndpointSlice> sliceInformer,
                                  final KubernetesIpFamilyPolicy ipFamilyPolicy) {
        this.sliceInformer = Objects.requireNonNull(sliceInformer, "sliceInformer must not be null");
        this.ipFamilyPolicy = Objects.nonNull(ipFamilyPolicy) ? ipFamilyPolicy : KubernetesIpFamilyPolicy.PRIMARY;
        if (!sliceInformer.getIndexer().getIndexers().containsKey(SERVICE_NAME_INDEX)) {
            this.sliceInformer.addIndexers(Map.of(SERVICE_NAME_INDEX, EndpointSliceDiscovery::indexServiceKey));
        }
    }

    /**
     * Get the configured IP family policy.
     *
     * @return IP family policy
     */
    public KubernetesIpFamilyPolicy getIpFamilyPolicy() {
        return ipFamilyPolicy;
    }

    /**
     * Extract the secondary index key ({@code namespace/serviceName}) for an EndpointSlice.
     *
     * @param slice EndpointSlice resource
     * @return single-element index key list, or empty when namespace or service-name label is absent
     */
    public static List<String> indexServiceKey(final V1EndpointSlice slice) {
        String key = extractServiceKey(slice);
        return Objects.isNull(key) ? Collections.emptyList() : Collections.singletonList(key);
    }

    /**
     * Format the canonical {@code namespace/serviceName} lookup key.
     *
     * @param namespace service namespace
     * @param serviceName service name
     * @return composite key, or {@code null} when either component is blank
     */
    public static String serviceKey(final String namespace, final String serviceName) {
        if (StringUtils.isBlank(namespace) || StringUtils.isBlank(serviceName)) {
            return null;
        }
        return namespace + "/" + serviceName;
    }

    static String extractServiceKey(final V1EndpointSlice slice) {
        if (Objects.isNull(slice) || Objects.isNull(slice.getMetadata())) {
            return null;
        }
        V1ObjectMeta metadata = slice.getMetadata();
        Map<String, String> labels = metadata.getLabels();
        if (Objects.isNull(labels)) {
            return null;
        }
        return serviceKey(metadata.getNamespace(), labels.get(EndpointSliceAggregator.SERVICE_NAME_LABEL));
    }

    @Override
    public ServiceEndpointSnapshot resolve(final String namespace,
                                           final String serviceName,
                                           final V1Service service) {
        boolean synced = hasSynced();
        String key = serviceKey(namespace, serviceName);
        if (Objects.isNull(key)) {
            return new ServiceEndpointSnapshot(namespace, serviceName, synced, List.of());
        }
        List<V1EndpointSlice> slices = sliceInformer.getIndexer().byIndex(SERVICE_NAME_INDEX, key);
        return EndpointSliceAggregator.aggregate(namespace, serviceName, slices, service,
                new EndpointSliceAggregator.AggregationOptions(synced, ipFamilyPolicy));
    }

    @Override
    public boolean hasSynced() {
        return sliceInformer.hasSynced();
    }
}
