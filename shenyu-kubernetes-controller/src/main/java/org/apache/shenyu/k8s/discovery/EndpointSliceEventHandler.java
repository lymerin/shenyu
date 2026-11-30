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

import io.kubernetes.client.informer.ResourceEventHandler;
import io.kubernetes.client.openapi.models.V1EndpointSlice;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.BiConsumer;

/**
 * {@link ResourceEventHandler} for {@link V1EndpointSlice} that tracks {@code slice -> Service}
 * ownership so label or owner reassignments notify both the previous and new Services,
 * preventing orphaned ghost endpoints.
 */
public final class EndpointSliceEventHandler implements ResourceEventHandler<V1EndpointSlice> {

    private final ConcurrentMap<String, ServiceRef> sliceOwnership = new ConcurrentHashMap<>();

    private final BiConsumer<String, String> serviceChangeSink;

    /**
     * Create a handler that forwards affected {@code (namespace, serviceName)} pairs to {@code serviceChangeSink}.
     *
     * @param serviceChangeSink callback invoked with {@code (namespace, serviceName)} on slice changes
     */
    public EndpointSliceEventHandler(final BiConsumer<String, String> serviceChangeSink) {
        this.serviceChangeSink = Objects.requireNonNull(serviceChangeSink, "serviceChangeSink must not be null");
    }

    @Override
    public void onAdd(final V1EndpointSlice slice) {
        String sliceKey = sliceKey(slice);
        ServiceRef serviceRef = extractServiceRef(slice);
        if (Objects.nonNull(sliceKey) && Objects.nonNull(serviceRef)) {
            ServiceRef previous = sliceOwnership.put(sliceKey, serviceRef);
            if (Objects.nonNull(previous) && !previous.equals(serviceRef)) {
                notifyService(previous);
            }
        }
        notifyService(serviceRef);
    }

    @Override
    public void onUpdate(final V1EndpointSlice oldSlice, final V1EndpointSlice newSlice) {
        String sliceKey = sliceKey(Objects.nonNull(newSlice) ? newSlice : oldSlice);
        ServiceRef newRef = extractServiceRef(newSlice);
        ServiceRef trackedPrev = Objects.nonNull(sliceKey)
                ? (Objects.nonNull(newRef) ? sliceOwnership.put(sliceKey, newRef) : sliceOwnership.remove(sliceKey))
                : null;
        ServiceRef oldRef = Objects.nonNull(trackedPrev) ? trackedPrev : extractServiceRef(oldSlice);
        if (Objects.nonNull(oldRef) && !oldRef.equals(newRef)) {
            notifyService(oldRef);
        }
        notifyService(newRef);
    }

    @Override
    public void onDelete(final V1EndpointSlice slice, final boolean deletedFinalStateUnknown) {
        String sliceKey = sliceKey(slice);
        ServiceRef removed = Objects.nonNull(sliceKey) ? sliceOwnership.remove(sliceKey) : null;
        ServiceRef labelRef = extractServiceRef(slice);
        if (Objects.nonNull(removed)) {
            notifyService(removed);
        }
        if (Objects.nonNull(labelRef) && !labelRef.equals(removed)) {
            notifyService(labelRef);
        }
    }

    private void notifyService(final ServiceRef ref) {
        if (Objects.nonNull(ref)) {
            serviceChangeSink.accept(ref.namespace(), ref.serviceName());
        }
    }

    private static String sliceKey(final V1EndpointSlice slice) {
        if (Objects.isNull(slice) || Objects.isNull(slice.getMetadata())) {
            return null;
        }
        V1ObjectMeta metadata = slice.getMetadata();
        return EndpointSliceDiscovery.serviceKey(metadata.getNamespace(), metadata.getName());
    }

    private static ServiceRef extractServiceRef(final V1EndpointSlice slice) {
        if (Objects.isNull(slice) || Objects.isNull(slice.getMetadata())) {
            return null;
        }
        V1ObjectMeta metadata = slice.getMetadata();
        Map<String, String> labels = metadata.getLabels();
        if (Objects.isNull(labels)) {
            return null;
        }
        String namespace = StringUtils.trimToNull(metadata.getNamespace());
        String serviceName = StringUtils.trimToNull(labels.get(EndpointSliceAggregator.SERVICE_NAME_LABEL));
        if (Objects.isNull(namespace) || Objects.isNull(serviceName)) {
            return null;
        }
        return new ServiceRef(namespace, serviceName);
    }

    private record ServiceRef(String namespace, String serviceName) {
    }
}
