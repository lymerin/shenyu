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

package org.apache.shenyu.k8s.reconciler;

import io.kubernetes.client.extended.controller.reconciler.Request;
import io.kubernetes.client.extended.workqueue.RateLimitingQueue;
import io.kubernetes.client.informer.ResourceEventHandler;
import io.kubernetes.client.informer.SharedIndexInformer;
import io.kubernetes.client.openapi.models.V1EndpointSlice;
import io.kubernetes.client.util.generic.dynamic.DynamicKubernetesObject;
import org.apache.shenyu.k8s.discovery.EndpointSliceEventHandler;

/**
 * Bridges {@code discovery.k8s.io/v1} {@link V1EndpointSlice} events to HTTPRoute reconciliation.
 * Delegates slice-to-Service ownership tracking to {@link EndpointSliceEventHandler} so label
 * reassignments and deletions enqueue all affected routes.
 */
public final class HttpRouteEndpointSliceHandler extends HttpRouteBackendHandler
        implements ResourceEventHandler<V1EndpointSlice> {

    private final EndpointSliceEventHandler delegate;

    /**
     * Create an EndpointSlice event handler for HTTPRoute reconciliation.
     *
     * @param httpRouteInformer HTTPRoute informer indexed by backend Service
     * @param httpRouteWorkQueue HTTPRoute work queue
     */
    public HttpRouteEndpointSliceHandler(final SharedIndexInformer<DynamicKubernetesObject> httpRouteInformer,
                                         final RateLimitingQueue<Request> httpRouteWorkQueue) {
        super(httpRouteInformer, httpRouteWorkQueue);
        this.delegate = new EndpointSliceEventHandler(this::enqueueAffectedRoutes);
    }

    @Override
    public void onAdd(final V1EndpointSlice slice) {
        delegate.onAdd(slice);
    }

    @Override
    public void onUpdate(final V1EndpointSlice oldSlice, final V1EndpointSlice newSlice) {
        delegate.onUpdate(oldSlice, newSlice);
    }

    @Override
    public void onDelete(final V1EndpointSlice slice, final boolean unknownState) {
        delegate.onDelete(slice, unknownState);
    }
}
