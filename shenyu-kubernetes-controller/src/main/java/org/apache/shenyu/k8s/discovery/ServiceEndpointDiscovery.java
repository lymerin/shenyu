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

import io.kubernetes.client.openapi.models.V1Service;

/**
 * Unified read abstraction for Kubernetes Service backend endpoints, decoupling
 * Ingress and Gateway API parsers/reconcilers from raw {@code V1Endpoints} or {@code V1EndpointSlice} models.
 */
public interface ServiceEndpointDiscovery {

    /**
     * Resolve the current canonical endpoint snapshot for a Service from the local informer store.
     *
     * @param namespace service namespace
     * @param serviceName service name
     * @param service optional Service object providing port mappings, {@code ipFamilies},
     *                {@code publishNotReadyAddresses}, and Service UID
     * @return immutable aggregated snapshot, never {@code null}
     */
    ServiceEndpointSnapshot resolve(String namespace, String serviceName, V1Service service);

    /**
     * Whether the underlying discovery informer cache has completed its initial LIST sync.
     *
     * @return true when synced
     */
    boolean hasSynced();
}
