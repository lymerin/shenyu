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

/**
 * Resolved endpoint emitted by {@link ServiceEndpointDiscovery} independently of Gateway API or Ingress semantics.
 *
 * @param address IP address string (unbracketed for IPv6)
 * @param port resolved TCP port number
 * @param instanceId Pod UID from {@code targetRef} when {@code kind} is {@code Pod}, otherwise {@code null}
 * @param state admission state derived from endpoint conditions
 */
public record ServiceEndpoint(String address, int port, String instanceId, EndpointState state) {

    /**
     * Format this endpoint as a {@code host:port} authority, bracketing IPv6 literals.
     *
     * @return formatted authority string
     */
    public String toAuthority() {
        if (address.indexOf(':') >= 0 && !address.startsWith("[")) {
            return "[" + address + "]:" + port;
        }
        return address + ":" + port;
    }
}
