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

import org.apache.shenyu.common.dto.DiscoveryUpstreamData;
import org.apache.shenyu.common.dto.MetaData;
import org.apache.shenyu.common.dto.RuleData;
import org.apache.shenyu.common.dto.SelectorData;

import java.util.List;

public class IngressConfiguration {

    private final SelectorData selectorData;

    private final List<RuleData> ruleDataList;

    private final List<MetaData> metaDataList;

    private final List<DiscoveryUpstreamData> discoveryUpstreams;

    private final String backendServiceName;

    /**
     * constructor.
     * @param selectorData selectorData
     * @param ruleDataList ruleData
     * @param metaDataList metaData
     */
    public IngressConfiguration(final SelectorData selectorData, final List<RuleData> ruleDataList, final List<MetaData> metaDataList) {
        this(selectorData, ruleDataList, metaDataList, null, null);
    }

    /**
     * Constructor carrying explicit discovery upstream entries (including readiness, draining, and instance identity).
     *
     * @param selectorData selectorData
     * @param ruleDataList ruleData
     * @param metaDataList metaData
     * @param discoveryUpstreams optional explicit discovery upstream entries
     */
    public IngressConfiguration(final SelectorData selectorData,
                                final List<RuleData> ruleDataList,
                                final List<MetaData> metaDataList,
                                final List<DiscoveryUpstreamData> discoveryUpstreams) {
        this(selectorData, ruleDataList, metaDataList, discoveryUpstreams, null);
    }

    /**
     * Constructor carrying explicit discovery upstream entries and the owning backend Service name.
     *
     * @param selectorData selectorData
     * @param ruleDataList ruleData
     * @param metaDataList metaData
     * @param discoveryUpstreams optional explicit discovery upstream entries
     * @param backendServiceName backend Kubernetes Service name owning this selector, or {@code null}
     */
    public IngressConfiguration(final SelectorData selectorData,
                                final List<RuleData> ruleDataList,
                                final List<MetaData> metaDataList,
                                final List<DiscoveryUpstreamData> discoveryUpstreams,
                                final String backendServiceName) {
        this.selectorData = selectorData;
        this.ruleDataList = ruleDataList;
        this.metaDataList = metaDataList;
        this.discoveryUpstreams = discoveryUpstreams;
        this.backendServiceName = backendServiceName;
    }

    /**
     * get selectorData.
     * @return selectorData
     */
    public SelectorData getSelectorData() {
        return selectorData;
    }

    /**
     * get RuleDataList.
     * @return ruleDataList
     */
    public List<RuleData> getRuleDataList() {
        return ruleDataList;
    }

    /**
     * get metaDataList.
     * @return metaDataList
     */
    public List<MetaData> getMetaDataList() {
        return metaDataList;
    }

    /**
     * Get explicit discovery upstreams carrying lifecycle metadata, or {@code null} when derived from selector handle.
     *
     * @return discovery upstreams, or {@code null}
     */
    public List<DiscoveryUpstreamData> getDiscoveryUpstreams() {
        return discoveryUpstreams;
    }

    /**
     * Get the backend Kubernetes Service name associated with this selector configuration, or {@code null}.
     *
     * @return backend Service name, or {@code null}
     */
    public String getBackendServiceName() {
        return backendServiceName;
    }
}
