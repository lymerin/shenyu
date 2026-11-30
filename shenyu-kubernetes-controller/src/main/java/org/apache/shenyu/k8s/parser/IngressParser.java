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

package org.apache.shenyu.k8s.parser;

import io.kubernetes.client.informer.SharedIndexInformer;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.apis.CoreV1Api;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1HTTPIngressPath;
import io.kubernetes.client.openapi.models.V1Ingress;
import io.kubernetes.client.openapi.models.V1IngressRule;
import io.kubernetes.client.openapi.models.V1Service;
import org.apache.commons.collections4.MapUtils;
import org.apache.shenyu.k8s.common.IngressConstants;
import org.apache.shenyu.k8s.common.ShenyuMemoryConfig;
import org.apache.shenyu.k8s.discovery.LegacyEndpointsDiscovery;
import org.apache.shenyu.k8s.discovery.ServiceEndpointDiscovery;
import org.apache.shenyu.k8s.discovery.ServiceEndpointLegacyLister;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Parser of Ingress.
 */
public class IngressParser implements K8sResourceListParser<V1Ingress> {

    private static final Logger LOG = LoggerFactory.getLogger(IngressParser.class);

    private final Lister<V1Service> serviceLister;

    private final Lister<V1Endpoints> endpointsLister;

    private final ServiceEndpointDiscovery endpointDiscovery;

    private final List<IngressPluginDefinition> pluginDefinitions;

    /**
     * IngressParser Constructor.
     *
     * @param serviceInformer   serviceInformer
     * @param endpointsInformer endpointsInformer
     */
    public IngressParser(final SharedIndexInformer<V1Service> serviceInformer, final SharedIndexInformer<V1Endpoints> endpointsInformer) {
        this(serviceInformer, endpointsInformer, Collections.emptyList());
    }

    /**
     * IngressParser Constructor.
     *
     * @param serviceInformer   serviceInformer
     * @param endpointsInformer endpointsInformer
     * @param pluginDefinitions external plugin definitions
     */
    public IngressParser(final SharedIndexInformer<V1Service> serviceInformer, final SharedIndexInformer<V1Endpoints> endpointsInformer,
                         final List<IngressPluginDefinition> pluginDefinitions) {
        this(serviceInformer, new LegacyEndpointsDiscovery(endpointsInformer),
                Objects.nonNull(endpointsInformer.getIndexer()) ? new Lister<>(endpointsInformer.getIndexer()) : null,
                pluginDefinitions);
    }

    /**
     * IngressParser Constructor using unified {@link ServiceEndpointDiscovery}.
     *
     * @param serviceInformer service informer
     * @param endpointDiscovery unified endpoint discovery
     * @param pluginDefinitions external plugin definitions
     */
    public IngressParser(final SharedIndexInformer<V1Service> serviceInformer,
                         final ServiceEndpointDiscovery endpointDiscovery,
                         final List<IngressPluginDefinition> pluginDefinitions) {
        this(serviceInformer, endpointDiscovery, null, pluginDefinitions);
    }

    /**
     * IngressParser Constructor with explicit unified discovery and optional legacy endpoints lister.
     *
     * @param serviceInformer service informer
     * @param endpointDiscovery unified endpoint discovery
     * @param endpointsLister optional legacy endpoints lister (null in EndpointSlice mode)
     * @param pluginDefinitions external plugin definitions
     */
    public IngressParser(final SharedIndexInformer<V1Service> serviceInformer,
                         final ServiceEndpointDiscovery endpointDiscovery,
                         final Lister<V1Endpoints> endpointsLister,
                         final List<IngressPluginDefinition> pluginDefinitions) {
        this.serviceLister = Objects.nonNull(serviceInformer) && Objects.nonNull(serviceInformer.getIndexer())
                ? new Lister<>(serviceInformer.getIndexer()) : null;
        this.endpointDiscovery = Objects.requireNonNull(endpointDiscovery, "endpointDiscovery must not be null");
        this.endpointsLister = Objects.nonNull(endpointsLister)
                ? endpointsLister : new ServiceEndpointLegacyLister(this.endpointDiscovery, this.serviceLister);
        this.pluginDefinitions = Objects.isNull(pluginDefinitions) ? Collections.emptyList() : new ArrayList<>(pluginDefinitions);
    }

    /**
     * Parse ingress to ShenyuMemoryConfig.
     *
     * @param ingress   ingress resource
     * @param coreV1Api coreV1Api
     * @return ShenyuMemoryConfig
     */
    @Override
    public List<ShenyuMemoryConfig> parse(final V1Ingress ingress, final CoreV1Api coreV1Api) {
        List<ShenyuMemoryConfig> shenyuMemoryConfigList = new ArrayList<>();
        boolean dubboEnabled = getBooleanAnnotation(ingress, IngressConstants.PLUGIN_DUBBO_ENABLED);
        boolean webSocketEnabled = getBooleanAnnotation(ingress, IngressConstants.PLUGIN_WEB_SOCKET_ENABLED);
        boolean brpcEnabled = getBooleanAnnotation(ingress, IngressConstants.PLUGIN_BRPC_ENABLED);
        boolean grpcEnabled = getBooleanAnnotation(ingress, IngressConstants.PLUGIN_GRPC_ENABLED);
        boolean sofaEnabled = getBooleanAnnotation(ingress, IngressConstants.PLUGIN_SOFA_ENABLED);
        Optional<IngressPluginDefinition> pluginDefinition = findPluginDefinition(ingress);

        if (!dubboEnabled && !webSocketEnabled && !brpcEnabled && !grpcEnabled && !sofaEnabled && !pluginDefinition.isPresent()) {
            contextPathParse(ingress, shenyuMemoryConfigList, coreV1Api);
        }
        if (pluginDefinition.isPresent()) {
            shenyuMemoryConfigList.add(pluginDefinition.get().parse(
                    ingress, coreV1Api, serviceLister, endpointDiscovery, endpointsLister));
        } else if (dubboEnabled) {
            DubboIngressParser dubboIngressParser = new DubboIngressParser(serviceLister, endpointDiscovery);
            shenyuMemoryConfigList.add(dubboIngressParser.parse(ingress, coreV1Api));
        } else if (webSocketEnabled) {
            WebSocketParser webSocketParser = new WebSocketParser(serviceLister, endpointDiscovery);
            shenyuMemoryConfigList.add(webSocketParser.parse(ingress, coreV1Api));
        } else if (grpcEnabled) {
            GrpcParser grpcParser = new GrpcParser(serviceLister, endpointDiscovery);
            shenyuMemoryConfigList.add(grpcParser.parse(ingress, coreV1Api));
        } else if (sofaEnabled) {
            SofaParser sofaParser = new SofaParser(serviceLister, endpointsLister);
            shenyuMemoryConfigList.add(sofaParser.parse(ingress, coreV1Api));
        } else {
            DivideIngressParser divideIngressParser = new DivideIngressParser(serviceLister, endpointDiscovery);
            shenyuMemoryConfigList.add(divideIngressParser.parse(ingress, coreV1Api));
        }
        return shenyuMemoryConfigList;
    }

    /**
     * Find external plugin definition for the ingress.
     *
     * @param ingress ingress
     * @return first matching definition
     */
    public Optional<IngressPluginDefinition> findPluginDefinition(final V1Ingress ingress) {
        return pluginDefinitions.stream().filter(definition -> definition.matchesIngress(ingress)).findFirst();
    }

    /**
     * Find external plugin-owned metadata paths for the ingress.
     *
     * @param definition plugin definition
     * @param ingress ingress
     * @return metadata paths owned by the definition
     */
    public List<String> findMetadataPaths(final IngressPluginDefinition definition, final V1Ingress ingress) {
        return definition.metadataPaths(ingress, serviceLister, endpointDiscovery, endpointsLister);
    }

    private boolean getBooleanAnnotation(final V1Ingress ingress, final String annotationKey) {
        Map<String, String> annotations = Objects.isNull(ingress.getMetadata()) ? null : ingress.getMetadata().getAnnotations();
        String annotationValue = MapUtils.emptyIfNull(annotations).get(annotationKey);
        return Objects.nonNull(annotationValue) && Boolean.parseBoolean(annotationValue);
    }

    private void contextPathParse(final V1Ingress ingress, final List<ShenyuMemoryConfig> shenyuMemoryConfigList, final CoreV1Api coreV1Api) {
        List<V1IngressRule> rules = ingress.getSpec().getRules();
        for (V1IngressRule rule : rules) {
            List<V1HTTPIngressPath> paths = rule.getHttp().getPaths();
            for (V1HTTPIngressPath path : paths) {
                if ("Prefix".equals(path.getPathType())) {
                    ContextPathParser contextPathParser = new ContextPathParser(serviceLister, endpointsLister);
                    shenyuMemoryConfigList.add(contextPathParser.parse(ingress, coreV1Api));
                }
            }
        }
    }


    /**
     * get endpointsLister.
     * @return endpointsLister
     */
    public Lister<V1Endpoints> getEndpointsLister() {
        return endpointsLister;
    }

    /**
     * Get the unified {@link ServiceEndpointDiscovery}.
     *
     * @return endpoint discovery
     */
    public ServiceEndpointDiscovery getEndpointDiscovery() {
        return endpointDiscovery;
    }

    /**
     * Get the {@link V1Service} lister.
     *
     * @return service lister, or {@code null} when unavailable
     */
    public Lister<V1Service> getServiceLister() {
        return serviceLister;
    }
}
