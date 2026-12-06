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

package org.apache.shenyu.springboot.starter.k8s;

import io.kubernetes.client.extended.controller.Controller;
import io.kubernetes.client.extended.controller.ControllerManager;
import io.kubernetes.client.extended.controller.DefaultController;
import io.kubernetes.client.extended.controller.builder.ControllerBuilder;
import io.kubernetes.client.extended.controller.builder.DefaultControllerBuilder;
import io.kubernetes.client.extended.controller.reconciler.Request;
import io.kubernetes.client.extended.workqueue.RateLimitingQueue;
import io.kubernetes.client.informer.ResourceEventHandler;
import io.kubernetes.client.informer.SharedIndexInformer;
import io.kubernetes.client.informer.SharedInformerFactory;
import io.kubernetes.client.informer.cache.Lister;
import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.openapi.apis.CoreV1Api;
import io.kubernetes.client.openapi.models.V1EndpointSlice;
import io.kubernetes.client.openapi.models.V1EndpointSliceList;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1EndpointsList;
import io.kubernetes.client.openapi.models.V1Ingress;
import io.kubernetes.client.openapi.models.V1IngressList;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.openapi.models.V1Secret;
import io.kubernetes.client.openapi.models.V1SecretList;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.openapi.models.V1ServiceList;
import io.kubernetes.client.util.generic.GenericKubernetesApi;
import org.apache.commons.collections4.MapUtils;
import org.apache.shenyu.common.config.NettyHttpProperties;
import org.apache.shenyu.common.config.ssl.ShenyuSniAsyncMapping;
import org.apache.shenyu.common.exception.ShenyuException;
import org.apache.shenyu.k8s.discovery.EndpointSliceDiscovery;
import org.apache.shenyu.k8s.discovery.EndpointSliceEventHandler;
import org.apache.shenyu.k8s.discovery.KubernetesDiscoveryMode;
import org.apache.shenyu.k8s.discovery.KubernetesDiscoverySupport;
import org.apache.shenyu.k8s.discovery.KubernetesIpFamilyPolicy;
import org.apache.shenyu.k8s.discovery.LegacyEndpointsDiscovery;
import org.apache.shenyu.k8s.discovery.ServiceEndpointDiscovery;
import org.apache.shenyu.k8s.parser.IngressPluginDefinition;
import org.apache.shenyu.k8s.parser.IngressParser;
import org.apache.shenyu.k8s.reconciler.EndpointsReconciler;
import org.apache.shenyu.k8s.reconciler.IngressReconciler;
import org.apache.shenyu.k8s.repository.ShenyuCacheRepository;
import org.apache.shenyu.plugin.base.cache.CommonDiscoveryUpstreamDataSubscriber;
import org.apache.shenyu.plugin.base.cache.CommonPluginDataSubscriber;
import org.apache.shenyu.plugin.global.subsciber.MetaDataCacheSubscriber;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;
import org.springframework.core.env.Environment;
import reactor.netty.tcp.TcpSslContextSpec;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

/**
 * The type shenyu ingress controller configuration.
 */
@Configuration
@ConditionalOnProperty(name = "shenyu.k8s.mode", havingValue = "ingress", matchIfMissing = true)
@EnableConfigurationProperties(ShenyuKubernetesControllerProperties.class)
public class IngressControllerConfiguration {

    private static final String CORE_API_VERSION = "v1";

    /**
     * Controller Manager.
     *
     * @param sharedInformerFactory sharedInformerFactory
     * @param ingressController ingressController
     * @param endpointsController endpointsController
     * @return Controller Manager
     */
    @Bean("controller-manager")
    public ControllerManager controllerManager(final SharedInformerFactory sharedInformerFactory,
                                               @Qualifier("ingress-controller") final Controller ingressController,
                                               @Qualifier("endpoints-controller") final Controller endpointsController) {
        return new ControllerManager(sharedInformerFactory, ingressController, endpointsController);
    }

    /**
     * Controller executor service.
     *
     * @return controller executor service
     */
    @Bean(destroyMethod = "shutdown")
    public ExecutorService ingressControllerExecutorService() {
        return Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "shenyu-k8s-ingress-controller");
            return thread;
        });
    }

    /**
     * Controller lifecycle.
     *
     * @param controllerManager controller manager
     * @param executorService controller executor service
     * @return controller lifecycle
     */
    @Bean
    public SmartLifecycle ingressControllerLifecycle(@Qualifier("controller-manager") final ControllerManager controllerManager,
                                                      @Qualifier("ingressControllerExecutorService") final ExecutorService executorService) {
        return new ControllerManagerLifecycle(Collections.singletonList(controllerManager), executorService);
    }

    /**
     * Ingress Controller.
     *
     * @param sharedInformerFactory sharedInformerFactory
     * @param ingressReconciler ingressReconciler
     * @param properties controller properties
     * @return Ingress Controller
     */
    @Bean("ingress-controller")
    @DependsOn("serviceEndpointDiscovery")
    public Controller ingressController(final SharedInformerFactory sharedInformerFactory, final IngressReconciler ingressReconciler,
                                        final ShenyuKubernetesControllerProperties properties) {
        DefaultControllerBuilder builder = ControllerBuilder.defaultBuilder(sharedInformerFactory);
        builder = builder.watch(q -> ControllerBuilder.controllerWatchBuilder(V1Ingress.class, q)
                                .withResyncPeriod(properties.getResyncPeriod())
                                .build());
        SharedIndexInformer<?> discoveryInformer =
                sharedInformerFactory.getExistingSharedIndexInformer(V1EndpointSlice.class);
        if (Objects.isNull(discoveryInformer)) {
            discoveryInformer = sharedInformerFactory.getExistingSharedIndexInformer(V1Endpoints.class);
        }
        if (Objects.nonNull(discoveryInformer)) {
            builder.withReadyFunc(discoveryInformer::hasSynced);
        }
        builder.withWorkerCount(properties.getWorkerCount());
        return builder.withReconciler(ingressReconciler).withName("ingressController").build();
    }

    /**
     * Ingress Reconciler.
     *
     * @param ingressInformer ingress shared informer
     * @param secretInformer secret shared informer
     * @param shenyuCacheRepository ShenyuCacheRepository
     * @param shenyuSniAsyncMappingProvider shenyuSniAsyncMappingProvider
     * @param ingressParser IngressParser
     * @param apiClient ApiClient
     * @return Ingress Reconciler
     */
    @Bean
    public IngressReconciler ingressReconciler(final SharedIndexInformer<V1Ingress> ingressInformer,
                                               final SharedIndexInformer<V1Secret> secretInformer,
                                               final ShenyuCacheRepository shenyuCacheRepository,
                                               final ObjectProvider<ShenyuSniAsyncMapping> shenyuSniAsyncMappingProvider,
                                               final IngressParser ingressParser,
                                               final ApiClient apiClient) {
        ShenyuSniAsyncMapping shenyuSniAsyncMapping = Optional.ofNullable(shenyuSniAsyncMappingProvider.getIfAvailable()).orElse(new ShenyuSniAsyncMapping());
        return new IngressReconciler(ingressInformer, secretInformer, shenyuCacheRepository, shenyuSniAsyncMapping, ingressParser, apiClient);
    }

    /**
     * Resolve backend discovery mode ({@code AUTO | ENDPOINTSLICE | ENDPOINTS}) once at startup.
     *
     * @param apiClient Kubernetes API client
     * @param environment Spring environment
     * @return concrete discovery mode ({@code ENDPOINTSLICE} or {@code ENDPOINTS})
     */
    @Bean("k8s-discovery-mode")
    public KubernetesDiscoveryMode k8sDiscoveryMode(final ApiClient apiClient, final Environment environment) {
        KubernetesDiscoveryMode configured = KubernetesDiscoveryMode.parse(
                environment.getProperty(KubernetesDiscoverySupport.DISCOVERY_MODE_PROPERTY));
        return KubernetesDiscoverySupport.resolveMode(apiClient, configured);
    }

    /**
     * Unified backend discovery backed by {@code discovery.k8s.io/v1} EndpointSlices or legacy
     * {@code core/v1} Endpoints, registering only the active informer on {@link SharedInformerFactory}.
     *
     * @param apiClient apiClient
     * @param sharedInformerFactory sharedInformerFactory
     * @param discoveryMode resolved discovery mode
     * @param environment Spring environment
     * @return service endpoint discovery
     */
    @Bean
    public ServiceEndpointDiscovery serviceEndpointDiscovery(
            final ApiClient apiClient,
            final SharedInformerFactory sharedInformerFactory,
            @Qualifier("k8s-discovery-mode") final KubernetesDiscoveryMode discoveryMode,
            final Environment environment) {
        if (discoveryMode == KubernetesDiscoveryMode.ENDPOINTSLICE) {
            GenericKubernetesApi<V1EndpointSlice, V1EndpointSliceList> sliceApi = new GenericKubernetesApi<>(
                    V1EndpointSlice.class, V1EndpointSliceList.class,
                    "discovery.k8s.io", CORE_API_VERSION, "endpointslices", apiClient);
            SharedIndexInformer<V1EndpointSlice> sliceInformer =
                    sharedInformerFactory.sharedIndexInformerFor(sliceApi, V1EndpointSlice.class, 0);
            KubernetesIpFamilyPolicy ipFamilyPolicy = KubernetesIpFamilyPolicy.parse(
                    environment.getProperty(KubernetesDiscoverySupport.IP_FAMILY_POLICY_PROPERTY));
            return new EndpointSliceDiscovery(sliceInformer, ipFamilyPolicy);
        }
        GenericKubernetesApi<V1Endpoints, V1EndpointsList> endpointsApi = new GenericKubernetesApi<>(
                V1Endpoints.class, V1EndpointsList.class, "", CORE_API_VERSION, "endpoints", apiClient);
        SharedIndexInformer<V1Endpoints> endpointsInformer =
                sharedInformerFactory.sharedIndexInformerFor(endpointsApi, V1Endpoints.class, 0);
        return new LegacyEndpointsDiscovery(endpointsInformer);
    }

    /**
     * Endpoints Controller.
     *
     * @param sharedInformerFactory sharedInformerFactory
     * @param endpointsReconciler endpointsReconciler
     * @param properties controller properties
     * @param discoveryMode resolved discovery mode
     * @return Endpoints Controller
     */
    @Bean("endpoints-controller")
    public Controller endpointsController(final SharedInformerFactory sharedInformerFactory,
                                          final EndpointsReconciler endpointsReconciler,
                                          final ShenyuKubernetesControllerProperties properties,
                                          @Qualifier("k8s-discovery-mode") final KubernetesDiscoveryMode discoveryMode) {
        DefaultControllerBuilder builder = ControllerBuilder.defaultBuilder(sharedInformerFactory);
        builder.withWorkerCount(properties.getWorkerCount());
        if (discoveryMode == KubernetesDiscoveryMode.ENDPOINTSLICE) {
            SharedIndexInformer<V1EndpointSlice> sliceInformer =
                    sharedInformerFactory.getExistingSharedIndexInformer(V1EndpointSlice.class);
            SharedIndexInformer<V1Service> serviceInformer =
                    sharedInformerFactory.getExistingSharedIndexInformer(V1Service.class);
            if (Objects.nonNull(sliceInformer)) {
                builder.withReadyFunc(sliceInformer::hasSynced);
            }
            DefaultController controller = (DefaultController) builder
                    .withReconciler(endpointsReconciler)
                    .withName("endpointsController")
                    .build();
            attachEndpointSliceTriggers(sliceInformer, serviceInformer, controller.getWorkQueue(),
                    properties.getResyncPeriod().toMillis());
            return controller;
        }
        builder = builder.watch(q -> ControllerBuilder.controllerWatchBuilder(V1Endpoints.class, q)
                .withResyncPeriod(properties.getResyncPeriod())
                .build());
        return builder.withReconciler(endpointsReconciler).withName("endpointsController").build();
    }

    private void attachEndpointSliceTriggers(final SharedIndexInformer<V1EndpointSlice> sliceInformer,
                                             final SharedIndexInformer<V1Service> serviceInformer,
                                             final RateLimitingQueue<Request> queue,
                                             final long resyncMillis) {
        if (Objects.nonNull(sliceInformer)) {
            sliceInformer.addEventHandlerWithResyncPeriod(
                    new EndpointSliceEventHandler((namespace, serviceName) -> queue.add(new Request(namespace, serviceName))),
                    resyncMillis);
        }
        if (Objects.nonNull(serviceInformer)) {
            serviceInformer.addEventHandlerWithResyncPeriod(new ServiceRequeueHandler(queue), resyncMillis);
        }
    }

    /**
     * EndpointsReconciler.
     *
     * @param ingressInformer ingressInformer
     * @param serviceInformer serviceInformer
     * @param endpointDiscovery unified endpoint discovery
     * @param shenyuCacheRepository shenyuCacheRepository
     * @param apiClient apiClient
     * @return EndpointsReconciler
     */
    @Bean
    public EndpointsReconciler endpointsReconciler(final SharedIndexInformer<V1Ingress> ingressInformer,
                                                   final SharedIndexInformer<V1Service> serviceInformer,
                                                   final ServiceEndpointDiscovery endpointDiscovery,
                                                   final ShenyuCacheRepository shenyuCacheRepository,
                                                   final ApiClient apiClient) {
        return new EndpointsReconciler(ingressInformer, serviceInformer, endpointDiscovery,
                shenyuCacheRepository, apiClient);
    }

    /**
     * ShenyuCacheRepository.
     *
     * @param pluginDataSubscriber CommonPluginDataSubscriber
     * @param discoveryUpstreamDataSubscriber CommonDiscoveryUpstreamDataSubscriber
     * @param metaDataSubscriber MetaDataSubscriber
     * @param metaDataCacheSubscriber MetaDataCacheSubscriber
     * @return ShenyuCacheRepository
     */
    @Bean
    public ShenyuCacheRepository shenyuCacheRepository(final CommonPluginDataSubscriber pluginDataSubscriber,
                                                       final CommonDiscoveryUpstreamDataSubscriber discoveryUpstreamDataSubscriber,
                                                       final MetaDataCacheSubscriber metaDataSubscriber,
                                                       final MetaDataCacheSubscriber metaDataCacheSubscriber) {
        return new ShenyuCacheRepository(pluginDataSubscriber, discoveryUpstreamDataSubscriber, metaDataSubscriber, metaDataCacheSubscriber);
    }

    /**
     * IngressParser.
     *
     * @param serviceInformer serviceInformer
     * @param sharedInformerFactory sharedInformerFactory
     * @param endpointDiscovery unified endpoint discovery
     * @param pluginDefinitions external plugin definitions
     * @return IngressParser
     */
    @Bean
    public IngressParser ingressParser(final SharedIndexInformer<V1Service> serviceInformer,
                                       final SharedInformerFactory sharedInformerFactory,
                                       final ServiceEndpointDiscovery endpointDiscovery,
                                       final ObjectProvider<IngressPluginDefinition> pluginDefinitions) {
        List<IngressPluginDefinition> orderedDefinitions = pluginDefinitions.orderedStream().collect(Collectors.toList());
        SharedIndexInformer<V1Endpoints> endpointsInformer =
                sharedInformerFactory.getExistingSharedIndexInformer(V1Endpoints.class);
        Lister<V1Endpoints> endpointsLister = Objects.nonNull(endpointsInformer)
                && Objects.nonNull(endpointsInformer.getIndexer())
                ? new Lister<>(endpointsInformer.getIndexer()) : null;
        return new IngressParser(serviceInformer, endpointDiscovery, endpointsLister, orderedDefinitions);
    }

    /**
     * ServiceInformer.
     *
     * @param apiClient apiClient
     * @param sharedInformerFactory sharedInformerFactory
     * @return serviceInformer
     */
    @Bean
    public SharedIndexInformer<V1Service> serviceInformer(final ApiClient apiClient, final SharedInformerFactory sharedInformerFactory) {
        GenericKubernetesApi<V1Service, V1ServiceList> genericApi = new GenericKubernetesApi<>(V1Service.class,
                V1ServiceList.class, "", "v1", "services", apiClient);
        return sharedInformerFactory.sharedIndexInformerFor(genericApi, V1Service.class, 0);
    }

    /**
     * SecretInformer.
     *
     * @param apiClient apiClient
     * @param sharedInformerFactory sharedInformerFactory
     * @return secretInformer
     */
    @Bean
    public SharedIndexInformer<V1Secret> secretInformer(final ApiClient apiClient, final SharedInformerFactory sharedInformerFactory) {
        GenericKubernetesApi<V1Secret, V1SecretList> genericApi = new GenericKubernetesApi<>(V1Secret.class,
                V1SecretList.class, "", "v1", "secrets", apiClient);
        return sharedInformerFactory.sharedIndexInformerFor(genericApi, V1Secret.class, 0);
    }

    /**
     * IngressInformer.
     *
     * @param apiClient apiClient
     * @param sharedInformerFactory sharedInformerFactory
     * @return ingressInformer
     */
    @Bean
    public SharedIndexInformer<V1Ingress> ingressInformer(final ApiClient apiClient, final SharedInformerFactory sharedInformerFactory) {
        GenericKubernetesApi<V1Ingress, V1IngressList> genericApi = new GenericKubernetesApi<>(V1Ingress.class,
                V1IngressList.class, "networking.k8s.io", "v1", "ingresses", apiClient);
        return sharedInformerFactory.sharedIndexInformerFor(genericApi, V1Ingress.class, 0);
    }

    /**
     * TcpSslContextSpec.
     *
     * @param properties NettyHttpProperties
     * @param apiClient ApiClient
     * @return TcpSslContextSpec
     * @throws ApiException the exception when use apiClient directly
     */
    @Bean
    @ConditionalOnProperty(value = {"shenyu.netty.http.web-server-factory-enabled", "shenyu.netty.http.sni.enabled"}, havingValue = "true")
    public TcpSslContextSpec tcpSslContextSpec(final ObjectProvider<NettyHttpProperties> properties, final ApiClient apiClient) throws ApiException {
        NettyHttpProperties nettyHttpProperties = Optional.ofNullable(properties.getIfAvailable()).orElse(new NettyHttpProperties());
        NettyHttpProperties.SniProperties sniProperties = nettyHttpProperties.getSni();
        if (Objects.nonNull(sniProperties) && sniProperties.getEnabled() && "k8s".equals(sniProperties.getMod())) {
            String defaultName = Optional.ofNullable(sniProperties.getDefaultK8sSecretName()).orElse("default-ingress-crt");
            String defaultNamespace = Optional.ofNullable(sniProperties.getDefaultK8sSecretNamespace()).orElse("default");
            CoreV1Api coreV1Api = new CoreV1Api(apiClient);
            V1Secret secret = coreV1Api.readNamespacedSecret(defaultName, defaultNamespace, "true");

            Map<String, byte[]> secretData = secret.getData();
            if (MapUtils.isEmpty(secretData)) {
                InputStream crtStream = new ByteArrayInputStream(secretData.get("tls.crt"));
                InputStream keyStream = new ByteArrayInputStream(secretData.get("tls.key"));
                return TcpSslContextSpec.forServer(crtStream, keyStream);
            } else {
                throw new ShenyuException(String.format("Can not read cert and key from default secret %s/%s", defaultNamespace, defaultName));
            }
        }
        return TcpSslContextSpec.forServer(new ByteArrayInputStream(new byte[]{}), new ByteArrayInputStream(new byte[]{}));
    }

    private static final class ServiceRequeueHandler implements ResourceEventHandler<V1Service> {

        private final RateLimitingQueue<Request> queue;

        private ServiceRequeueHandler(final RateLimitingQueue<Request> queue) {
            this.queue = queue;
        }

        @Override
        public void onAdd(final V1Service service) {
            enqueue(service);
        }

        @Override
        public void onUpdate(final V1Service oldService, final V1Service newService) {
            enqueue(newService);
        }

        @Override
        public void onDelete(final V1Service service, final boolean deletedFinalStateUnknown) {
            enqueue(service);
        }

        private void enqueue(final V1Service service) {
            V1ObjectMeta metadata = Objects.nonNull(service) ? service.getMetadata() : null;
            if (Objects.nonNull(metadata) && Objects.nonNull(metadata.getNamespace()) && Objects.nonNull(metadata.getName())) {
                queue.add(new Request(metadata.getNamespace(), metadata.getName()));
            }
        }
    }
}
