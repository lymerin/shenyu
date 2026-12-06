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
import io.kubernetes.client.informer.SharedIndexInformer;
import io.kubernetes.client.informer.SharedInformerFactory;
import io.kubernetes.client.informer.cache.Cache;
import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.models.V1EndpointSlice;
import io.kubernetes.client.openapi.models.V1Endpoints;
import io.kubernetes.client.openapi.models.V1Ingress;
import io.kubernetes.client.openapi.models.V1Service;
import io.kubernetes.client.util.generic.GenericKubernetesApi;
import org.apache.shenyu.k8s.discovery.EndpointSliceDiscovery;
import org.apache.shenyu.k8s.discovery.KubernetesDiscoveryMode;
import org.apache.shenyu.k8s.discovery.KubernetesDiscoverySupport;
import org.apache.shenyu.k8s.discovery.KubernetesIpFamilyPolicy;
import org.apache.shenyu.k8s.discovery.ServiceEndpointDiscovery;
import org.apache.shenyu.k8s.reconciler.EndpointsReconciler;
import org.apache.shenyu.k8s.reconciler.IngressReconciler;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;
import org.springframework.core.env.Environment;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Test case for {@link IngressControllerConfiguration}.
 */
public final class IngressControllerConfigurationTest {

    private final IngressControllerConfiguration configuration = new IngressControllerConfiguration();

    @Test
    public void testDefaultProperties() {
        ShenyuKubernetesControllerProperties properties = new ShenyuKubernetesControllerProperties();

        assertThat(properties.getWorkerCount(), is(2));
        assertThat(properties.getResyncPeriod(), is(Duration.ofMinutes(1)));
    }

    @Test
    public void testPropertiesBinding() {
        new ApplicationContextRunner()
                .withUserConfiguration(PropertiesConfiguration.class)
                .withPropertyValues(
                        "shenyu.k8s.controller.worker-count=4",
                        "shenyu.k8s.controller.resync-period=30s")
                .run(context -> {
                    ShenyuKubernetesControllerProperties properties = context.getBean(ShenyuKubernetesControllerProperties.class);
                    assertThat(properties.getWorkerCount(), is(4));
                    assertThat(properties.getResyncPeriod(), is(Duration.ofSeconds(30)));
                });
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testControllersUseConfiguredTuning() {
        SharedInformerFactory sharedInformerFactory = mock(SharedInformerFactory.class);
        SharedIndexInformer<V1Ingress> ingressInformer = mock(SharedIndexInformer.class);
        SharedIndexInformer<V1Endpoints> endpointsInformer = mock(SharedIndexInformer.class);
        when(sharedInformerFactory.getExistingSharedIndexInformer(V1Ingress.class)).thenReturn(ingressInformer);
        when(sharedInformerFactory.getExistingSharedIndexInformer(V1Endpoints.class)).thenReturn(endpointsInformer);
        ShenyuKubernetesControllerProperties properties = new ShenyuKubernetesControllerProperties();
        properties.setWorkerCount(4);
        properties.setResyncPeriod(Duration.ofSeconds(30));

        Controller ingressController = configuration.ingressController(sharedInformerFactory, mock(IngressReconciler.class), properties);
        Controller endpointsController = configuration.endpointsController(
                sharedInformerFactory, mock(EndpointsReconciler.class), properties, KubernetesDiscoveryMode.ENDPOINTS);

        assertThat(ingressController, instanceOf(DefaultController.class));
        assertThat(endpointsController, instanceOf(DefaultController.class));
        assertThat(((DefaultController) ingressController).getWorkerCount(), is(4));
        assertThat(((DefaultController) endpointsController).getWorkerCount(), is(4));
        verify(ingressInformer).addEventHandlerWithResyncPeriod(any(), eq(30_000L));
        verify(endpointsInformer).addEventHandlerWithResyncPeriod(any(), eq(30_000L));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testEndpointsControllerAttachesEndpointSliceAndServiceHandlers() {
        SharedInformerFactory sharedInformerFactory = mock(SharedInformerFactory.class);
        SharedIndexInformer<V1EndpointSlice> sliceInformer = mock(SharedIndexInformer.class);
        SharedIndexInformer<V1Service> serviceInformer = mock(SharedIndexInformer.class);
        when(sharedInformerFactory.getExistingSharedIndexInformer(V1EndpointSlice.class)).thenReturn(sliceInformer);
        when(sharedInformerFactory.getExistingSharedIndexInformer(V1Service.class)).thenReturn(serviceInformer);
        ShenyuKubernetesControllerProperties properties = new ShenyuKubernetesControllerProperties();
        properties.setWorkerCount(3);
        properties.setResyncPeriod(Duration.ofSeconds(45));

        Controller endpointsController = configuration.endpointsController(
                sharedInformerFactory, mock(EndpointsReconciler.class), properties, KubernetesDiscoveryMode.ENDPOINTSLICE);

        assertThat(endpointsController, instanceOf(DefaultController.class));
        assertThat(((DefaultController) endpointsController).getWorkerCount(), is(3));
        verify(sliceInformer).addEventHandlerWithResyncPeriod(any(), eq(45_000L));
        verify(serviceInformer).addEventHandlerWithResyncPeriod(any(), eq(45_000L));
    }

    @Test
    public void testControllerLifecycleAndExecutor() throws Exception {
        ControllerManager controllerManager = mock(ControllerManager.class);
        ExecutorService executorService = configuration.ingressControllerExecutorService();
        try {
            SmartLifecycle lifecycle = configuration.ingressControllerLifecycle(controllerManager, executorService);
            assertThat(lifecycle, instanceOf(ControllerManagerLifecycle.class));
            assertThat(executorService.submit(() -> Thread.currentThread().getName()).get(5, TimeUnit.SECONDS),
                    is("shenyu-k8s-ingress-controller"));

            lifecycle.start();
            // Startup runs on the executor; wait for it before checking shutdown.
            verify(controllerManager, timeout(5000)).run();
            lifecycle.stop();

            verify(controllerManager).shutdown();
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    public void testLifecycleDoesNotStartDuringCreation() {
        ControllerManager controllerManager = mock(ControllerManager.class);
        ExecutorService executorService = mock(ExecutorService.class);

        configuration.ingressControllerLifecycle(controllerManager, executorService);

        verifyNoInteractions(controllerManager, executorService);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testServiceEndpointDiscoveryReadsIpFamilyPolicy() {
        ApiClient apiClient = mock(ApiClient.class);
        SharedInformerFactory sharedInformerFactory = mock(SharedInformerFactory.class);
        SharedIndexInformer<V1EndpointSlice> sliceInformer = mock(SharedIndexInformer.class);
        when(sliceInformer.getIndexer()).thenReturn(new Cache<>());
        when(sharedInformerFactory.sharedIndexInformerFor(
                        any(GenericKubernetesApi.class), eq(V1EndpointSlice.class), eq(0L)))
                .thenReturn(sliceInformer);

        Environment defaultEnv = mock(Environment.class);
        ServiceEndpointDiscovery defaultDiscovery = configuration.serviceEndpointDiscovery(
                apiClient, sharedInformerFactory, KubernetesDiscoveryMode.ENDPOINTSLICE, defaultEnv);
        assertThat(((EndpointSliceDiscovery) defaultDiscovery).getIpFamilyPolicy(),
                is(KubernetesIpFamilyPolicy.PRIMARY));

        Environment allEnv = mock(Environment.class);
        when(allEnv.getProperty(KubernetesDiscoverySupport.IP_FAMILY_POLICY_PROPERTY)).thenReturn("ALL");
        ServiceEndpointDiscovery allDiscovery = configuration.serviceEndpointDiscovery(
                apiClient, sharedInformerFactory, KubernetesDiscoveryMode.ENDPOINTSLICE, allEnv);
        assertThat(((EndpointSliceDiscovery) allDiscovery).getIpFamilyPolicy(),
                is(KubernetesIpFamilyPolicy.ALL));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testIngressControllerWaitsForDiscoveryInformerSync() throws Exception {
        Method ingressControllerMethod = IngressControllerConfiguration.class.getMethod("ingressController",
                SharedInformerFactory.class, IngressReconciler.class, ShenyuKubernetesControllerProperties.class);
        DependsOn dependsOn = ingressControllerMethod.getAnnotation(DependsOn.class);
        assertThat(Arrays.asList(dependsOn.value()), hasItem("serviceEndpointDiscovery"));

        SharedInformerFactory sharedInformerFactory = mock(SharedInformerFactory.class);
        SharedIndexInformer<V1Ingress> ingressInformer = mock(SharedIndexInformer.class);
        SharedIndexInformer<V1EndpointSlice> sliceInformer = mock(SharedIndexInformer.class);
        when(sharedInformerFactory.getExistingSharedIndexInformer(V1Ingress.class)).thenReturn(ingressInformer);
        when(sharedInformerFactory.getExistingSharedIndexInformer(V1EndpointSlice.class)).thenReturn(sliceInformer);
        when(sliceInformer.hasSynced()).thenReturn(false, true);

        DefaultControllerBuilder spyBuilder = spy(ControllerBuilder.defaultBuilder(sharedInformerFactory));
        ShenyuKubernetesControllerProperties properties = new ShenyuKubernetesControllerProperties();
        try (MockedStatic<ControllerBuilder> controllerBuilder = mockStatic(ControllerBuilder.class)) {
            controllerBuilder.when(() -> ControllerBuilder.defaultBuilder(sharedInformerFactory)).thenReturn(spyBuilder);
            controllerBuilder.when(() -> ControllerBuilder.controllerWatchBuilder(eq(V1Ingress.class), any()))
                    .thenCallRealMethod();
            configuration.ingressController(sharedInformerFactory, mock(IngressReconciler.class), properties);
        }

        ArgumentCaptor<Supplier<Boolean>> readyCaptor = ArgumentCaptor.forClass(Supplier.class);
        verify(spyBuilder).withReadyFunc(readyCaptor.capture());
        assertThat(readyCaptor.getValue().get(), is(false));
        assertThat(readyCaptor.getValue().get(), is(true));
    }

    @Configuration
    @EnableConfigurationProperties(ShenyuKubernetesControllerProperties.class)
    static class PropertiesConfiguration {
    }
}
