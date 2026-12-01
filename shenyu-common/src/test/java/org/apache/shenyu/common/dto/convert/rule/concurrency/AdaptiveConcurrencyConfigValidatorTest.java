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

package org.apache.shenyu.common.dto.convert.rule.concurrency;

import org.apache.shenyu.common.dto.convert.rule.canary.CanaryConfigValidator;
import org.apache.shenyu.common.dto.convert.rule.impl.DivideRuleHandle;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link AdaptiveConcurrencyConfig} and {@link AdaptiveConcurrencyConfigValidator}.
 */
public final class AdaptiveConcurrencyConfigValidatorTest {

    @Test
    void testAbsentSectionPreservesLegacyHandle() {
        DivideRuleHandle handle = CanaryConfigValidator.parseHandle("{\"retry\":2}");
        assertNull(handle.getAdaptiveConcurrency());
    }

    @Test
    void testValidObserveAndEnforceConfigurations() {
        String json = "{\"retry\":1,\"adaptiveConcurrency\":{\"mode\":\"OBSERVE\",\"group\":\"orders-api\","
                + "\"minLimit\":5,\"maxLimit\":100,\"initialLimit\":25,\"samplingIntervalMillis\":500,"
                + "\"minSamples\":10,\"probeIntervalWindows\":0,\"alpha\":2,\"beta\":5,\"backoffRatio\":0.75,"
                + "\"dropRatioThreshold\":0.1,\"rejectStatusCode\":429}}";
        DivideRuleHandle handle = CanaryConfigValidator.parseHandle(json);
        AdaptiveConcurrencyConfig config = handle.getAdaptiveConcurrency();
        AdaptiveConcurrencyConfigValidator.validate(config);
        assertEquals(AdaptiveConcurrencyConfig.Mode.OBSERVE, config.resolveMode());
        assertEquals("orders-api", config.getGroup());
        assertEquals(5, config.getMinLimit());
        assertEquals(100, config.getMaxLimit());
        assertEquals(25, config.resolveInitialLimit());
        assertEquals(0, config.getProbeIntervalWindows());
        assertEquals(429, config.getRejectStatusCode());
        assertTrue(config.isUsable());
    }

    @Test
    void testDisabledConfigSkipsSemanticValidation() {
        String json = "{\"adaptiveConcurrency\":{\"mode\":\"DISABLED\",\"minLimit\":0,\"maxLimit\":0}}";
        DivideRuleHandle handle = CanaryConfigValidator.parseHandle(json);
        AdaptiveConcurrencyConfigValidator.validate(handle.getAdaptiveConcurrency());
        assertFalse(handle.getAdaptiveConcurrency().isUsable());
    }

    @Test
    void testRejectsInvalidJsonTypesBeforeCoercion() {
        assertThrows(IllegalArgumentException.class,
                () -> CanaryConfigValidator.parseHandle("{\"adaptiveConcurrency\":\"invalid\"}"));
        assertThrows(IllegalArgumentException.class,
                () -> CanaryConfigValidator.parseHandle("{\"adaptiveConcurrency\":{\"minLimit\":\"10\"}}"));
        assertThrows(IllegalArgumentException.class,
                () -> CanaryConfigValidator.parseHandle("{\"adaptiveConcurrency\":{\"minLimit\":1.5}}"));
        assertThrows(IllegalArgumentException.class,
                () -> CanaryConfigValidator.parseHandle("{\"adaptiveConcurrency\":{\"probeIntervalWindows\":\"300\"}}"));
        assertThrows(IllegalArgumentException.class,
                () -> CanaryConfigValidator.parseHandle("{\"adaptiveConcurrency\":{\"probeIntervalWindows\":300.5}}"));
        assertThrows(IllegalArgumentException.class,
                () -> CanaryConfigValidator.parseHandle("{\"adaptiveConcurrency\":{\"backoffRatio\":\"0.8\"}}"));
        assertThrows(IllegalArgumentException.class,
                () -> CanaryConfigValidator.parseHandle("{\"adaptiveConcurrency\":{\"mode\":123}}"));
    }

    @Test
    void testRejectsInvalidSemanticValues() {
        assertThrows(IllegalArgumentException.class, () -> validateJson(
                "{\"adaptiveConcurrency\":{\"mode\":\"INVALID\"}}"));
        assertThrows(IllegalArgumentException.class, () -> validateJson(
                "{\"adaptiveConcurrency\":{\"mode\":\"ENFORCE\",\"minLimit\":0}}"));
        assertThrows(IllegalArgumentException.class, () -> validateJson(
                "{\"adaptiveConcurrency\":{\"mode\":\"ENFORCE\",\"minLimit\":20,\"maxLimit\":10}}"));
        assertThrows(IllegalArgumentException.class, () -> validateJson(
                "{\"adaptiveConcurrency\":{\"mode\":\"ENFORCE\",\"minLimit\":10,\"maxLimit\":20,\"initialLimit\":25}}"));
        assertThrows(IllegalArgumentException.class, () -> validateJson(
                "{\"adaptiveConcurrency\":{\"mode\":\"ENFORCE\",\"samplingIntervalMillis\":50}}"));
        assertThrows(IllegalArgumentException.class, () -> validateJson(
                "{\"adaptiveConcurrency\":{\"mode\":\"ENFORCE\",\"probeIntervalWindows\":-1}}"));
        assertThrows(IllegalArgumentException.class, () -> validateJson(
                "{\"adaptiveConcurrency\":{\"mode\":\"ENFORCE\",\"probeIntervalWindows\":100001}}"));
        assertThrows(IllegalArgumentException.class, () -> validateJson(
                "{\"adaptiveConcurrency\":{\"mode\":\"ENFORCE\",\"alpha\":6,\"beta\":3}}"));
        assertThrows(IllegalArgumentException.class, () -> validateJson(
                "{\"adaptiveConcurrency\":{\"mode\":\"ENFORCE\",\"backoffRatio\":1.0}}"));
        assertThrows(IllegalArgumentException.class, () -> validateJson(
                "{\"adaptiveConcurrency\":{\"mode\":\"ENFORCE\",\"dropRatioThreshold\":0.0}}"));
        assertThrows(IllegalArgumentException.class, () -> validateJson(
                "{\"adaptiveConcurrency\":{\"mode\":\"ENFORCE\",\"rejectStatusCode\":500}}"));
        assertThrows(IllegalArgumentException.class, () -> validateJson(
                "{\"adaptiveConcurrency\":{\"mode\":\"ENFORCE\",\"group\":\"bad group!\"}}"));
        assertThrows(IllegalArgumentException.class, () -> validateJson(
                "{\"adaptiveConcurrency\":{\"mode\":\"ENFORCE\",\"group\":\"__overflow__\"}}"));
    }

    private static void validateJson(final String json) {
        DivideRuleHandle handle = CanaryConfigValidator.parseHandle(json);
        AdaptiveConcurrencyConfigValidator.validate(handle.getAdaptiveConcurrency());
    }
}
