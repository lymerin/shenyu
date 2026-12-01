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

package org.apache.shenyu.plugin.response.strategy;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.dto.convert.rule.concurrency.AdaptiveConcurrencyConfig;
import org.apache.shenyu.common.dto.convert.rule.concurrency.AdaptiveConcurrencyConfig.Mode;
import org.apache.shenyu.plugin.base.concurrency.AdaptiveConcurrencyLimiter;
import org.apache.shenyu.plugin.base.concurrency.AdaptiveConcurrencyPermit;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.NettyDataBufferFactory;
import org.springframework.http.server.reactive.ServerHttpResponseDecorator;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.netty.ByteBufFlux;
import reactor.netty.Connection;
import reactor.netty.NettyInbound;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Verifies {@link NettyClientMessageWriter} releases an adaptive concurrency permit as soon as
 * upstream body receipt completes, even while a slow downstream client is still flushing buffers.
 */
public final class NettyClientMessageWriterAdaptiveConcurrencyTest {

    @Test
    void testReleasesPermitWhenUpstreamBodyCompletesBeforeSlowClientFlush() {
        AdaptiveConcurrencyConfig cfg = new AdaptiveConcurrencyConfig();
        cfg.setMode(Mode.ENFORCE.name());
        cfg.setMinLimit(1);
        cfg.setMaxLimit(4);
        cfg.setInitialLimit(1);
        AdaptiveConcurrencyLimiter limiter = new AdaptiveConcurrencyLimiter("slow-client", cfg);
        AdaptiveConcurrencyPermit permit = limiter.tryAcquire(Mode.ENFORCE);
        assertNotNull(permit);
        assertEquals(1, limiter.getInFlight());

        Sinks.Empty<Void> slowClientFlush = Sinks.empty();
        MockServerWebExchange base = MockServerWebExchange.from(MockServerHttpRequest.get("/download"));
        ServerWebExchange exchange = base.mutate().response(new ServerHttpResponseDecorator(base.getResponse()) {
            private final NettyDataBufferFactory factory = new NettyDataBufferFactory(UnpooledByteBufAllocator.DEFAULT);

            @Override
            public NettyDataBufferFactory bufferFactory() {
                return factory;
            }

            @Override
            public Mono<Void> writeWith(final Publisher<? extends DataBuffer> body) {
                // Consume upstream body completely into gateway buffer, then hold downstream flush open.
                return Flux.from(body)
                        .doOnNext(DataBufferUtils::release)
                        .then(slowClientFlush.asMono());
            }
        }).build();

        Connection connection = mock(Connection.class);
        NettyInbound inbound = mock(NettyInbound.class);
        ByteBuf payload = Unpooled.copiedBuffer("small-json-body", StandardCharsets.UTF_8);
        when(connection.inbound()).thenReturn(inbound);
        when(inbound.receive()).thenReturn(ByteBufFlux.fromInbound(Mono.just(payload)));
        exchange.getAttributes().put(Constants.CLIENT_RESPONSE_CONN_ATTR, connection);
        exchange.getAttributes().put(AdaptiveConcurrencyPermit.ATTRIBUTE, permit);

        final NettyClientMessageWriter writer = new NettyClientMessageWriter();
        final Disposable sub = writer.writeWith(exchange, ex -> Mono.empty()).subscribe();

        // Upstream body already finished -> permit must be released even though slow client has not finished!
        assertTrue(permit.isReleased());
        assertEquals(0, limiter.getInFlight());

        slowClientFlush.tryEmitEmpty();
        sub.dispose();
        assertEquals(0, limiter.getInFlight());
    }
}
