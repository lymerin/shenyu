<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements. See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License. You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Opt-in latency-based adaptive upstream concurrency control

## Overview

Apache ShenYu provides an opt-in, per-gateway, per-upstream-group adaptive concurrency controller for non-streaming HTTP routes ([apache/shenyu#7930](https://github.com/apache/shenyu/issues/7930)). It protects an upstream from rising concurrency when latency degrades and recovers capacity conservatively when the upstream becomes healthy again.

This controller complements—and does not replace—the bounded HTTP connection-pool policies (`#7644` / `#7684`), named connection-pool groups (`#8194`), static Redis rate limiting (`RateLimiterPlugin`), and the built-in `UpstreamCircuitBreaker`. No second HTTP connection pool is introduced.

When omitted or set to `mode: "DISABLED"`, existing routing, retry, timeout, and forwarding behavior is completely unchanged.

## Configuration

Configure `adaptiveConcurrency` inside a Divide rule handle JSON (`DivideRuleHandle.adaptiveConcurrency`):

```json
{
  "loadBalance": "random",
  "retry": 1,
  "timeout": 3000,
  "adaptiveConcurrency": {
    "mode": "OBSERVE",
    "group": "order-service",
    "minLimit": 4,
    "maxLimit": 256,
    "initialLimit": 20,
    "samplingIntervalMillis": 1000,
    "minSamples": 20,
    "alpha": 3,
    "beta": 6,
    "backoffRatio": 0.8,
    "dropRatioThreshold": 0.05,
    "rejectStatusCode": 503,
    "probeIntervalWindows": 300
  }
}
```

| Field | Default | Constraints | Meaning |
| --- | --- | --- | --- |
| `mode` | `DISABLED` | `DISABLED`, `OBSERVE`, `ENFORCE` | `OBSERVE` computes recommended limits and metrics without rejecting traffic; `ENFORCE` rejects attempts above the current limit immediately. |
| `group` | rule-scoped (`rule:<ruleKey>`) | Optional, `<= 64` chars, `[a-zA-Z0-9._-]+` | Explicit group name shared across multiple Divide rules. Each rule retains its own `mode` and `rejectStatusCode`; group bounds are resolved deterministically by sorted rule key. |
| `minLimit` | `4` | `>= 1` | Lower bound on the dynamic concurrency limit. |
| `maxLimit` | `256` | `minLimit <= maxLimit <= 100000` | Upper bound on the dynamic concurrency limit. |
| `initialLimit` | `clamp(20, minLimit, maxLimit)` | `minLimit <= initialLimit <= maxLimit` | Safe starting limit retained during cold starts and sparse traffic. |
| `samplingIntervalMillis` | `1000` | `100 .. 60000` | Evaluation window duration in milliseconds. |
| `minSamples` | `20` | `1 .. 10000` | Minimum samples required in a window before adjusting the limit. |
| `alpha` | `3` | `>= 1` | Vegas lower estimated-queue threshold (deadband floor). |
| `beta` | `6` | `>= alpha` | Vegas upper estimated-queue threshold (deadband ceiling). |
| `backoffRatio` | `0.8` | `(0.0, 1.0)` | Multiplicative contraction factor applied on drops or severe latency spikes (`>= 2x` baseline RTT). |
| `dropRatioThreshold` | `0.05` | `(0.0, 1.0]` | Window drop fraction (5xx/429/timeout/transport error) that triggers multiplicative contraction. |
| `rejectStatusCode` | `503` | `503` or `429` | HTTP status code returned on immediate rejection in `ENFORCE` mode. |
| `probeIntervalWindows` | `300` | `0 .. 100000` | Evaluated windows between periodic baseline RTT probes (±15% deterministic per-group jitter); `0` disables probing. |

Admin validates JSON structure and semantic bounds on rule creation/update for active (`OBSERVE` / `ENFORCE`) rules. Disabled sections skip semantic validation so operators can edit unrelated rule fields safely.

## Feedback algorithm (Vegas)

Each upstream group runs a non-blocking Vegas controller:

1. **Hot path (zero blocking on Netty event loops)**:
   - `OBSERVE`: atomically increments `inFlight`, increments `would_reject` when `inFlight > limit`, and always admits the attempt.
   - `ENFORCE`: performs a lock-free CAS against `currentLimit`; if `inFlight >= currentLimit`, rejects immediately without queueing.
2. **Window evaluation (serialized after each `samplingIntervalMillis`, extending sparse windows)**:
   - **Cold start & sparse traffic**: windows with `totalSamples < minSamples` extend up to `max(10 * samplingIntervalMillis, 60s)` instead of discarding sparse windows immediately; while extended below `minSamples`, the controller retains the current limit (initially `initialLimit`), and resets if congestion or inactivity leaves the window incomplete at the extension cap.
   - **Overload / drop contraction**: if `dropCount / totalSamples >= dropRatioThreshold` (or `successCount == 0`), contracts multiplicatively (`floor(limit * backoffRatio)`, at least `-1`) without letting fast error responses lower `baseRtt`.
   - **Queueing estimate**: computes `queueSize = limit * (1 - baseRtt / avgRtt)` using `baseRtt` measured as the minimum observed healthy window-average RTT (same estimator as `avgRtt`).
   - **Deadband & conservative recovery**:
     - `queueSize > effectiveBeta`: contracts additively (or multiplicatively when `avgRtt >= 2 * baseRtt`).
     - `queueSize < effectiveAlpha` and peak utilization `>= 50%` of `limit`: grows conservatively by `max(1, round(log10(limit)))` per window, preventing idle traffic from inflating limits blindly.
     - Within `[effectiveAlpha, effectiveBeta]`: holds steady to avoid sustained oscillation.
   - **Baseline RTT protection & periodic probing**: `baseRtt` lowers immediately when a faster healthy window-average arrives and never drifts upward under normal sustained saturation. To recover from permanent upstream latency increases (for example, after a deployment or dependency shift), every `probeIntervalWindows` evaluated windows (with `±15%` deterministic per-group jitter; set `0` to disable), the controller enters a brief baseline probe (`min(minSamples, 8)` healthy samples, completing as soon as those samples finish without waiting a full `samplingIntervalMillis`). During a probe:
     - In `ENFORCE` mode, the effective concurrency cap temporarily tightens to `minLimit` while in-flight requests drain so an unloaded `baseRtt` can be measured; operators may therefore observe brief periodic `503`/`429` shedding during active probe windows when `probeIntervalWindows > 0`.
     - In `OBSERVE` mode, probes do not reject traffic or inflate `would_reject`, and groups whose observed concurrency/latency stalled at `minLimit` can re-anchor `baseRtt` upward from the probe's healthy average and recover their recommended limit cleanly.
   - All adjustments are clamped to `[minLimit, maxLimit]`.

## Measurement boundaries, streaming, and slow consumers

- **Measured interval**: upstream time-to-first-byte (TTFB) in monotonic nanoseconds. On `NettyHttpClientPlugin`, measurement starts inside the `.send(...)` callback **after** local connection-pool acquisition, excluding both local admission delay (zero, since enforcement rejects immediately) and Reactor Netty pool queue wait.
- **Outcome classification**:
  - `2xx` / `3xx`: pure upstream TTFB is captured at response headers and committed as a healthy sample when the upstream body completes cleanly.
  - `4xx` (except `429`): ignored as neutral client errors.
  - `5xx`, `429`, timeouts, mid-body upstream errors, expired-deadline body cancellations, and upstream transport errors: recorded as drops. (5xx/429 header drops remain recorded even if the client later cancels.)
  - Local gateway errors (`DataBufferLimitException`, `ResponseStatusException`) and non-deadline client cancellations: excluded from feedback samples.
- **Permit lifetime & slow consumers**: permits are released **exactly once** when the owned upstream body completes/cancels (for `NettyClientMessageWriter` and subscribed `WebClientPlugin` bodies, including detached `WebClientMessageWriter.clean()` body drains so permits do not release while upstream transport is still draining) or on terminal completion/error/cancellation when no body drain is owned. Small/medium responses buffered in the gateway release upstream permits immediately once the upstream finishes transmitting, even while a slow downstream client drains its buffer. Large bulk downloads that backpressure the upstream connection should use a dedicated `group` (or disable adaptive control and rely on `#8194` `poolGroup` isolation) so they cannot starve interactive APIs.
- **Streaming exclusion (MVP scope)**: WebSocket routes bypass Divide/HttpClient. Request headers such as `Accept: text/event-stream` do **not** bypass admission (preventing header-based bypasses and covering MCP/LLM JSON clients that advertise `text/event-stream`). Instead, streaming classification happens on the upstream response: non-failover `text/event-stream` or `application/x-ndjson` responses skip RTT sampling and release their permit immediately at response header arrival (5xx failover responses are handled as retries before streaming classification). Long-lived SSE/WebSocket/AI stream occupancy requires a dedicated policy.

## Interactions with retries, circuit breakers, and horizontal scaling

- **Retries & failover**: admission runs per actual upstream attempt. Failed attempts release their permit immediately before retry backoff begins, so backoff waits do not occupy permits and overloaded upstreams shed retry storms. Local `AdaptiveConcurrencyRejectedException` rejections are never retried.
- **Built-in `UpstreamCircuitBreaker` & `AdaptiveLoadBalancer`**: local concurrency rejections do not increment or reset `UpstreamCircuitBreaker` failure counts and do not penalize `AdaptiveLoadBalancer` node scores. If an initial upstream attempt genuinely fails and a subsequent failover attempt hits local concurrency rejection, the initial upstream's failure is still preserved for both `UpstreamCircuitBreaker` and `AdaptiveLoadBalancer`. Exclusive `HALF_OPEN_PROBE` recovery probes bypass `ENFORCE` rejection (running in `OBSERVE` mode) so local load shedding cannot starve circuit-breaker recovery.
- **Horizontal scaling (multi-replica caveat)**: limits are strictly **per gateway replica**, not a cluster-wide hard quota. If $N$ gateway replicas each configure `maxLimit = M`, aggregate upstream concurrency can reach $N \times M$. Budget `minLimit`, `initialLimit`, and `maxLimit` against upstream capacity divided by replica count.

## Observability

When `shenyu-plugin-metrics` exports Prometheus metrics, `AdaptiveConcurrencyMetricsCollector` exposes bounded series capped to at most 64 explicit group labels (explicit named groups are prioritized ahead of implicit `rule:<ruleKey>` groups, with any excess aggregated into `group="__overflow__"`):

- `shenyu_adaptive_concurrency_limit{group}` (Gauge)
- `shenyu_adaptive_concurrency_inflight{group}` (Gauge)
- `shenyu_adaptive_concurrency_base_rtt_millis{group}` (Gauge)
- `shenyu_adaptive_concurrency_decisions_total{group,outcome}` (Counter: `admitted`, `rejected`, `would_reject`)
- `shenyu_adaptive_concurrency_adjustments_total{group,direction}` (Counter: `increase`, `decrease`)

Recommended rollout: start in `OBSERVE` mode, verify `shenyu_adaptive_concurrency_limit` and `would_reject` under production traffic, then switch to `ENFORCE`.

## Reproducible comparison benchmark (#7650)

An opt-in loopback benchmark (`AdaptiveConcurrencyBenchmark` in `shenyu-plugin-httpclient`, outside default builds and runtime) compares bounded connection pooling, static concurrency limiting, `OBSERVE` mode, and `ENFORCE` Vegas control across a 3-phase workload (32 workers, upstream capacity 8, 3s healthy at 5ms → 3s degraded at 40ms → 3s recovering at 5ms; sampling interval 500ms, `minSamples=15`, `minLimit=4`, `maxLimit=40`, `initialLimit=16`):

```bash
./mvnw -pl shenyu-plugin/shenyu-plugin-httpclient -am test \
  -Dtest=AdaptiveConcurrencyBenchmark \
  -Dshenyu.adaptive.concurrency.benchmark=true \
  -Dsurefire.failIfNoSpecifiedTests=false
```

Observed local results (Windows, JDK 17, same-host loopback; relative comparison only, not a production capacity claim):

| Scenario | Successful Requests | Successful RPS | Rejected | Rejection Rate | Successful Req p50 (ms) | All-Req p99 incl. Fast Rejects (ms) | Max Upstream Waiters | Final Limit | Heap Used (MB) | Process CPU (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bounded_pool_only` | 8,457 | 934.5 | 0 | 0.0% | 24.15 | 188.18 | 27 | n/a | 42.5 | 9,829 |
| `static_limit_8` | 5,727 | 627.0 | 277,847 | 98.0% | 7.01 | 7.13 | 8 | 8 | 489.7 | 190,375 |
| `adaptive_observe` | 8,495 | 939.5 | 0 | 0.0% | 24.08 | 187.29 | 26 | 4 | 1,058.8 | 4,157 |
| `adaptive_vegas_enforce` | 4,272 | 467.0 | 376,046 | 98.9% | 7.66 | 6.16 | 10 | 5 | 497.4 | 194,453 |

*(Note: `Successful Req p50` measures full successful `plugin.execute(...).block(...)` duration including local processing and body drain; `All-Req p99` includes fast rejections—re-running `AdaptiveConcurrencyBenchmark` also reports `ok_p99_ms` separately from `all_p99_ms`.)*

**Gains and tradeoffs reported candidly:**
- **Observe-only parity**: `adaptive_observe` matched `bounded_pool_only` in throughput (`939.5` vs `934.5` RPS) and p99 (`187.29` vs `188.18` ms) with zero rejections while tightening its recommended limit to `4` under congestion.
- **Queue & successful-request latency protection**: `adaptive_vegas_enforce` reduced successful-request p50 from `24.15 ms` to `7.66 ms` and peak upstream waiters from `27` to `10` (note that `all_p99_ms = 6.16 ms` reflects the high share of fast rejections in the closed-loop run and should not be read as successful-only p99).
- **Regressions / tradeoffs**:
  - Conservative recovery (`final_limit = 5` after a short 3s recovery phase vs static `8`) yielded lower total successful throughput (`467.0` RPS) than both unbounded queueing (`934.5` RPS at 188ms p99) and an oracle static limit tuned to the exact upstream capacity (`627.0` RPS).
  - In a closed-loop benchmark where workers immediately retry on fast `503` rejection, fast rejection generates very high rejection volume (`376k` in 9s), increasing gateway CPU and allocation cost compared to sleeping on slow responses; production traffic with fixed arrival rates or client backoff does not spin at closed-loop rates, but operators should size gateway CPU for expected rejection traffic.
