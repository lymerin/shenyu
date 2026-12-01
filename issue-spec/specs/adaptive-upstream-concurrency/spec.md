# adaptive-upstream-concurrency

## Purpose

Define the durable behavior contract for opt-in latency-based adaptive upstream concurrency control on non-streaming HTTP routes ([apache/shenyu#7930](https://github.com/apache/shenyu/issues/7930)).

Proposal Issues:
- https://github.com/apache/shenyu/issues/7930

## Requirements

### Requirement: Opt-in per-upstream-group Vegas concurrency control

ShenYu MUST provide an opt-in, per-gateway, per-upstream-group latency-feedback concurrency controller configured on Divide rules (`DivideRuleHandle.adaptiveConcurrency`) without introducing a second HTTP connection pool or changing disabled/legacy routes.

#### Scenario: Disabled and observe-only routing parity

- **WHEN** `adaptiveConcurrency` is absent or `mode` is `DISABLED`
- **THEN** ShenYu MUST preserve existing HTTP routing, retry, timeout, and pool behavior with zero admission overhead
- **WHEN** `mode` is `OBSERVE`
- **THEN** ShenYu MUST compute the recommended Vegas limit and record bounded decision metrics (`admitted`, `would_reject`) without rejecting traffic, even when another rule sharing the same `group` uses `ENFORCE`

#### Scenario: Enforcement admission and bounded Vegas feedback

- **WHEN** `mode` is `ENFORCE` and live in-flight attempts reach the current dynamic limit
- **THEN** ShenYu MUST reject additional non-streaming HTTP attempts immediately with the configured overload status (`503` default or `429`), MUST NOT block Netty event-loop threads, MUST NOT retry the local rejection, MUST NOT trip or reset `UpstreamCircuitBreaker` or penalize `AdaptiveLoadBalancer` on that local rejection, and MUST still preserve any prior genuine initial-upstream failure before a locally rejected failover attempt
- **WHEN** sufficient latency samples (`>= minSamples`) are collected (extending sparse windows up to `max(10 * samplingIntervalMillis, 60s)` instead of discarding them)
- **THEN** ShenYu MUST maintain `baseRtt` using the same healthy window-average estimator as `avgRtt`, tighten the limit on queueing latency growth or upstream drops (5xx/429/timeout/mid-body errors/expired-deadline cancellations/transport errors), recover conservatively when unloaded latency returns, keep the limit within `[minLimit, maxLimit]`, retain `initialLimit` at cold start, and prevent upward baseline-RTT drift during sustained saturation while allowing periodic Envoy-style baseline probing (`probeIntervalWindows`, default `300`, `0` disables, `±15%` jitter, `min(minSamples, 8)` probe samples) that exits immediately upon collecting probe samples and lets `OBSERVE`-only groups recover from permanent latency increases without false `would_reject` spikes

#### Scenario: Exact-once permit ownership, measurement boundaries, and streaming exclusion

- **WHEN** an attempt is admitted
- **THEN** ShenYu MUST measure upstream TTFB starting after local connection-pool acquisition (for Netty) and excluding local admission/retry-backoff delay, commit healthy TTFB on clean body completion while recording mid-body upstream errors or expired-deadline cancellations as drops, exclude 4xx client errors (except 429), local gateway errors, and non-deadline client cancellations from feedback samples, and release the permit exactly once when the owned upstream body completes/cancels (including detached `WebClient` cleanup drains) or on terminal completion/error/cancellation when no body drain is owned
- **WHEN** a rule is updated or removed or a selector is removed
- **THEN** ShenYu MUST update shared group limits deterministically without stranding live permits and MUST evict unused group controllers when no bound rules remain
- **WHEN** a request traverses WebSocket routing OR an HTTP response returns non-failover `text/event-stream` or `application/x-ndjson` headers (without relying on request-side `Accept: text/event-stream` admission bypass)
- **THEN** ShenYu MUST exclude the streaming response from non-streaming latency sampling and release its permit at response header arrival

#### Scenario: Bounded observability and multi-replica scope

- **WHEN** Prometheus metrics are scraped from the gateway exporter
- **THEN** ShenYu MUST expose limit, in-flight, baseline RTT, decision counts, and adjustment counts with cardinality capped to at most 64 groups (prioritizing explicit named groups ahead of implicit `rule:<ruleKey>` groups, with excess aggregated into `__overflow__`), and MUST document that limits are per gateway replica rather than a cluster-wide hard quota
