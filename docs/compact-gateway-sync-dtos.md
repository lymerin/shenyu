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

# Compact Gateway Sync DTOs: Field Audit and Multi-Channel Benchmark

This document accompanies [#7832](https://github.com/apache/shenyu/issues/7832).
It publishes the audited field-to-consumer inventory for `DiscoverySyncData` and
`DiscoveryUpstreamData`, summarizes multi-channel compatibility semantics, and
records reproducible 1k/10k+ benchmark evidence comparing the legacy full DTO
wire format with `DiscoverySyncPayload`.

## 1. Field-to-Consumer Inventory

### 1.1 `DiscoverySyncData` (outer discovery selector envelope)

| Field | Compact wire (`UPDATE`/`CREATE`/`REFRESH`/`MYSELF`) | Compact wire (`DELETE`, WebSocket) | Built-in gateway consumers (verified on `b57a5b077`) | External / legacy contract notes |
| --- | --- | --- | --- | --- |
| `selectorId` | Kept | Kept | `AbstractDiscoveryUpstreamDataHandler.java:40-43,56-59` (cache key for `divide`, `grpc`, `websocket`); `TcpUpstreamDataHandler.java:54,70-71` (`UpstreamProvider.registerSelector` / lookup); `AbstractWasmDiscoveryHandler.java:65`; all `AbstractPathDataSyncService` / `AbstractNodeDataSyncService` subscribers | Required identity key across all handlers and deletion keys (`DiscoveryUpstreamKey`). |
| `pluginName` | Kept | Kept | `CommonDiscoveryUpstreamDataSubscriber.java:40-54` (routes update/delete to concrete `DiscoveryUpstreamDataHandler` via `handlerMap`); `AbstractWasmDiscoveryHandler.java:64` | Required handler dispatch key. |
| `selectorName` | Kept | Kept | `TcpUpstreamDataHandler.java:47-55,72` (TCP `UpstreamProvider` and `TcpBootstrapFactory` cache key); `AbstractWasmDiscoveryHandler.java:66` | Required for TCP routing and delete fallback; not a display-only label. |
| `namespaceId` | Kept | Kept | `DivideUpstreamDataHandler.java:65` (evidence & namespace-scoped upstream submission); Admin namespace routing (`WebsocketCollector`, `AbstractDataChangedListener`, `AbstractPathDataChangedListener`, `AbstractNodeDataChangedListener`) | Preserved on the outer object so namespace context is never lost. |
| `upstreamDataList` | Kept (projected to `UpstreamPayload`; empty list preserved as `[]`) | Omitted (`null`, excluded via `@JsonInclude(NON_NULL)`) | `AbstractDiscoveryUpstreamDataHandler.java:44`; `TcpUpstreamDataHandler.java:52` (`refreshCache` treats empty list as clearing all upstreams); `AbstractWasmDiscoveryHandler.java:42-46` | Empty list retains authoritative clearing semantics on `UPDATE`/`REFRESH`/`MYSELF`. `DELETE` handlers consume only `DiscoveryUpstreamKey` (`pluginName`, `selectorId`, `selectorName`), so omitting `upstreamDataList` on WebSocket `DELETE` avoids transmitting upstream arrays. |
| `discoveryHandlerId` | **Omitted** | **Omitted** | None in `shenyu-plugin-*`, `shenyu-sync-data-*`, or `shenyu-protocol-*` | Admin DB/binding identifier only. External plugins or WASM guests that inspect `discoveryHandlerId` via raw `DiscoverySyncData` MUST keep `compact-discovery-payload=false` until updated. |

### 1.2 `DiscoveryUpstreamData` (per-upstream entry inside `upstreamDataList`)

| Field | Compact wire | Built-in gateway consumers (verified on `b57a5b077`) | External / legacy contract notes |
| --- | --- | --- | --- |
| `protocol` | Kept | `DivideUpstreamDataHandler.java:84`; `GrpcDiscoveryUpstreamDataHandler.java:68`; `WebSocketUpstreamDataHandler.java:53`; `DefaultConnectionConfigProvider.java:59,74` (TCP URI construction) | Required upstream transport scheme. |
| `url` | Kept | `DivideUpstreamDataHandler.java:85`; `GrpcDiscoveryUpstreamDataHandler.java:69`; `WebSocketUpstreamDataHandler.java:54`; `UpstreamProvider.java:122-123`; `ActivityConnectionObserver.java:101`; `DefaultConnectionConfigProvider.java:56,74` | Required endpoint host:port identity. |
| `status` | Kept | `DivideUpstreamDataHandler.java:92`; `GrpcDiscoveryUpstreamDataHandler.java:71`; `WebSocketUpstreamDataHandler.java:60`; `DefaultConnectionConfigProvider.java:57` (`0 == status` means enabled) | Required manual enable/disable flag. |
| `weight` | Kept | `DivideUpstreamDataHandler.java:86`; `GrpcDiscoveryUpstreamDataHandler.java:70`; `WebSocketUpstreamDataHandler.java:55`; `DefaultConnectionConfigProvider.java:58` | Required load-balancer weight. |
| `props` | Kept (opaque JSON string) | `DivideUpstreamDataHandler.java:81`; `GrpcDiscoveryUpstreamDataHandler.java:66`; `WebSocketUpstreamDataHandler.java:51`; `DefaultConnectionConfigProvider.java:60` (`warmupTime`, gray, health-check and plugin metadata) | Kept opaque without schema assumptions so plugin-specific keys remain intact. |
| `dateCreated` | Kept (`@JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")`) | `DivideUpstreamDataHandler.java:93`; `GrpcDiscoveryUpstreamDataHandler.java:72`; `WebSocketUpstreamDataHandler.java:61`; `DefaultConnectionConfigProvider.java:61` (unboxed `dp.getDateCreated().getTime()`) | Required for load-balancer warmup timestamps and TCP connection config; dropping it resets timestamps or causes NPE in TCP. |
| `id` | **Omitted** | None in built-in gateway handlers | Admin primary key. External plugins/WASM guests relying on `id` must opt out. |
| `dateUpdated` | **Omitted** | None in built-in gateway handlers | Admin update timestamp. Omitting it also prevents metadata-only `dateUpdated` churn from changing the compact HTTP MD5 or waking parked compact long-polling clients. |
| `discoveryHandlerId` | **Omitted** | None in built-in gateway handlers | Admin foreign key to `discovery_handler`. |
| `namespaceId` | **Omitted** | None in built-in gateway handlers (outer `DiscoverySyncData.namespaceId` is preserved) | Avoids repeating the enclosing namespace UUID on every upstream row. External plugins/WASM guests reading per-row `upstream.getNamespaceId()` instead of `discoverySyncData.getNamespaceId()` must opt out. |

### 1.3 Intentionally Deferred Non-Discovery Groups

`SelectorData` and `RuleData` are **not** projected in `#7832`:

- `SelectorData.pluginId` is read by `LogCollectConfigUtils.java:119` for global logging-sampler fallback.
- `RuleData.name` is read by `McpServerPluginDataHandler.java:172,256` as the default MCP tool name.
- `SelectorData.beforeConditionList` / `RuleData.beforeConditionDataList` require separate cache-invalidation and legacy gateway audits before trimming.

Internal Admin contracts (`DataChangedEvent`, `ClusterDataChangedEventForwarder`, Admin DB services) are untouched, and `DiscoverySyncPayload.from(...)` / `forDelete(...)` never mutate shared `DiscoverySyncData` or `DiscoveryUpstreamData` instances. Compact wire round-trips through the real built-in handlers (`DivideUpstreamDataHandlerTest`, `GrpcDiscoveryUpstreamDataHandlerTest`, `WebSocketUpstreamDataHandlerTest`, `TcpUpstreamDataHandlerTest`) verify preserved warmup timestamps (`dateCreated`), opaque `props`, TCP `selectorName` routing, and compact `DELETE` eviction.

## 2. Multi-Channel Rollout and Compatibility Matrix

| Sync channel | Admin flag (default `false`) | Gateway negotiation / requirement | Mixed legacy + compact fleet |
| --- | --- | --- | --- |
| WebSocket (V1, V2 `MYSELF_SYNC_V2`, `DELETE`) | `shenyu.sync.websocket.compact-discovery-payload` | Opt-in `shenyu.sync.websocket.compact-discovery-payload: true` advertises `X-Shenyu-Discovery-Payload: compact-v1` on handshake | Supported per connection in the same namespace; unused variants are not serialized |
| HTTP long-polling (`/configs/fetch`, `/configs/listener`) | `shenyu.sync.http.compact-discovery-payload` | Opt-in `shenyu.sync.http.compact-discovery-payload: true` sends `X-Shenyu-Discovery-Payload: compact-v1` | Supported per request via representation-isolated `ConfigDataCache`/MD5 and per-client `DataChangeTask` wakeup; `/configs/fetch` echoes `X-Shenyu-Discovery-Payload: compact-v1` when Admin serves compact payloads, and `HttpSyncDataService` remembers per-Admin representation stamps so rolling toggles between legacy and compact Admins converge without 5s reload loops |
| Registry (`zookeeper`, `etcd`, `nacos`, `apollo`) | `shenyu.sync.<channel>.compact-discovery-payload` | Built-in gateways decode compact JSON into `DiscoverySyncData` with identical paths/keys and no gateway config change | Shared registry store — opt-in applies fleet-wide after auditing external plugins/WASM guests |

Rollback on any channel requires only setting `compact-discovery-payload: false` and reconnecting/resynchronizing. During a rolling Admin enablement or rollback over HTTP long-polling, gateways automatically isolate polling stamps per Admin node based on whether `/configs/fetch` echoes `X-Shenyu-Discovery-Payload: compact-v1`, avoiding repeated 5-second reload loops while Admin flags temporarily differ.

## 3. Reproducible Multi-Channel Benchmark

`CompactDiscoveryPayloadBenchmark` (`shenyu-admin/src/test/java/org/apache/shenyu/admin/listener/CompactDiscoveryPayloadBenchmark.java`) is an opt-in, zero-new-dependency benchmark outside default Surefire `*Test` naming and additionally gated by `-Dshenyu.compact.discovery.benchmark=true`.

### 3.1 Command

Run from repository root (PowerShell 5.1; omit quotes around `-D` arguments only in POSIX shells if desired):

```powershell
.\mvnw.cmd -pl shenyu-admin -am test `
  -D"test=CompactDiscoveryPayloadBenchmark" `
  -D"surefire.failIfNoSpecifiedTests=false" `
  -D"shenyu.compact.discovery.benchmark=true" `
  -D"jacoco.skip=true" `
  -D"argLine=-Xms1g -Xmx1g"
```

Optional overrides: `-Dshenyu.benchmark.warmup=3`, `-Dshenyu.benchmark.iterations=5`, `-Dshenyu.benchmark.samples=3`, `-Dshenyu.benchmark.output=...`.

### 3.2 Measurement Boundary and Methodology

- **What is measured**:
  - `websocket-v1-update`: Admin `WebsocketData` Gson serialization → Gateway Gson parse & `fromList(..., DiscoverySyncData.class)` → in-memory `ConcurrentHashMap` apply.
  - `websocket-v2-myself`: Admin `WebsocketSyncFrameV2` (`GsonUtils.getGson().toJsonTree(data)`) Gson serialization → Gateway V2 unwrap & decode → apply.
  - `websocket-v1-delete`: Admin `DELETE` `WebsocketData` (`DiscoverySyncData` vs `DiscoverySyncPayload.forDelete`) → Gateway decode → selector removal.
  - `http-fetch`: Admin `HttpLongPollingDataChangedListener.fetchDiscoveryConfig(ns, compact)` (pre-populated via `updateDiscoveryUpstreamDataCache`, exercising legacy Gson re-parse vs compact cached immutable snapshot) → Jackson `ObjectMapper` (configured with `TimeZone.getDefault()` matching Admin's production timezone) `ShenyuAdminResult` serialization → Gateway Gson decode → apply.
  - `registry-path`: Admin `AbstractPathDataChangedListener.onDiscoveryUpstreamChanged` per-selector Gson serialization → Gateway per-node Gson decode → apply.
  - `lookup_p50_ns` / `lookup_p99_ns` / `lookup_max_ns`: A concurrent reader thread continuously performs hot-path selector/upstream lookups against the live `ConcurrentHashMap` throughout each timed sample window, recording **every** observation in a zero-allocation multi-tier latency histogram (100 ns buckets up to 100 µs, 10 µs up to 10 ms, 1 ms up to 1 s, plus exact max) so no GC or application pauses are dropped.
- **Isolation & verification**: UTF-8 byte counts and GZIP compressed byte counts are computed **outside** the timed loop so compression cost does not contaminate wall, CPU, allocation, or GC counters. Sample order alternates `legacy`/`compact` across 3 samples (5 iterations/sample after 3 warmup iterations) with explicit `System.gc()` outside timed windows. Non-DELETE samples initialize the cache with a distinct placeholder generation and assert every selector and every upstream (`protocol`, `url`, `status`, `weight`, `props`, and exact `dateCreated`) matches the fixture after application (and `DELETE` samples assert an empty cache).
- **What is NOT measured / NOT claimed**: This is an in-process benchmark without real TCP sockets, ZooKeeper/Etcd/Nacos/Apollo broker I/O, or a deployed multi-process WebFlux gateway handling live HTTP business traffic. Full deployed business-request p99 during sync remains out of scope for unit-level Maven execution; concurrent lookup p99/max here reflects in-memory `ConcurrentHashMap` read contention under sync/apply allocation pressure only, and `DELETE` lookup figures include cache misses as entries are evicted. Do not extrapolate wire byte reduction ratios into universal business-request latency claims. On Windows, JDK thread CPU time is quantized (~15.6 ms ticks), so very short batches (e.g., compact `DELETE`) can report `0 ms` CPU.

### 3.3 Recorded Run Environment

- **Revision**: `b57a5b077` (`7832-pr3`, built on `upstream/master` `fe09d2262`)
- **JDK**: `21.0.12+8-LTS` (`TimeZone=Asia/Shanghai`)
- **OS / Hardware**: `Windows 11 amd64`, `28` logical processors
- **JVM flags**: `-Xms1g -Xmx1g`
- **Settings**: `warmup=3`, `iterations=5`, `samples=3`
- **Raw CSV**: `shenyu-admin/target/compact-discovery-payload-benchmark.csv`

### 3.4 Measured Results (10,000 upstreams / 1,000 selectors)

Values show `legacy → compact (delta)` using the median across 3 samples; wall time additionally shows `[min–max]` repeat-run range.

#### Small `props` (35 chars: `{"warmupTime":"10","status":"true"}`)

| Channel | JSON bytes | Gzip bytes | Wall ms/iter (med [min–max]) | CPU ms/iter (med) | Alloc MB/iter (med) | GC count (3 samples) | Concurrent lookup p99 / max (med) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `websocket-v1-update` | 3,344,264 → 1,777,264 (**-46.9%**) | 84,729 → 38,656 (**-54.4%**) | 59.3 [58.0–61.3] → 34.8 [34.7–37.0] (**-41.3%**) | 59.4 → 37.5 | 86.69 → 53.71 (**-38.0%**) | 0 → 0 | 300 ns (176.6 µs) → 200 ns (112.3 µs) |
| `websocket-v2-myself` | 3,344,340 → 1,777,340 (**-46.9%**) | 84,808 → 38,733 (**-54.3%**) | 62.2 [59.7–62.6] → 35.9 [35.2–37.1] (**-42.3%**) | 56.3 → 37.5 | 94.71 → 59.23 (**-37.5%**) | 0 → 0 | 300 ns (160.0 µs) → 200 ns (130.3 µs) |
| `websocket-v1-delete` | 3,344,264 → 143,084 (**-95.7%**) | 84,727 → 5,943 (**-93.0%**) | 58.6 [55.8–61.2] → 2.0 [2.0–2.2] (**-96.5%**) | 56.3 → 3.1 | 86.72 → 2.39 (**-97.2%**) | 0 → 0 | 200 ns (175.7 µs) → 200 ns (15.4 µs) |
| `http-fetch` | 3,344,319 → 1,777,319 (**-46.9%**) | 84,767 → 38,686 (**-54.4%**) | 88.0 [82.7–88.5] → 36.7 [36.6–36.9] (**-58.3%**) | 84.4 → 34.4 | 120.58 → 53.70 (**-55.5%**) | 0 → 0 | 300 ns (245.6 µs) → 200 ns (140.4 µs) |
| `registry-path` | 3,343,180 → 1,776,180 (**-46.9%**) | 356,907 → 277,683 (**-22.2%**) | 36.4 [33.9–37.7] → 20.9 [19.1–21.0] (**-42.4%**) | 37.5 → 21.9 | 52.59 → 32.98 (**-37.3%**) | 0 → 0 | 300 ns (108.6 µs) → 200 ns (109.7 µs) |

#### Large `props` (512 chars — opaque metadata retained intact)

| Channel | JSON bytes | Gzip bytes | Wall ms/iter (med [min–max]) | CPU ms/iter (med) | Alloc MB/iter (med) | GC count (3 samples) | Concurrent lookup p99 / max (med) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `websocket-v1-update` | 8,154,264 → 6,587,264 (**-19.2%**) | 115,026 → 61,248 (**-46.8%**) | 107.9 [105.5–108.3] → 79.1 [73.4–79.6] (**-26.7%**) | 106.3 → 78.1 | 151.61 → 127.66 (**-15.8%**) | 0 → 0 | 300 ns (124.8 µs) → 300 ns (166.5 µs) |
| `websocket-v2-myself` | 8,154,340 → 6,587,340 (**-19.2%**) | 115,105 → 61,328 (**-46.7%**) | 100.7 [97.9–100.9] → 77.2 [74.9–79.2] (**-23.3%**) | 96.9 → 78.1 | 159.63 → 133.17 (**-16.6%**) | 0 → 0 | 300 ns (181.4 µs) → 300 ns (147.0 µs) |
| `websocket-v1-delete` | 8,154,264 → 143,084 (**-98.2%**) | 115,024 → 5,943 (**-94.8%**) | 106.3 [95.1–113.1] → 1.8 [1.8–2.0] (**-98.3%**) | 103.1 → 3.1 | 151.64 → 2.39 (**-98.4%**) | 0 → 0 | 200 ns (209.4 µs) → 200 ns (7.7 µs) |
| `http-fetch` | 8,154,319 → 6,587,319 (**-19.2%**) | 115,059 → 61,278 (**-46.7%**) | 147.1 [145.3–150.3] → 76.9 [76.4–79.7] (**-47.7%**) | 146.9 → 75.0 | 209.08 → 127.86 (**-38.8%**) | **3 → 0** | 300 ns (291.4 µs) → 200 ns (166.5 µs) |
| `registry-path` | 8,153,180 → 6,586,180 (**-19.2%**) | 413,569 → 330,982 (**-20.0%**) | 55.6 [55.2–57.5] → 41.3 [39.2–41.6] (**-25.6%**) | 56.3 → 40.6 | 85.17 → 70.11 (**-17.7%**) | 0 → 0 | 300 ns (188.9 µs) → 300 ns (170.5 µs) |

### 3.5 Measured Results (1,000 upstreams / 100 selectors)

#### Small `props` (35 chars)

| Channel | JSON bytes | Gzip bytes | Wall ms/iter (med [min–max]) | Alloc MB/iter (med) | Concurrent lookup p99 / max (med) |
| --- | --- | --- | --- | --- | --- |
| `websocket-v1-update` | 333,752 → 177,052 (**-47.0%**) | 8,865 → 4,187 (**-52.8%**) | 14.1 [13.5–18.1] → 9.0 [7.4–10.0] (**-36.0%**) | 9.26 → 5.73 (**-38.1%**) | 200 ns (66.8 µs) → 200 ns (131.8 µs) |
| `websocket-v2-myself` | 333,828 → 177,128 (**-46.9%**) | 8,932 → 4,252 (**-52.4%**) | 19.7 [8.4–23.7] → 12.4 [5.0–13.4] (**-36.8%**) | 10.01 → 6.23 (**-37.8%**) | 200 ns (163.2 µs) → 200 ns (31.2 µs) |
| `websocket-v1-delete` | 333,752 → 14,384 (**-95.7%**) | 8,864 → 741 (**-91.6%**) | 7.5 [6.5–8.1] → 0.3 [0.3–0.4] (**-95.6%**) | 9.11 → 0.26 (**-97.1%**) | 200 ns (73.1 µs) → 200 ns (9.0 µs) |
| `http-fetch` | 333,807 → 177,107 (**-46.9%**) | 8,907 → 4,225 (**-52.6%**) | 12.5 [12.1–21.8] → 8.4 [4.3–9.9] (**-32.4%**) | 12.27 → 5.43 (**-55.8%**) | 200 ns (51.8 µs) → 200 ns (68.7 µs) |
| `registry-path` | 333,568 → 176,868 (**-47.0%**) | 35,541 → 27,626 (**-22.3%**) | 4.4 [4.4–4.6] → 2.8 [2.8–2.8] (**-37.0%**) | 5.26 → 3.30 (**-37.2%**) | 200 ns (19.4 µs) → 200 ns (14.3 µs) |

#### Large `props` (512 chars)

| Channel | JSON bytes | Gzip bytes | Wall ms/iter (med [min–max]) | Alloc MB/iter (med) | Concurrent lookup p99 / max (med) |
| --- | --- | --- | --- | --- | --- |
| `websocket-v1-update` | 814,752 → 658,052 (**-19.2%**) | 11,979 → 6,593 (**-45.0%**) | 11.3 [10.3–14.0] → 8.0 [7.7–11.6] (**-29.4%**) | 16.06 → 13.67 (**-14.9%**) | 200 ns (77.6 µs) → 200 ns (27.9 µs) |
| `websocket-v2-myself` | 814,828 → 658,128 (**-19.2%**) | 12,051 → 6,663 (**-44.7%**) | 10.3 [10.2–11.2] → 8.0 [7.6–8.1] (**-22.2%**) | 16.86 → 14.22 (**-15.7%**) | 200 ns (18.2 µs) → 200 ns (19.0 µs) |
| `websocket-v1-delete` | 814,752 → 14,384 (**-98.2%**) | 11,977 → 741 (**-93.8%**) | 9.9 [9.4–10.1] → 0.2 [0.2–0.3] (**-97.6%**) | 16.06 → 0.26 (**-98.4%**) | 200 ns (16.7 µs) → 200 ns (0.5 µs) |
| `http-fetch` | 814,807 → 658,107 (**-19.2%**) | 12,026 → 6,637 (**-44.8%**) | 14.8 [14.6–15.2] → 8.1 [8.1–8.2] (**-45.2%**) | 21.31 → 13.24 (**-37.9%**) | 200 ns (77.1 µs) → 200 ns (27.7 µs) |
| `registry-path` | 814,568 → 657,868 (**-19.2%**) | 41,233 → 33,007 (**-20.0%**) | 5.9 [5.6–7.0] → 4.2 [4.2–4.8] (**-27.5%**) | 8.51 → 7.02 (**-17.6%**) | 200 ns (75.5 µs) → 200 ns (7.8 µs) |

### 3.6 Takeaways

1. **Small vs. large `props` behavior**: With small `props` (35 chars), raw Discovery JSON drops by **46.9–47.0%** (and Gzip by **52.4–54.4%** on bulk channels); with large opaque `props` (512 chars), raw JSON reduction narrows to **19.2%** because opaque plugin metadata is intentionally preserved.
2. **`DELETE` savings dominate at any `props` size**: Omitting `upstreamDataList` on compact WebSocket `DELETE` cuts wire bytes by **95.7–98.2%**, allocation by **97.1–98.4%**, and end-to-end wall time by **95.6–98.3%**.
3. **HTTP `/configs/fetch` benefits compound**: Combining compact projection with cached immutable `DiscoverySyncPayload` snapshots on `ConfigDataCache` (eliminating per-request Gson re-parsing) cuts end-to-end 10k `http-fetch` wall time by **58.3%** (small `props`) / **47.7%** (large `props`) and eliminates all 3 GC cycles observed under legacy 10k large-`props` fetches.
4. **Concurrent lookup stability & measurement boundary**: Full-window concurrent in-memory `ConcurrentHashMap` lookup p99 stayed at **200–300 ns** across all runs, with observed tail max dropping from `245.6 µs` / `291.4 µs` to `140.4 µs` / `166.5 µs` on 10k `http-fetch`; deployed multi-process gateway HTTP business-request p99 requires a separate live-cluster benchmark and is not extrapolated from these in-process numbers.
