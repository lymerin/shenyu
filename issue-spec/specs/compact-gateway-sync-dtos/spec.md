# compact-gateway-sync-dtos

## Purpose

Define the long-lived behavior contract for compact gateway configuration synchronization payloads (#7832).

## Requirements

### Requirement: Share compact Discovery projection across sync channels with WebSocket V2 and compact delete support

`DiscoverySyncPayload` MUST live in `shenyu-common` so all Admin-to-gateway synchronization channels reuse one typed projection without mutating shared `DiscoverySyncData` instances or running extra JSON parse/delete/serialize round trips. It MUST omit `discoveryHandlerId` and per-upstream `id`, `dateUpdated`, `discoveryHandlerId`, and repeated `namespaceId`, while preserving `selectorId`, `pluginName`, `selectorName`, outer `namespaceId`, `dateCreated` (formatted consistently as `yyyy-MM-dd HH:mm:ss` for both Gson and Jackson), `protocol`, `url`, `status`, `weight`, opaque `props`, and empty `upstreamDataList` clearing semantics.

#### Scenario: Structured initial WebSocket sync with negotiated Discovery representation

- **WHEN** a WebSocket gateway advertises `MYSELF_SYNC_V2` and optionally `X-Shenyu-Discovery-Payload: compact-v1`, and Admin enables `shenyu.sync.websocket.compact-discovery-payload`
- **THEN** initial `DISCOVER_UPSTREAM` synchronization embeds the negotiated representation directly inside `WebsocketSyncFrameV2` without string-escaping the inner payload, while non-compact sessions receive the full legacy payload

#### Scenario: Compact WebSocket DELETE payload

- **WHEN** a `DISCOVER_UPSTREAM` `DELETE` event is sent to a `compact-v1` WebSocket session
- **THEN** the compact payload omits `upstreamDataList` and retains `selectorId`, `pluginName`, `selectorName`, and `namespaceId` so gateway deletion handlers remove upstreams without transmitting upstream lists, while legacy sessions still receive the full payload

### Requirement: Negotiate compact Discovery payloads over HTTP long-polling with representation-isolated MD5 caches

HTTP long-polling MUST support per-request capability negotiation using `X-Shenyu-Discovery-Payload: compact-v1`, gated behind opt-in `shenyu.sync.http.compact-discovery-payload` (default `false`) on both Admin and gateway. Admin MUST maintain a representation-isolated `ConfigDataCache` and MD5 for compact Discovery snapshots so mixed legacy and compact gateways in the same namespace converge without refresh storms, and MUST avoid re-parsing cached JSON on `/configs/fetch`.

#### Scenario: Mixed legacy and compact HTTP gateways in one namespace

- **WHEN** Admin enables `shenyu.sync.http.compact-discovery-payload` and serves both legacy HTTP gateways (no header) and compact gateways (`X-Shenyu-Discovery-Payload: compact-v1`) on `/configs/fetch` and `/configs/listener`
- **THEN** legacy gateways receive full `DiscoverySyncData` with legacy MD5 and compact gateways receive `DiscoverySyncPayload` with compact MD5, each matching its own MD5 on subsequent polls without refresh loops, and metadata-only updates (`dateUpdated`) do not churn compact gateways

#### Scenario: Legacy Admin or unknown capability fallback over HTTP

- **WHEN** Admin disables `shenyu.sync.http.compact-discovery-payload` or a gateway sends an unknown `X-Shenyu-Discovery-Payload` value
- **THEN** Admin serves and compares against the full legacy Discovery representation so older or unaudited fleets continue operating without errors or refresh loops

### Requirement: Opt-in compact Discovery projection for registry-backed sync channels

Registry-backed synchronization listeners (`zookeeper`, `etcd`, `nacos`, `apollo`) MUST support opt-in compact Discovery projection via `shenyu.sync.<channel>.compact-discovery-payload` (default `false`), reusing `DiscoverySyncPayload` while preserving identical node paths, data IDs, and `.list` membership keys. Path-based discovery updates MUST NOT serialize full payloads to JSON unconditionally at `INFO` level.

#### Scenario: Opt-in registry compact Discovery write and gateway decoding

- **WHEN** Admin enables `shenyu.sync.<channel>.compact-discovery-payload: true` for a path-based (`zookeeper`, `etcd`) or node-based (`nacos`, `apollo`) registry channel and publishes Discovery updates, refreshes, or deletes
- **THEN** Admin writes `DiscoverySyncPayload` JSON to the exact same registry path or data ID without mutating source `DiscoverySyncData`, preserves empty upstream list clearing semantics and delete key handling, and built-in ShenYu gateway subscribers decode the JSON directly into `DiscoverySyncData` without gateway-side changes

#### Scenario: Default registry behavior remains backward compatible

- **WHEN** `shenyu.sync.<channel>.compact-discovery-payload` is omitted or `false`
- **THEN** registry listeners continue publishing full `DiscoverySyncData` payloads unchanged

### Requirement: Maintain audited field inventory, plugin handler regression coverage, and reproducible multi-channel benchmark evidence

The repository MUST document the field-to-consumer inventory distinguishing built-in gateway reads from external/WASM/legacy contract requirements (`docs/compact-gateway-sync-dtos.md`), verify compact wire round-trips through built-in Discovery upstream handlers (`divide`, `grpc`, `websocket`, `tcp`), and maintain an opt-in multi-channel benchmark (`CompactDiscoveryPayloadBenchmark`) covering 1k/10k+ upstreams with small and large `props`, wire JSON/Gzip bytes, CPU/allocation/GC, apply wall time, and full-window concurrent in-memory lookup latency (while explicitly distinguishing that in-process boundary from deployed live-cluster business-request p99).

#### Scenario: Opt-in benchmark stays out of default CI test runs

- **WHEN** standard `./mvnw test` runs without `-Dshenyu.compact.discovery.benchmark=true`
- **THEN** `CompactDiscoveryPayloadBenchmark` does not execute or slow down normal CI, and when explicitly invoked it verifies legacy-vs-compact functional equivalence and outputs repeat-run CSV metrics
