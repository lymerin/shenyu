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
