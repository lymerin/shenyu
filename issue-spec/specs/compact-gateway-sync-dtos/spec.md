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
