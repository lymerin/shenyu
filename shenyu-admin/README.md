# ShenYu Admin API Document

You can check http://localhost:9095/swagger-ui.html to check all restful api and models.

## Compact Discovery messages (WebSocket, HTTP long-polling, and registry channels)

`shenyu.sync.websocket.compact-discovery-payload`, `shenyu.sync.http.compact-discovery-payload`,
and the registry-backed options (`shenyu.sync.zookeeper.compact-discovery-payload`,
`shenyu.sync.etcd.compact-discovery-payload`, `shenyu.sync.nacos.compact-discovery-payload`,
`shenyu.sync.apollo.compact-discovery-payload`) all default to `false`. Enabling an option projects
Discovery messages at the Admin-to-gateway serialization boundary. It omits the outer
`discoveryHandlerId` and each upstream's `id`, `dateUpdated`, `discoveryHandlerId`, and
repeated `namespaceId`. The enclosing namespace and selector identities, creation timestamp
(for warmup), protocol, URL, manual status, weight, and opaque `props` are preserved.
Empty upstream lists retain their clearing semantics. This is a full runtime item, not a patch.
On `DELETE` events, compact WebSocket payloads omit `upstreamDataList` and retain only the selector
and namespace identity fields required for deletion (`selectorId`, `pluginName`, `selectorName`,
`namespaceId`). Structured initial synchronization (`MYSELF_SYNC_V2`) embeds compact payloads
directly in `WebsocketSyncFrameV2` without an extra string-encoding step.

For WebSocket and HTTP long-polling, both Admin and each gateway must opt in. On an audited gateway,
set `shenyu.sync.websocket.compact-discovery-payload: true` (for WebSocket) or
`shenyu.sync.http.compact-discovery-payload: true` (for HTTP long-polling) to advertise
`X-Shenyu-Discovery-Payload: compact-v1` on every new WebSocket connection (including reconnects
and master redirects) or on HTTP `/configs/fetch` and `/configs/listener` requests. Audit that
gateway's external plugins and WASM guests first: they may use fields that built-in handlers do
not read.

Admin sends compact WebSocket/HTTP messages only when its own option is enabled and the
authenticated request or connection advertises exactly `compact-v1`. Missing or unknown
capabilities receive the legacy full payload, so both representations can coexist in one namespace.
For HTTP long-polling, Admin caches the compact Discovery representation under a separate MD5/key
so mixed legacy and compact gateways never trigger cross-representation refresh storms. Admin
echoes `X-Shenyu-Discovery-Payload: compact-v1` on `/configs/fetch` when serving compact payloads,
and `HttpSyncDataService` isolates polling stamps per Admin node so rolling flag upgrades or
rollbacks across Admin instances settle without 5-second reload loops. Both
options default to `false`. A new gateway also accepts full messages from an older Admin.
Initial WebSocket synchronization uses the requesting connection's capability. Each required variant
is serialized at most once per namespace/event, and unused variants are not built.
Disable either side and reconnect/resynchronize to restore full messages. Configure all
Admin nodes consistently for steady-state operation; older Admin versions do not negotiate capabilities.

For registry-backed synchronization (`zookeeper`, `etcd`, `nacos`, `apollo`), gateways share the
same registry keys without a per-connection handshake, so enabling the channel's
`compact-discovery-payload: true` applies fleet-wide for that registry store. Built-in ShenYu
gateways decode the compact JSON directly into `DiscoverySyncData` with identical node paths/keys
and no gateway-side configuration change; audit external plugins and WASM guests reading that
registry before opting in. Disable the flag and trigger a sync/refresh to restore full nodes.

This option does not change internal Admin events, cluster forwarding,
selectors/rules, registry node paths/keys, or the WebSocket envelope and initial-sync
completion protocol. No extra JSON parse/delete/serialize pass is used to build compact messages.
Periodic reconciliation still sends full snapshots, which compact-capable gateways must accept.
