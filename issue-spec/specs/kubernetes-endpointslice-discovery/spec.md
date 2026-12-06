# kubernetes-endpointslice-discovery

## Purpose

Define the long-lived behavior contract for this capability.

Proposal Issues:
- https://github.com/apache/shenyu/issues/8793

## Requirements

### Requirement: Parse IPv6 upstream check addresses and isolate reused endpoints by optional instanceId

`UpstreamCheckUtils` MUST parse bracketed IPv6 (`[addr]:port` and `scheme://[addr]:port`) and reject malformed URLs safely without breaking IPv4/hostname parsing. `UpstreamIdentity`, `Upstream`, `UpstreamProps`, and `DivideUpstreamDataHandler` MUST support an optional nullable `instanceId` so endpoints sharing `(protocol, url, group, version)` with distinct `instanceId` values have distinct identities and `Upstream.buildSelectorKey(selectorId)` keys, while omitting or leaving `instanceId` blank preserves exact legacy identity and selector-key behavior.

#### Scenario: IPv6 upstream check URL parsing

- **WHEN** `UpstreamCheckUtils` parses `[fd00::1]:8080` or `http://[fd00::1]:8080`
- **THEN** host and port are extracted without splitting on interior IPv6 colons

#### Scenario: Reused IP:port with a new Pod instanceId

- **WHEN** a replacement Pod reuses `10.0.0.1:8080` with a different `instanceId` (`targetRef.uid`)
- **THEN** its `UpstreamIdentity` and `Upstream.buildSelectorKey(selectorId)` differ from the previous Pod incarnation, preventing inheritance of stale cache or circuit-breaker state while keeping sibling endpoints untouched

#### Scenario: Omitted or blank instanceId preserves legacy behavior

- **WHEN** `instanceId` is `null` or blank
- **THEN** `UpstreamIdentity` equality/hashCode and `Upstream.buildSelectorKey(selectorId)` are identical to existing non-Kubernetes behavior

### Requirement: Discover Kubernetes Gateway API backends via EndpointSlice with lifecycle admission and fallback modes

Gateway API backend discovery MUST resolve Service endpoints through `discovery.k8s.io/v1` `EndpointSlice` resources by default on Kubernetes >= 1.21, controlled by `shenyu.k8s.discovery.mode` (`AUTO` default, `ENDPOINTSLICE`, `ENDPOINTS`). Endpoints MUST be aggregated deterministically across slices owned by the current Service UID, normalized for IPv4/IPv6 according to `Service.spec.ipFamilies` and `shenyu.k8s.discovery.ip-family-policy` (`PRIMARY` default selecting the primary family `ipFamilies[0]` to preserve one-endpoint-per-Pod semantics, or opt-in `ALL` publishing all configured families), mapped onto `#8042` `draining`/`notReady` admission flags and `instanceId`, and published without spurious downstream churn or synthetic tombstone resurrection.

#### Scenario: Startup discovery mode probing and fallback

- **WHEN** `shenyu.k8s.discovery.mode` is `AUTO` and `discovery.k8s.io/v1` `endpointslices` probe returns HTTP 403/404, or when `ENDPOINTSLICE` is explicitly requested and the probe fails
- **THEN** `AUTO` logs an RBAC warning and falls back to legacy `core/v1` `Endpoints`, while explicit `ENDPOINTSLICE` fails fast at startup

#### Scenario: Multi-slice aggregation, dual-stack normalization, and per-slice port resolution

- **WHEN** a Service spans multiple `EndpointSlice` objects with IPv4/IPv6 addresses or named `targetPort` mappings resolving to different numeric ports per slice
- **THEN** endpoints are deduplicated deterministically across slices owned by the current Service UID, formatted as canonical IPv4 or RFC 5952 bracketed IPv6 (`[addr]:port`), and matched per slice

#### Scenario: Readiness, serving, terminating admission and zero-churn refresh

- **WHEN** endpoints report `ready`, `serving`, and `terminating` conditions or equivalent refreshes occur
- **THEN** new traffic targets only `routable` endpoints, `terminating && serving` emits `draining=true`, non-routable non-draining endpoints emit `notReady=true`, and equivalent refreshes cause zero downstream writes

### Requirement: Scale to large multi-slice Services with zero-churn relists and end-to-end rolling-update isolation

EndpointSlice discovery MUST handle large Services (1,000-5,000 endpoints across 10-50 slices) using bounded per-Service secondary-index lookups, emit zero downstream writes on equivalent slice resplits or full Informer relists, and preserve Pod draining/eviction/IP-reuse isolation end-to-end across both Gateway API and Ingress paths.

#### Scenario: Large multi-slice aggregation and multi-Service isolation

- **WHEN** a cluster holds 1,000-5,000 endpoints across 10-50 `EndpointSlice` objects or 50 distinct Services
- **THEN** aggregation resolves the target Service deterministically (including dual-stack IPv4/IPv6 and per-slice named ports) and single-slice updates notify and affect only the owning Service

#### Scenario: Slice resplit and full Informer relist cause zero downstream churn

- **WHEN** an equivalent 1,000-5,000 endpoint set is resplit across a different slice layout or reloaded via a full Informer relist
- **THEN** `ShenyuCacheRepository` observes an identical canonical snapshot and performs zero downstream subscriber writes

#### Scenario: End-to-end rolling update across Gateway API and Ingress

- **WHEN** a Pod transitions through `ready` -> `draining` (`terminating && serving`) -> `notReady` (`terminating && !serving`) -> removed -> replacement Pod reusing the same `IP:port` with a new `targetRef.uid` -> scale to zero
- **THEN** new traffic excludes draining/not-ready endpoints without affecting sibling Pods, removed endpoints are evicted cleanly, the replacement Pod starts with an isolated circuit-breaker key, and scale-to-zero clears routes only after informer sync

Source SPEC comments:
- https://github.com/apache/shenyu/issues/8793#issuecomment-7283599393
