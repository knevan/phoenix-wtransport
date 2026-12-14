# Changelog

All notable changes to `phoenix_wtransport` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## 0.2.0 - 2026-12-14

### Added

- **Phoenix 1.8 `stream/3` lane splitting (`PhoenixWebTransport.LaneSerializer`)**:
  - Automatically isolates pure `stream/3` container updates onto deterministic dedicated QUIC lanes (`0x4000_0000..0x7FFF_FFFF`, disjoint from `LiveComponent` `cid`s) with causal barrier (`"B"`) coordination, ancestor safety checks (`:s`, `:p`, `:k`, child `:r`), and new-component `cid`-reference guards.
  - Added `PhoenixWebTransport.LaneSerializer.ComponentsOnly` and `split_streams: false` router/serializer opt-out.
- **Ergonomic helpers & LiveView auth bridge**:
  - `PhoenixWebTransport.webtransport?/1` for `%Phoenix.Socket{}`, `%Phoenix.LiveView.Socket{}`, and transport `pid()`.
  - `PhoenixWebTransport.push_datagram/4` encoding Phoenix V2 channel frames with automatic `Phoenix.Channel.push/3` fallback on WebSocket/LongPoll.
  - `PhoenixWebTransport.LiveView` `on_mount/4` hook (`:verify_token` or options) and `verify_connect_token/2`.
- **Observability & zero-downtime TLS rotation**:
  - `PhoenixWebTransport.Telemetry` (`metrics/0` preset for `Telemetry.Metrics` / `Phoenix.LiveDashboard`, plus `periodic_measurements/1` & `dispatch_stats/1` emitting active sessions and memory budget usage).
  - `PhoenixWebTransport.reload_certs/0,1` and automatic mtime/dev-cert polling (`cert_reload_interval_ms`, default `60_000` ms) backed by `erlang_quic` `sni_callback`, ETS `read_concurrency: true`, PKCS#8 `PrivateKeyInfo` unwrapping, and cryptographic cert-to-key pair verification.
  - `PhoenixWebTransport.Supervisor.stats/1` and `max_sessions` admission control (`DynamicSupervisor` `max_children` + `erlang_quic` `max_connections` + `[:phoenix_wtransport, :listener, :rejected]` telemetry).
- **Client JS & TypeScript polish (`assets/js/phoenix_wtransport.js`)**:
  - Added `assets/js/phoenix_wtransport.d.ts` and `"types"` entry in `package.json`.
  - Accurate `bufferedAmount` tracking across in-flight control/upload writes and WebSocket fallback.
  - Opt-in `statsThrottleMs` (default `0`) and `resetCooldownOnNetworkChange` (default `true`) with automatic listener cleanup.

### Changed (Breaking / Behavioral)

- `PhoenixWebTransport.Plug` (`POST /_wt/token`) now enforces same-origin (`Sec-Fetch-Site` + `Origin`) and CSRF (`Plug.CSRFProtection`) validation by default (fetching lazy `Plug.Session` when needed) and returns `403` + `cache-control: no-store` on failure. Opt out explicitly via `check_origin: false, verify_csrf: false`.
- Deferred pre-join `:auth` sessions (`?wt_auth=1` / `auth_token: :required`) now close with `1008` (`"auth timeout"`) after `auth_timeout_ms` (default `5_000` ms) and emit `[:phoenix_wtransport, :session, :auth_timeout]`.
- `max_client_streams` now accounts for pending `stream_headers` alongside active `SessionEngine.in_buf` streams to prevent header Slowloris attacks.
- Pure `stream/3` LiveView updates now travel on dedicated stream lanes instead of control lane `0` by default (opt out via `split_streams: false`).

### Performance

- Replaced O(N²) inbound binary concatenation in `SessionEngine.handle_in/3` with a linear-time chunk accumulator and early 5-byte header validation (~1,250×–2,380× faster on 4 MiB chunked uploads).
- Eliminated double full-payload copies in outbound `Lanes.frames_for_push/1` and `Quic.Session.send_lane/3` via `Frame.encode_chunks/3` (+30.9% E2E throughput).
- Removed 2 redundant cross-process IPC pre-checks in `Quic.Session.try_send_datagram/3` (+94% E2E datagram throughput).
- Cached `:cert_hash` in `:persistent_term` at listener boot and cert reload (>2,700× faster `PhoenixWebTransport.cert_hash/0`).
- Precompiled static `Origin` allowlists and consolidated handshake `URI.parse` + header normalization (2.46× faster connect path).
- Replaced O(K²) `chunks.shift()` with cursor-indexed `ChunkQueue`, removed extra binary frame copy, and added zero-reparse causal barrier slicing in `assets/js/phoenix_wtransport.js`.

## 0.1.0

### Added

- Initial pure-Erlang WebTransport (HTTP/3 over QUIC) transport for Phoenix sockets and LiveView on `erlang_quic` (`{:quic, "~> 3.3.2"}`), featuring `LaneSerializer`, 3-tier `LaneScheduler`, `MemoryBudget`, `SessionEngine`, `Supervisor`/`Drainer`, `Router`, `Origin`, `ConnectInfo`, `Token`, `Plug`, pure-OTP `Cert`, and `WebTransportTransport` (`WT -> WS -> LongPoll`) with RFC 9297 datagrams and causal barriers.
