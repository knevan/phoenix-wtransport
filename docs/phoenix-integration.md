# Phoenix & WebSocket Coexistence

Tracks how `phoenix_wtransport` integrates with Phoenix Endpoints, `Phoenix.Socket`,
`Phoenix.LiveView.Socket`, authentication, and process supervision without waiting on
upstream Phoenix or Bandit HTTP/3 support.

## Decision: Sidecar UDP Supervision Tree + `Phoenix.Socket.Transport` Bridge

- **Chosen**:
  - Run `PhoenixWebTransport.Supervisor` alongside the application's existing `Phoenix.Endpoint`
    (Bandit or Cowboy serving HTTP/1.1, HTTP/2, and WebSocket fallback).
  - Introspect `Endpoint.__sockets__/0` (plus explicit `sockets:` configuration) to serve one
    or more Phoenix sockets (e.g., `/live` and `/socket`) on a single UDP port, inheriting
    `check_origin`, `connect_info`, `auth_token`, and serializer config.
  - Drive every session through `Phoenix.Socket.Transport` (`connect/1`, `init/1`,
    `handle_in/2`, `handle_info/2`, `terminate/2`) via a shared `SessionEngine` (`PLAN.md`).
  - Supervise sessions under a `DynamicSupervisor` + `Registry` paired with graceful
    connection draining (`1012` + `DRAIN_WEBTRANSPORT_SESSION` `0x78AE`).

## Rejected Alternatives

1. **Wait for upstream HTTP/3 & WebTransport in Thousand Island / Bandit / Phoenix**:
   - *Rejected because*: Thousand Island is TCP-only; full HTTP/3 + WebTransport + `WebSock`
     evolution across four upstream packages has an indefinite timeline and blocks using
     WebTransport in Phoenix apps today.
2. **Fork Phoenix or Bandit / patch `phoenix.js`**:
   - *Rejected because*: locks users out of upstream security/feature releases and breaks
     drop-in Hex adoption.

## Contract Parity Invariants (Lessons from Prototype Review)

- **3/4/5-tuple `:stop` handling (`Phoenix.Socket.__info__/2`)**:
  - *Observed gap (2026-12-03)*: `Phoenix.Socket` returns `{:stop, {:shutdown, :disconnected}, 1001, state}`
    (a **4-tuple**) on `%Broadcast{event: "disconnect"}` (used by `live_socket_id` and
    `UserSocket` disconnects) and `{:stop, {:shutdown, :restart}, state}` on `:socket_drain`.
    Both `Quic.Session` and `Cowboy.Handler` only matched 3-tuple `:stop`, which would crash
    with `CaseClauseError` on forced disconnects.
  - *Rule*: `SessionEngine` must handle 3-, 4-, and 5-tuple `:stop` returns identically to
    `WebSockAdapter.CowboyAdapter`, flush trailing messages, and close the WebTransport
    session via `CLOSE_WEBTRANSPORT_SESSION` (`0x2843`) with the WebSocket-equivalent code
    (`1000`, `1001`, `1012`) rather than dropping the QUIC connection silently.
- **`check_origin` and `connect_info` parity**:
  - `check_origin` must support `true` (via `endpoint.config(:url)[:host]`), `false`, origin
    lists with wildcard subdomains (`*.example.com`) and ports, MFA tuples, and
    `endpoint.config(:check_origin)` — matching `Phoenix.Socket.Transport.check_origin/5`.
- **Cookie-less `connect_info[:session]` parity (2026-12-03 revision)**:
  - *Observed failure in live browser test*: `Phoenix.LiveView.Socket` mounts `/live` with `connect_info: [session: @session_options]`. `ConnectInfo` previously emitted `%{session: nil}`, which `Phoenix.LiveView.Channel.mount/3` explicitly rejects (`%{session: nil} -> {:error, %{reason: "stale"}}`), causing an infinite `"unauthorized live_redirect. Falling back to page request"` reload loop.
  - *Rule*: `ConnectInfo` resolves `{:session, _config}` to `%{}` (empty session map, matching `Map.get(connect_info, :session, %{})`), keeping `Phoenix.LiveView.Socket.id/1` safe while allowing cookie-less LiveView mounts.
- **Auth without cookies**:
  - Browsers issue WebTransport `CONNECT` with `credentials: "omit"`, so `Plug.Session`
    cookies are absent.
  - *Chosen bridge (`PLAN.md` Phase 2)*:
    1. Preserve `phoenix.js` `authToken` (`protocols` arg) via a pre-join `:auth` frame (`Frame`
       type `2`) or `wt-protocol`/`sec-websocket-protocol` header (never exposing raw bearer
       tokens in URL query strings; URLs only carry `?wt_auth=1` when signalling a deferred
       pre-join `:auth` frame) and populate `connect_info[:auth_token]`. Server-side handling
       is implemented in `Frame`, `ConnectInfo`, and `SessionEngine`; JS client sending lives
       in `PLAN.md` Phase 3.
    2. Provide `PhoenixWebTransport.Token` + an optional `PhoenixWebTransport.Plug` mounted on
       the HTTPS/HTTP Bandit endpoint (`Alt-Svc` + `POST /_wt/token`) to mint short-lived signed
       `Phoenix.Token` credentials from the authenticated Plug session.
  - *Rejected*: passing raw session cookies in query params or weakening CSRF/session checks.
- **Supervision & Graceful Shutdown (`PhoenixWebTransport.Supervisor` & `Drainer`)**:
  - `Supervisor` starts `Registry` (`:duplicate`) -> `DynamicSupervisor` (`:temporary`
    sessions, optional `max_sessions` / `max_children`) -> Listener -> `Drainer` so OTP
    reverse-order termination invokes `Drainer` before the UDP listener stops, signalling
    live sessions (`:phoenix_wt_drain`) and emitting `[:phoenix_wtransport, :drain]`
    telemetry.
- **Security Hardening & Admission Control (2026-12-14 revision)**:
  - **`PhoenixWebTransport.Plug` (`POST /_wt/token`)**: Because apps mount the Plug in
    `Endpoint` right after `Plug.Session` (before `Router` / `Plug.CSRFProtection`), the
    Plug now fetches lazy `Plug.Session` automatically when present and enforces both
    `check_origin: :same_origin` (`Sec-Fetch-Site` + `Origin` matched against `conn` or
    `endpoint.config(:url)`) and `verify_csrf: true` (`Plug.CSRFProtection.valid_state_and_csrf_token?/2`
    on `x-csrf-token` / `_csrf_token`, respecting `plug_skip_csrf_protection`), rejecting
    cross-site or forged requests with `403` + `cache-control: no-store`. Non-browser
    callers can opt out explicitly with `check_origin: false, verify_csrf: false`.
  - **Deferred pre-join auth timeout (`auth_timeout_ms`, default `5_000` ms)**: `Quic.Session`
    arms a timer whenever `CONNECT` defers `socket.connect/1` awaiting an `:auth` frame and
    closes idle unauthenticated sessions with `1008` (`"auth timeout"`) +
    `[:phoenix_wtransport, :session, :auth_timeout]` telemetry.
  - **Client stream header Slowloris bound**: `Quic.Session` counts pending
    `stream_headers` alongside `SessionEngine.in_buf` against `max_client_streams` and cleans
    up both maps on stream reset/stop-sending.
  - **Session admission control (`max_sessions`, default `:infinity`)**: `Supervisor` passes
    `max_children` to `DynamicSupervisor`, `Quic.Listener` forwards it to `erlang_quic`'s
    `max_connections`, and `connection_handler` handles `{:error, reason}` without crashing
    the listener while emitting `[:phoenix_wtransport, :listener, :rejected]`.
- **DX & Observability Helpers (2026-12-14 revision)**:
  - **`PhoenixWebTransport.webtransport?/1` & `push_datagram/4`**: O(1) transport detection
    (checking `socket.transport == :webtransport` or local `Quic.Session` `$initial_call`) and
    single-call Phoenix V2 channel datagram pushing with automatic `Phoenix.Channel.push/3`
    fallback on WebSocket/LongPoll.
  - **`PhoenixWebTransport.LiveView`**: zero-compile-dep `on_mount` hook (`:verify_token` or
    option list) and `verify_connect_token/2` that assign `:webtransport?` and verify signed
    `PhoenixWebTransport.Token` credentials from `connect_params`.
  - **`PhoenixWebTransport.Telemetry`**: LiveDashboard-ready `metrics/0` preset (using
    host `:telemetry_metrics` when loaded) and `:telemetry_poller` `periodic_measurements/1`
    emitting `[:phoenix_wtransport, :sessions]` and `[:phoenix_wtransport, :memory_budget]`.

## Trade-offs

- Serving QUIC on a separate UDP port (or `:443` UDP beside `:443` TCP) requires explicit
  network/proxy routing (`UDP` path directly to BEAM, since Cloudflare Tunnel and standard
  HTTP reverse proxies do not tunnel origin WebTransport sessions).
- Cookie-less `CONNECT` means apps relying on `connect_info: [session: ...]` in `on_mount`
  hooks must adopt the signed connect token bridge for WebTransport sessions.

## Revisit Trigger

- Revisit if Phoenix + Bandit ship official HTTP/3 + WebTransport `Phoenix.Socket` adapters,
  or if all major browsers ship header/subprotocol-bearing `WebTransport` constructors that
  replace the pre-join auth frame.
