# Client Transport & Automatic Fallback

Tracks the browser client design in `assets/js/phoenix_wtransport.js` and why fallback
lives inside the transport wrapper rather than in `phoenix.js` or page-boot `if` checks.

## Decision: Unified 3-Tier Transport Wrapper (`WebTransport -> WebSocket -> LongPoll`)

- **Chosen**:
  - Keep `WebTransportTransport` as a single `WebSocket`-compatible constructor handed to
    `LiveSocket` / `Socket` via `{transport: WebTransportTransport}`.
  - Inside `WebTransportTransport`, run a deterministic fallback state machine:
    1. **Pre-flight check**: verify `"WebTransport" in window`, verify `serverCertificateHashes`
       support when `certHash` is required (Chromium-only), and check a `sessionStorage`
       circuit breaker (`wt:cooldown_until`) to avoid repeating slow timeouts on UDP-blocked
       networks.
    2. **Silent pre-`OPEN` WebTransport attempt**: attempt `new WebTransport(wtUrl)` +
       `createBidirectionalStream()` bounded by `handshakeTimeoutMs` (default `1500–2000` ms).
       If WT fails, times out, or closes **before** reaching `OPEN`, **silently hand over**
       to native `new WebSocket(wsEndpoint, protocols)` without emitting `onerror`/`onclose`
       to `phoenix.js`, and store a bounded cooldown in `sessionStorage`.
    3. **Delegate WS -> LongPoll to `phoenix.js`**: once handed over to `WebSocket`, surface
       events normally so `phoenix.js`'s built-in `longPollFallbackMs` falls back to
       `LongPoll` if WebSocket is also blocked.
  - Preserve the exact `wsEndpoint` from `phoenix.js` for WebSocket fallback while deriving
    `wtUrl` separately (copying query parameters such as `vsn`, `_csrf_token`, and user
    `params`), and forward `protocols` (`authToken`) over the transport.

## Rejected Alternatives

1. **Boot-time `"WebTransport" in window` check (`demo/assets/js/app.js`)**:
   - *Rejected because*: `"WebTransport" in window` is `true` in browsers sitting behind
     UDP-blocking firewalls, corporate proxies, or broken NATs. Those clients hang on QUIC
     handshake timeouts and loop forever instead of falling back to WebSocket.
2. **Rely solely on `phoenix.js` `longPollFallbackMs`**:
   - *Rejected because*: `phoenix.js`'s `Socket.connectWithFallback` only supports one
     fallback target (`LongPoll`), skipping `WebSocket` entirely, and hardcodes `/websocket`
     in `Socket.endPointURL()`, breaking separate-host/port QUIC URLs (`:4433`) on fallback.
3. **Happy-Eyeballs simultaneous WebTransport + WebSocket race on every page load**:
   - *Rejected as default because*: it doubles handshake traffic and `UserSocket.connect/3`
     calls on every single visit even when WebTransport succeeds in <50 ms. May be added
     later as an explicit opt-in (`fallbackStrategy: "race"`).

## Client Invariants

- **Never emit `onerror`/`onclose` during pre-`OPEN` fallback**: `phoenix.js` triggers
  channel errors and exponential `reconnectTimer` backoff on `onclose`; pre-`OPEN` failover
  to WebSocket must be invisible to `Socket`.
- **Guard async `open()` against `close()`**: `transport.ready` and
  `createBidirectionalStream()` are asynchronous; if `close()` ran while pending (`CLOSING`
  or `CLOSED`), `open()` must abort without calling `onopen()`.
- **Dedicated client upload stream**: large binary `ArrayBuffer` sends (LiveView uploads)
  should use a secondary bidirectional stream so uplink congestion cannot block heartbeats
  or UI events on the primary control bidi stream (`PLAN.md` Phase 3).
- **Per-instance diagnostics**: stats must live on the transport instance (with optional
  callback/hook), not a single mutable module-global object.

## Trade-offs

- Sequential fallback incurs up to `handshakeTimeoutMs` (~1.5s) on the *first* attempt in a
  UDP-blocked network; subsequent navigations/reconnects in that tab bypass WT immediately
  via the `sessionStorage` cooldown.

## Revisit Trigger

- Revisit default `"race"` vs `"sequential"` fallback if mobile/enterprise telemetry shows
  first-load 1.5s timeout on UDP-blocked networks significantly harms Time-to-Interactive and
  server connection capacity allows speculative parallel WebSocket connections.

## Revision Notes

- **2026-12-14 — TypeScript declarations, `bufferedAmount` tracking, and network-change cooldown reset**:
  - Shipped `assets/js/phoenix_wtransport.d.ts` (referenced via `"types"` in `package.json`,
    still omitting `"type": "module"`).
  - `bufferedAmount` now reflects live in-flight bytes across control and upload `writer.write`
    promises in WebTransport mode and delegates to `ws.bufferedAmount` in WebSocket fallback.
  - Added `resetCooldownOnNetworkChange` (default `true`): listens to `online` and
    `navigator.connection` `change` events to clear the `sessionStorage` cooldown immediately
    when a client moves off a UDP-blocked network, detaching listeners on `finish`/`fail`/`close`.

- **2026-12-03 — Keep root `package.json` without `"type": "module"`**:
  - *What happened*: setting `"type": "module"` in the root `package.json` caused `esbuild` in
    the nested `demo/` Phoenix app to treat CommonJS vendor scripts (`demo/assets/vendor/topbar.js`)
    as ESM modules and fail bundling.
  - *Rule*: keep root `package.json` without `"type": "module"` so `esbuild` / Vite / Bun
    infer ESM from `assets/js/phoenix_wtransport.js` `import`/`export` syntax without breaking
    CommonJS siblings, and run Node tests with `.mjs` test files.
