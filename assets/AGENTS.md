# assets

Rules for browser transport JavaScript under `assets/` (`assets/js/phoenix-wtransport.js`
and `package.json`). The root `AGENTS.md` applies too.

## Reference docs to consult

Read `docs/client-fallback.md`, `docs/SPEC.md`, and `docs/scheduling-and-flow-control.md`
in full before modifying the client transport or wire codec.

## Client Transport Invariants

- **`phoenix.js` WebSocket contract**: `WebTransportTransport` is passed to `Socket` /
  `LiveSocket` via `{transport: WebTransportTransport}`. It must maintain exact compatibility
  with `readyState` (`0..3`), `send(data)`, `close(code, reason)`, `skipHeartbeat`, and the
  four callbacks (`onopen`, `onerror`, `onmessage`, `onclose`). Never require patching
  `phoenix.js` or `phoenix_live_view`.
- **Silent pre-`OPEN` fallback (`docs/client-fallback.md`)**: while `WebTransport` is still
  in `CONNECTING` (before `onopen` has fired), any timeout, handshake error, or early close
  MUST transition silently to the `WebSocket` fallback without invoking `this.onerror` or
  `this.onclose` toward `phoenix.js` (otherwise `phoenix.js` aborts and enters reconnect loops).
- **Preserve original `wsEndpoint` and `protocols`**:
  - Always retain the original `endPoint` URL passed by `phoenix.js` for the `WebSocket`
    fallback path. Never mutate or discard query params (`vsn`, `_csrf_token`, user `params`).
  - Never silently discard the `protocols` constructor argument (`phoenix.js` encodes
    `authToken` as `base64url.bearer.phx.<token>` inside `protocols`).
- **Capability gating for `serverCertificateHashes`**: only pass `serverCertificateHashes`
  when configured *and* supported by the runtime (Chromium); skip straight to `WebSocket`
  when a self-signed `certHash` is required in an unsupported browser.
- **Lifecycle race safety**: if `close()` is invoked while `transport.ready` or
  `createBidirectionalStream()` is pending (`readyState` is `CLOSING` or `CLOSED`), `open()`
  must abort cleanly and never overwrite `readyState = OPEN` or emit `onopen()`.
- **Linear-time frame assembly**: inbound stream readers (`readLane`) must accumulate raw
  `Uint8Array` chunks and copy once per complete frame (`take`/`peek`), avoiding quadratic
  buffer reallocation on multi-megabyte LiveView diffs.
- **Per-instance state**: avoid un-scoped module-level mutable stats that collide when an
  application mounts more than one `Socket` / `LiveSocket` instance on the same page.
- **Zero external runtime dependencies**: `assets/js/phoenix-wtransport.js` must remain
  dependency-free ES module JS compatible with esbuild, Vite, and Bun setups in host Phoenix
  apps.
