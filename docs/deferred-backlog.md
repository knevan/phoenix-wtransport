# Deferred Backlog

Rule for this file: an item leaves only via a commit that implements it (and updates the
corresponding `docs/*.md` file) or a dated decision note explaining why it will never be done.
Do not implement deferred items unless their revisit trigger is met or the user asks.

## Deliberately Deferred Architecture Items

### 1. Cloudflare / Outbound MoQ Relay Transport (`moqx` / `ex_moq`)
- **Context**: `README.md` notes that Cloudflare Tunnel and standard HTTP edges do not proxy
  origin WebTransport sessions, whereas Media over QUIC (MoQ) relays let an origin publish
  outbound over QUIC and browsers subscribe over WebTransport.
- **Why deferred**: adds a third transport/relay protocol layer outside direct Phoenix socket
  coexistence. Core focus right now is direct QUIC + Phoenix WebSocket coexistence,
  automatic fallback, and fine-grained scheduling.
- **Revisit trigger**: user requests zero-open-UDP-port deployment behind Cloudflare or
  similar edge relays.

### 2. Level-2 Intra-Stream `stream/3` Insert Sub-Chunking inside `LaneSerializer`
- **Context**: `docs/SPEC.md` §6 notes splitting a single large LiveView `stream/3` container
  into independent sub-frames. **Level 1 (per-`stream/3` container lane isolation)** shipped
  and is documented in `docs/scheduling-and-flow-control.md` (pure `stream/3` updates now
  travel on deterministic dedicated lanes isolated from control lane `0`, other streams, and
  `LiveComponent`s without patching `phoenix_live_view`).
- **Why Level 2 (sub-chunking inserts within one single `stream/3` container) remains deferred**:
  splitting one `stream/3` call's `inserts` list across multiple frames changes DOM patch
  atomicity (order interaction between `at: 0` vs `at: -1` and `limit`, `phx-hook` `mounted()`
  firing mid-batch, and Tailwind `only:block` empty-state flicker between `reset: true` and
  subsequent chunks).
- **Revisit trigger**: real-world benchmarks show a single multi-MB `stream/3` container
  blocking *itself* on interactive updates even after Level 1 isolates it from control lane `0`
  and sibling streams/components.

### 3. Serving Normal HTTP/3 GET/POST Routes on the QUIC Listener
- **Context**: `Quic.Listener` currently rejects non-WebTransport HTTP/3 requests with `404`
  (leaving all HTTP traffic to Bandit/Cowboy).
- **Why deferred**: turning `phoenix_wtransport` into a full `Plug` web server adapter for
  HTTP/3 duplicates Bandit's responsibilities and adds huge surface area (QPACK, streaming
  bodies, Plug.Conn adapter, static files) with little benefit over advertising QUIC via
  `Alt-Svc` or `<meta name="wt-url">`.
- **Revisit trigger**: if Bandit/Thousand Island still lack HTTP/3 long-term and demand arises
  for serving asset/HTML requests over the same QUIC listener.

### 4. Happy-Eyeballs Simultaneous Parallel `WT + WS` Racing Mode
- **Context**: `docs/client-fallback.md` chooses sequential silent fallback (`1500–2000` ms
  timeout + `sessionStorage` circuit breaker) over racing both sockets on every boot.
- **Why deferred**: doubles server `connect/3` load on normal networks.
- **Revisit trigger**: real-world telemetry shows first-hit fallback latency on UDP-blocked
  networks is unacceptable and an opt-in `fallbackStrategy: "race"` flag is warranted.
