# phoenix_wtransport

WebTransport (HTTP/3 over QUIC) transport for Phoenix sockets and LiveView,
with **one QUIC stream per LiveView component**, **shortest-message-first
scheduling**, **Phoenix WebSocket coexistence without upstream patches**, and
**automatic browser fallback (`WebTransport -> WebSocket -> LongPoll`)**.

Built purely in Erlang/Elixir on top of
[`erlang_quic`](https://github.com/benoitc/erlang_quic) (`:quic ~> 3.3.2`)
with zero native C/Rust build dependencies.

## Why

A LiveView pushes every diff down one WebSocket (a single ordered TCP stream).
A 50-byte counter or flash update queued behind a 300 KB table diff waits for
every byte of the table, and a single lost packet stalls everything behind it.

QUIC provides independent ordered streams over one connection, and
WebTransport exposes those streams to the browser. Because LiveView diffs
already separate per-component updates, `phoenix_wtransport` places independent
component deltas on separate unidirectional QUIC streams and prioritizes small
frames ahead of large ones. The browser transport reassembles frames back into
the standard `phoenix.js` socket contract, without patching `phoenix`,
`phoenix_live_view`, or `phoenix.js`.

## Features

- **Per-component & Phoenix 1.8 `stream/3` QUIC lanes (`PhoenixWebTransport.LaneSerializer`)**:
  splits independent `LiveComponent` deltas and pure Phoenix 1.8 `stream/3`
  container updates onto dedicated lanes (opt out of stream splitting via
  `split_streams: false`) while keeping control frames, root diffs, new/reset
  components, replies, joins, and heartbeats on lane `0`.
- **3-tier lane isolation & shortest-first scheduling (`PhoenixWebTransport.LaneScheduler`)**:
  isolates control (`0`), small interactive components (`< 4 KiB` EMA), and bulk
  components across bounded stream slots with O(1) `:queue` buffering, RFC 9218
  stream urgency, congestion-aware watermark pacing, per-lane/session/listener
  memory bounds (`PhoenixWebTransport.MemoryBudget`), and lightweight causal
  barriers for mixed `push_event` / teardown diffs.
- **Zero-patch Phoenix coexistence (`PhoenixWebTransport.Supervisor` & `Router`)**:
  runs beside Bandit or Cowboy, auto-discovers `Endpoint.__sockets__/0` (plus
  explicit `:sockets` overrides), and mirrors `Phoenix.Socket.Transport`
  `check_origin`, `connect_info`, `3/4/5-tuple :stop` close codes, and graceful
  shutdown draining (`PhoenixWebTransport.Drainer`).
- **Cookie-less authentication bridging (`PhoenixWebTransport.Token`, `Plug`, & `LiveView`)**:
  browsers send WebTransport `CONNECT` without cookies (`credentials: "omit"`).
  `phoenix_wtransport` forwards `phoenix.js` `authToken` in a pre-join `:auth`
  frame, provides `PhoenixWebTransport.Plug` (`Alt-Svc` + CSRF/origin-protected
  `POST /_wt/token`) to mint short-lived signed `Phoenix.Token` credentials, and
  ships `PhoenixWebTransport.LiveView` (`on_mount {PhoenixWebTransport.LiveView, :verify_token}`).
- **Automatic 3-tier fallback (`WebTransportTransport`, with TypeScript `.d.ts`)**:
  silently falls back from WebTransport to WebSocket (with a `sessionStorage`
  cooldown circuit breaker that auto-clears on network recovery), then delegates
  `longPollFallbackMs` to `phoenix.js`. Routes large binary pushes onto a
  secondary bidirectional stream and tracks live `bufferedAmount`.
- **Opt-in RFC 9297 Datagrams, Observability & Live Cert Reload**:
  `PhoenixWebTransport.webtransport?/1`, `push_datagram/4` (auto V2 JSON +
  WebSocket fallback), `send_datagram/3`, `Telemetry.metrics/0` +
  `periodic_measurements/1` for `Phoenix.LiveDashboard`, zero-downtime
  `reload_certs/1` (plus automatic mtime polling via `erlang_quic` `sni_callback`),
  `session_info/1`, `path_stats/1`, `set_congestion_control/2`, and
  `set_stream_deadline/4`.
- **Pure-OTP dev certificates (`PhoenixWebTransport.Cert`)**: generates 13-day
  ECDSA P-256 certificates and SHA-256 hashes for Chromium `serverCertificateHashes`
  using Erlang `:public_key` with no external `openssl` binary required.

## Installation

Add `phoenix_wtransport` to your dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:phoenix_wtransport, "~> 0.2.0"}
  ]
end
```

Requires **Elixir `~> 1.18`** and **OTP 27+** (required by `erlang_quic`;
`socket_backend: :socket` for OTP `socket` NIF GRO/GSO requires **Linux + OTP 27+**,
while `:gen_udp` is the cross-platform default).

## Usage

### 1. Start the WebTransport supervisor

Add `PhoenixWebTransport.Supervisor` (or `PhoenixWebTransport`) after your
Phoenix `Endpoint` in `lib/my_app/application.ex`:

```elixir
children = [
  MyAppWeb.Endpoint,
  {PhoenixWebTransport.Supervisor,
   endpoint: MyAppWeb.Endpoint,
   port: 4433,
   # In dev, omit certfile/keyfile to auto-generate a 13-day ECDSA P-256 cert in priv/cert
   certfile: "/etc/letsencrypt/live/quic.myapp.example.com/fullchain.pem",
   keyfile: "/etc/letsencrypt/live/quic.myapp.example.com/privkey.pem",
   url: "https://quic.myapp.example.com:4433/live"}
]
```

By default, `PhoenixWebTransport.Router` inspects `MyAppWeb.Endpoint.__sockets__/0`
(for example `/live` and `/socket`) and inherits `check_origin`, `connect_info`,
and `auth_token` settings.

### 2. Optional Endpoint Plug (`Alt-Svc` & `/_wt/token`)

In `lib/my_app_web/endpoint.ex` (after `Plug.Session`, before your router):

```elixir
plug PhoenixWebTransport.Plug,
  token_path: "/_wt/token",
  alt_svc: true
```

### 3. Expose URL & dev cert hash in root layout

In `root.html.heex`:

```html
<meta name="wt-url" content={PhoenixWebTransport.url()} />
<!-- Dev only (when using self-signed 13-day ECDSA certs): -->
<meta name="wt-cert-hash" content={PhoenixWebTransport.cert_hash()} />
```

### 4. Configure the browser transport (`app.js`)

Ensure your bundler (`esbuild`, Vite, or Bun) resolves `deps` (Phoenix's default
esbuild config includes `NODE_PATH=../deps`):

```js
import {Socket} from "phoenix"
import {LiveSocket} from "phoenix_live_view"
import WebTransportTransport from "phoenix_wtransport"

const csrfToken = document.querySelector("meta[name='csrf-token']")?.getAttribute("content")
const wtUrl = document.querySelector("meta[name='wt-url']")?.getAttribute("content")
const certHash = document.querySelector("meta[name='wt-cert-hash']")?.getAttribute("content")

const transport = WebTransportTransport.configure({
  wtUrl,
  certHash,
  handshakeTimeoutMs: 1800
})

const liveSocket = new LiveSocket("/live", Socket, {
  transport,
  longPollFallbackMs: 5000,
  params: {_csrf_token: csrfToken}
})

liveSocket.connect()
```

## How it works

```
browser                                     server
  |-- CONNECT :protocol=webtransport ---------> Quic.Listener -> Quic.Session -> SessionEngine
  |-- bidi stream (control / upload) --------> Phoenix.Socket.Transport (connect/init/handle_in)
  |<-- uni stream, lane 0 -------------------- control: join reply, root diffs, events, replies
  |<-- uni stream, lane 1 -------------------- component 1 deltas
  |<-- uni stream, lane N -------------------- component N deltas
```

Each server unidirectional stream starts with a 4-byte lane header (`<<lane::32>>`),
followed by bounded length-prefixed frames (`<<len::32, type::8, payload>>`).
Control and structural diffs stay on lane `0`; independent component deltas are
isolated across lanes by `LaneScheduler` and dispatched in the browser directly
into `phoenix.js`.

## Hosting & network notes

- WebTransport requires a **direct UDP path** to the BEAM (e.g., UDP `443` or
  `4433` on a VPS or QUIC-capable edge) with a valid TLS certificate in
  production.
- Standard HTTP reverse proxies and Cloudflare Tunnel do not proxy origin
  WebTransport sessions; clients behind UDP-blocking networks automatically fall
  back to WebSocket / LongPoll via `WebTransportTransport`.
- On Linux OTP 27+, pass `socket_backend: :socket` to opt into `erlang_quic`'s
  OTP `socket` NIF UDP GRO/GSO path (other platforms safely fall back to `:gen_udp`).

## Demo & verification

Run the library verification suite from the repository root:

```sh
mix precommit
node --test test/js/phoenix_wtransport.test.mjs
```

Run the side-by-side comparison demo app:

```sh
cd demo && mix setup && mix phx.server
```

Then open `http://localhost:4000`.

## Credits & prior art

- [`benoitc/erlang_quic`](https://github.com/benoitc/erlang_quic) — pure-Erlang
  QUIC & HTTP/3 stack powering the transport layer.
- [`bugnano/wtransport-elixir`](https://github.com/bugnano/wtransport-elixir) —
  Rustler/wtransport prior art for WebTransport in Elixir.
- Original prototype architecture and protocol spec documented in
  [`docs/SPEC.md`](https://github.com/knevan/phoenix-wtransport/blob/main/docs/SPEC.md).

## License

Apache License 2.0 [LICENSE](LICENSE).
