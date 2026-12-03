# phoenix_wtransport

WebTransport (HTTP/3 over QUIC) as a transport for Phoenix sockets and
LiveView, with **one QUIC stream per LiveView component** and
**shortest-message-first scheduling**, so a small update is never stuck
behind a large one.

**Status: working prototype, not a release.** Verified end to end in Chrome
153 against a local server. Not yet run over a real network or from a phone.
See [Status](#status) before depending on it.

## Why

A LiveView pushes every diff down one WebSocket, which is one ordered TCP
stream. A 50-byte counter update queued behind a 300 KB table diff waits for
every byte of the table, and one lost packet stalls everything behind it.
That head-of-line blocking is the reason a flash message or a form validation
feels sluggish while something big is streaming in, and it is worst on
mobile, where loss is bursty and round trips are long.

QUIC gives a connection many independent ordered streams, and WebTransport
hands those streams to the browser. LiveView's own diff format already
splits cleanly by component, so this library puts each component's deltas on
its own stream and tells the QUIC sender to favour small frames. The client
reassembles frames from every stream into the same `phoenix.js` socket, and
nothing in Phoenix, LiveView or `phoenix.js` is patched.

Beyond the split, QUIC brings things a mobile LiveView wants anyway:
per-stream loss recovery, one-round-trip handshakes, and potentially
connection migration across a Wi-Fi to cellular switch.

## How it works

```
browser                                     server
  |-- CONNECT :protocol=webtransport ---------> handler: socket.connect/1  (Phoenix.Socket.Transport)
  |-- bidi stream: client frames ------------> handle_in/2  (joins, events, heartbeats)
  |<-- uni stream, lane 0 -------------------- control: join reply, root diffs, events, replies
  |<-- uni stream, lane 1 -------------------- component 1 deltas
  |<-- uni stream, lane N -------------------- component N deltas
```

| Piece | File | Role |
|---|---|---|
| `PhoenixWebTransport.LaneSerializer` | `lib/phoenix_wtransport/lane_serializer.ex` | A `Phoenix.Socket.Serializer` that splits one `diff` push into per-component frames. **This is the idea.** |
| `PhoenixWebTransport.Supervisor` | `lib/phoenix_wtransport/supervisor.ex` | Supervises `Registry`, `DynamicSupervisor`, `Quic.Listener`, and `Drainer` |
| `PhoenixWebTransport.Quic.Session` | `lib/phoenix_wtransport/quic/session.ex` | WebTransport session on `erlang_quic` driving `SessionEngine` + `LaneScheduler` (RFC 9218 urgency & congestion pacing) |
| `PhoenixWebTransport.Quic.Listener` | `lib/phoenix_wtransport/quic/listener.ex` | Starts the `erlang_quic` HTTP/3 server on a UDP port beside your existing endpoint (`:gen_udp` default, `:socket` opt-in on Linux) |
| `PhoenixWebTransport.Lanes` | `lib/phoenix_wtransport/lanes.ex` | Shared lane routing, causal barrier & RFC 9297 datagram helpers |
| `PhoenixWebTransport.Frame` | `lib/phoenix_wtransport/frame.ex` | Bounded length-prefixed framing on streams |
| `PhoenixWebTransport.Cert` | `lib/phoenix_wtransport/cert.ex` | 13-day ECDSA P-256 dev cert for Chrome's `serverCertificateHashes` |
| `WebTransportTransport` | `assets/js/phoenix_wtransport.js` | WebSocket-shaped class handed to `LiveSocket` via the `transport` option |

The split rule: a component diff without statics (`s`) is a pure delta to a
component the browser already holds and travels alone on lane `cid`.
Everything else (root diff, new or reset components, events, title, replies)
stays on lane 0. Full design, edge cases and measurements are in
[docs/SPEC.md](docs/SPEC.md).

## Server requirements

Your Phoenix endpoint keeps running on **Bandit** (or Cowboy) exactly as it
does today, for HTTP and the WebSocket fallback. The QUIC listener is a
separate OTP supervision tree (`PhoenixWebTransport.Supervisor`), because Bandit
and Thousand Island are TCP only. It runs purely on [benoitc/erlang_quic](https://github.com/benoitc/erlang_quic) (`~> 3.3.2`) from Hex with zero native C dependencies (`:gen_udp` default, or `socket_backend: :socket` for OTP `socket` NIF GRO/GSO on Linux OTP 27+). Elixir 1.18+, OTP 26+.

Prior art worth knowing: [bugnano/wtransport-elixir](https://github.com/bugnano/wtransport-elixir)
(Rustler bindings to the Rust `wtransport` crate, server side, Thousand
Island-shaped API). Thanks to mat-hek on the Elixir Forum for pointing at
erlang_quic.

## Usage

```elixir
# mix.exs
{:phoenix_wtransport, github: "jfreeze/phoenix_wtransport"}

# application.ex, after your endpoint
{PhoenixWebTransport.Supervisor,
 endpoint: MyAppWeb.Endpoint,
 port: 4433,
 check_origin: ["https://myapp.example.com"],
 certfile: "/etc/letsencrypt/live/quic.myapp.example.com/fullchain.pem",
 keyfile: "/etc/letsencrypt/live/quic.myapp.example.com/privkey.pem",
 url: "https://quic.myapp.example.com:4433/live"}
```

```html
<!-- root layout -->
<meta name="wt-url" content={PhoenixWebTransport.url()} />
<meta name="wt-cert-hash" content={PhoenixWebTransport.cert_hash()} />  <!-- dev only -->
```

```js
// app.js
import WebTransportTransport from "phoenix_wtransport"
const transport = WebTransportTransport.configure({
  wtUrl: document.querySelector("meta[name='wt-url']")?.content,
  certHash: document.querySelector("meta[name='wt-cert-hash']")?.content,
  handshakeTimeoutMs: 1800
})
const liveSocket = new LiveSocket("/live", Socket, {transport, longPollFallbackMs: 5000, params: {...}})
```

No native build step is required; it binds dual-stack when supported. On Linux
OTP 27+, pass `socket_backend: :socket` to opt into OTP `socket` NIF GRO/GSO.

## Demo and test harness

`demo/` is a Phoenix app that runs the same LiveView over WebSocket and over
WebTransport side by side, with a scoreboard that says which is ahead and
why. `scripts/impair.sh` shapes loopback with dummynet so the network
becomes the bottleneck.

```sh
cd demo && mix setup && mix phx.server     # pure Erlang erlang_quic, no native build
open http://localhost:4000
sudo ../scripts/impair.sh on               # 20 Mbit/s, 20 ms; sudo ../scripts/impair.sh off
```

Headless runs: `/demo?transport=wt&rows=2000&hold=8000` keeps the page's
load event pending so `chrome --headless=new --dump-dom` captures the stats
after 8 seconds.

## Status

Done and verified locally:

- Chrome connects over WebTransport, LiveView mounts, joins, receives diffs
  and sends events through the lane serializer and handler.
- Per-component streams: a two-component page shows lane 0 (join), lane 1
  (small component, KBs), lane 2 (large component, MBs).
- Stream priority set per frame: on erlang_quic through its RFC 9218
  urgency API, on cowboy either by peeking at the quicer handle (default,
  unpatched cowboy) or through a new cowboy command
  (`patches/0001-cowboy-webtransport-set-stream-priority.patch`, verified).
- Two session layers, erlang_quic (pure Erlang) and cowboy+quicer, behind
  the same handler and browser class.
- A vanished peer ends the session promptly instead of buffering forever.
- Unit tests for the split rule and framing; LiveView tests for the demo.

Large frames (2026-09-30). byhemechi warned on the forum that erlang_quic
could crash on large sends. Reproduced with a 40 MB diff
(`rows=20000&pad=250`) on a week-old erlang_quic commit: a full send queue
ended the session, and one run in four Chrome closed the connection with
"Flow control violation". Both are fixed upstream in erlang_quic 2.0.2 and
2.1.0, which this library now requires (`{:quic, "~> 2.1"}` from Hex). What
remains on this side:

- The session cuts frames into 64 KiB chunks. When erlang_quic answers
  `send_queue_full` (16 MiB per connection), the rest is parked per lane
  and retried every 20 ms, capped at 64 MiB for a peer that stops reading.
- The browser class assembles each frame once, in linear time.
- Verified: three runs of 125 MB each reach Chrome with no close frame and
  with small frames still arriving on their own lane.

Not done:

- **A clean measurement showing the win.** On unthrottled loopback both
  transports are identical, as expected (the browser's DOM patch dominates).
  A loopback dummynet run needs the MTU and queue fixes in `impair.sh` and
  one session per pipe; the definitive test is a phone on cellular.
- **Automatic fallback** to WebSocket on handshake failure (the demo only
  falls back when the API is absent). Required: some networks drop UDP 443,
  and Safari support (26.4+) is recent.
- **Auth on connect.** WebTransport sends no cookies, so there is no Plug
  session. LiveView still verifies its signed page token, but
  `live_socket_id` and session-reading `on_mount` hooks need a signed
  connect param, the way Phoenix's WebSocket auth token works.
- **Cross-lane ordering**: events pushed alongside a component delta may
  fire before the delta lands. Fix: a per-diff sequence number.
- **Endpoint integration** (`socket "/live", ..., webtransport: [...]`).
- **Deciding whether to keep the cowboy backend at all.** It is now
  optional and only a second implementation of the same session protocol.
- **Hosting**: needs a UDP path from the browser to the BEAM with a public
  cert. Cloudflare Tunnel and Cloudflare's HTTP edge do not carry
  WebTransport sessions to an origin. Cloudflare Spectrum (Enterprise, paid
  add-on) forwards raw UDP and should pass QUIC through, unverified here. A
  plain VPS, a port forward, or any host with a public UDP port works.
- **A relay path that works behind Cloudflare.** Cloudflare runs
  [MoQ relays](https://blog.cloudflare.com/moq/) on its edge (tech preview,
  free): browsers subscribe over WebTransport, an origin publishes over an
  outbound QUIC connection, and tracks may carry any data. That is the same
  outbound-only shape as a tunnel. A LiveView transport on MoQ would publish
  one track per component and subscribe to an events track from the
  browser; the lane split and priority rule carry over as track priorities.
  Elixir clients exist: [moqx](https://github.com/dmorn/moqx) (pure Elixir on
  quicer, drafts 18 and Lite 05, relay-interop tested) and
  [ex_moq](https://github.com/membraneframework/ex_moq) (Rustler bindings to
  moq-dev). Not built; noted as the way to reach browsers without a direct
  UDP port.

## Upstream

- `patches/0001-cowboy-webtransport-set-stream-priority.patch`: adds a
  `{set_stream_priority, StreamID, Prio}` WebTransport command to cowboy
  2.19, so handlers stop reading the connection process dictionary.
  Submitted upstream as [ninenines/cowboy#1725](https://github.com/ninenines/cowboy/pull/1725)
  (ticket [#1724](https://github.com/ninenines/cowboy/issues/1724)), with a
  test case; cowboy's WebTransport suite passes 21/21 with it.
- Proposal for cowboy: compile the HTTP/3 modules whenever `quicer` is a
  dependency, instead of requiring the `COWBOY_QUICER` macro. Mix cannot
  pass `erl_opts` to a rebar3 dependency, so today every Elixir user needs
  the `ERL_COMPILER_OPTIONS` workaround in `scripts/build_quic.sh`.
- Nothing needed in Phoenix or LiveView: the `Phoenix.Socket.Transport`
  behaviour, the per-transport serializer option and `phoenix.js`'s
  `transport` option were enough.

## Layout

```
lib/phoenix_wtransport/      the library (pure-Erlang erlang_quic backend)
assets/js/                   the browser transport class (phoenix_wtransport.js)
test/                        unit, erlang_quic integration, and JS tests
demo/                        Phoenix app: side-by-side comparison (shares ../deps and ../_build)
scripts/impair.sh            macOS dummynet shaping for the demo
docs/SPEC.md                 design, edge cases, measurements
```

## License

MIT
