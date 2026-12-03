# Phoenix WebTransport

WebTransport (HTTP/3 over QUIC) transport for Phoenix sockets and LiveView, featuring
per-component QUIC streams, shortest-message-first scheduling, Phoenix WebSocket
coexistence without upstream Phoenix/Bandit patches, and automatic client fallback
(`WebTransport -> WebSocket -> LongPoll`).

Core capabilities: `PhoenixWebTransport.LaneSerializer` (`Phoenix.Socket.Serializer`
splitting independent LiveView component diffs onto separate lanes), pure-Erlang
`erlang_quic` backend (with opt-in `socket_backend: :socket` for Linux OTP `socket` NIF
GRO/GSO), shared framing and lane routing (`Frame`, `Lanes`, `LaneScheduler`), 13-day
ECDSA P-256 dev certificates (`Cert`), and a `WebSocket`-shaped client transport
(`assets/js/phoenix_wtransport.js`) usable with `phoenix.js` and `LiveSocket`.

Current phase: **Production-hardened Phases 1–5 complete** (`PLAN.md`). Deliberately
deferred items live in `docs/deferred-backlog.md` and in the `Revisit trigger` sections of
each `docs/*.md` decision record.

## Where the rest of the rules live

This file holds project-wide rules, the decision index, and verification commands. Area-specific
rules live in scoped `AGENTS.md` files (`lib/AGENTS.md`, `assets/AGENTS.md`,
`demo/AGENTS.md`). Before you read, change, or discuss an area, read its `AGENTS.md` file
and every file above it on the way down from here. Do not rely on automatic nested loading.

**You MUST read `lib/AGENTS.md`, `assets/AGENTS.md`, or `demo/AGENTS.md` IN FULL for EVERY
task that touches its side, whatever the task is**: changing code, exploring, reviewing,
answering a question, or discussing a design. **Read each file WHOLE, every line to the
end, before doing anything else on that side** — never a `head`, a range slice, a grep hit,
or a summary. A rule missed because a file was read only in part counts as broken.

| When you… | Read |
|---|---|
| read, touch, explore, or discuss Elixir library code (`lib/`, `test/`) | `lib/AGENTS.md`, IN FULL, plus `.agents/skills/elixir/SKILL.md` (`AGENTS.md` wins on conflicts) |
| read, touch, explore, or discuss browser transport JS (`assets/js/`, `package.json`) | `assets/AGENTS.md`, IN FULL |
| read, touch, explore, or discuss the demo Phoenix app (`demo/`) | `demo/AGENTS.md`, IN FULL |
| check the overall architecture roadmap, phase status, or next tasks | `PLAN.md`, IN FULL |
| touch protocol wire layout, framing, or original prototype rationale | `docs/SPEC.md` |
| touch `erlang_quic` backend choice, `socket_backend: :socket`, or `mix.exs` deps | `docs/backends.md` |
| touch `Phoenix.Socket.Transport`, `Endpoint.__sockets__/0`, `check_origin`, `connect_info`, auth, or draining | `docs/phoenix-integration.md` |
| touch `WebTransportTransport`, fallback (`WT -> WS -> LongPoll`), `certHash`, or `phoenix.js` contract | `docs/client-fallback.md` |
| touch `Lanes`, `LaneSerializer`, stream priority, backpressure, flow control, causal barriers, or datagrams | `docs/scheduling-and-flow-control.md` |
| check deliberately deferred ideas (MoQ relay, `stream/3` splitting, HTTP/3 static serving) | `docs/deferred-backlog.md` |

A task that crosses Elixir and JS (such as wire framing, auth handshakes, or causal ordering
barriers) requires both `lib/AGENTS.md` and `assets/AGENTS.md`.

## Naming

- Repository and JS/npm package: `phoenix_wtransport` (`assets/js/phoenix_wtransport.js`)
- OTP application, Hex package, telemetry prefix, and Elixir source/test directories (`lib/phoenix_wtransport/`, `test/phoenix_wtransport/`): `phoenix_wtransport` (`:phoenix_wtransport`, never `:"phoenix-wtransport"`)
- Elixir module namespace: `PhoenixWebTransport` (`PhoenixWebTransport.Quic.Listener`, `PhoenixWebTransport.LaneSerializer`, etc.)

## Layout

```
mix.exs                                   Library deps (pure-Erlang quic) & aliases
.credo.exs                                Credo & ExSlop lint configuration
package.json                              JS package entry pointing to assets/js/phoenix_wtransport.js
PLAN.md                                   Architecture trade-offs (A vs B) and checkbox roadmap
docs/
  SPEC.md                                 Original protocol spec, split rule, and measurements
  backends.md                             Decision record: erlang_quic backend & socket_backend (:gen_udp | :socket)
  phoenix-integration.md                  Decision record: Phoenix coexistence, Socket.Transport parity, auth
  client-fallback.md                      Decision record: WT -> WS -> LongPoll state machine & URL handling
  scheduling-and-flow-control.md          Decision record: Lane scheduling, QUIC pacing, ordering, datagrams
  deferred-backlog.md                     Deferred work & polish items with explicit revisit triggers
lib/
  AGENTS.md                               Elixir/OTP, security, telemetry, and backend invariants
  phoenix_wtransport.ex                   Public facade, runtime controls, and persistent_term registration
  phoenix_wtransport/
    backend.ex                            Backend behaviour and resolution (:quic | :auto)
    cert.ex                               13-day ECDSA P-256 pure-OTP dev cert & SHA-256 fingerprint
    connect_info.ex                       Phoenix.Socket.Transport connect_info & auth_token decoder
    drainer.ex                            Batched shutdown drainer for active WebTransport sessions
    frame.ex                              Bounded length-prefixed stream framing (:text, :binary, :auth)
    lane_scheduler.ex                     O(1) :queue per slot, 3-tier isolation, shortest-first drain
    lanes.ex                              Shared lane routing, causal barrier & datagram envelope helpers
    lane_serializer.ex                    Phoenix.Socket.Serializer splitting component deltas
    origin.ex                             Phoenix check_origin parity (true/false/list/wildcard/:conn/MFA)
    plug.ex                               Optional Endpoint plug (Alt-Svc header + /_wt/token)
    router.ex                             Endpoint.__sockets__/0 introspection & param/glob routing
    session_engine.ex                     Shared protocol core driving Phoenix.Socket.Transport
    supervisor.ex                         Registry, DynamicSupervisor, Listener, and Drainer tree
    token.ex                              Signed short-lived Phoenix.Token session credential helper
    quic/                                 Pure-Erlang erlang_quic backend (gen_udp default, :socket opt-in)
assets/
  AGENTS.md                               Browser WebTransport JS, fallback, and resource rules
  js/phoenix_wtransport.js                WebSocket-shaped client transport for LiveSocket / Socket
test/
  phoenix_wtransport/                     Unit & end-to-end erlang_quic integration tests
  js/                                     Node unit tests for WebTransportTransport
demo/
  AGENTS.md                               Phoenix v1.8 / LiveView / Tailwind rules for the demo app
  ...                                     Side-by-side WebSocket vs WebTransport Phoenix demo app
scripts/
  impair.sh                               macOS dummynet traffic shaping for benchmark reproduction
.agents/skills/                           Repo-local agent skills (elixir)
```

## Rules for every task

- **You MUST read every `docs/*.md` file related to the task IN FULL, from the first line to
  the last, before you build, change, review, or discuss anything.** Related means every file
  the index above points to for what the task touches, and every doc those files send you
  to. A `head`, a range slice, a grep hit, or remembering from an earlier session is NOT
  reading it: open it and read it to the end. A decision missed because a doc was read in
  pieces counts as broken, and the work gets redone. When reporting, name the docs read in full.
- **Before you read, write, or discuss anything under `lib/`, `test/`, `assets/`, or `demo/`,
  you MUST read that side's `AGENTS.md` IN FULL**, every line to the end.
- **Skills are reference, not repo rules. Every `AGENTS.md` file overrides every skill,
  always.** Where `.agents/skills/elixir/SKILL.md` disagrees with an `AGENTS.md` file, the
  `AGENTS.md` file wins and the conflicting part of the skill is ignored.
- **Track every architectural decision and mistake in `docs/`.** When a design decision is
  made with the user — **what was chosen, what was rejected and why, trade-offs, and an
  explicit revisit trigger** — record it in `docs/` (one file per area) with a row in the
  index table above. When a past decision turns out to be flawed or an assumption breaks in
  practice, update the corresponding `docs/*.md` file with a dated revision note explaining what
  broke and why the design changed so mistakes are never repeated. `AGENTS.md` says *what to
  do*; `docs/` says *why* and *when to revisit*.
- **Respect deferred scope (`docs/deferred-backlog.md`).** Do not implement items marked
  deferred unless their revisit trigger is met or the user explicitly asks for them.
- **Read the relevant implementation directly and completely before discussing or changing a
  feature.** Assume nothing you have not verified in the code itself, and state plainly what
  you have not checked.
- **Never duplicate wire/protocol behavior across backends silently.** Changes to framing,
  origin/auth checks, Phoenix socket lifecycle, or lane splitting belong in shared modules
  tested independently of a specific QUIC stack.
- **Update `PLAN.md` checkboxes as roadmap items ship** (only after verification checks pass).
- **Push back on a design decision you disagree with** instead of implementing it silently:
  name the problem, explain the alternative and why, and let the user decide.
- **Always verify your work** before finishing using the checks under `## Tools`.

## Tools

### Library (`phoenix_wtransport` / `:phoenix_wtransport` root)
- `mix compile --warnings-as-errors`
- `mix format --check-formatted`
- `mix credo --all --strict`
- `mix test`
- `mix precommit`
- `node --test test/js/phoenix_wtransport.test.mjs`

### Demo (`demo/`)
- `cd demo && mix setup`
- `cd demo && mix phx.server` (`:gen_udp` default, or `WT_SOCKET_BACKEND=socket` on Linux OTP 27+)
- `cd demo && mix precommit`
