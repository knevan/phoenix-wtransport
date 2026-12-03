# lib

Rules for all Elixir library code and tests (`lib/` and `test/`). The root `AGENTS.md`
applies too.

## Reference skill to consult

When working on Elixir, OTP, or tests, consult `.agents/skills/elixir/SKILL.md`.

### `AGENTS.md` always wins over skills

**Skills are reference material, not repo rules.** Every `AGENTS.md` file overrides
`.agents/skills/elixir/SKILL.md`, always. Where the skill disagrees with an `AGENTS.md`
file, `AGENTS.md` wins and the conflicting part of the skill is ignored.

## Library Invariants

Read the linked `docs/*.md` file in full before changing any of these areas:

- **Pure-Erlang `erlang_quic` backend (`docs/backends.md`)**: `erlang_quic` (`{:quic, "~> 3.3.2"}`)
  is the sole zero-native-build backend (`gen_udp` default, opt-in `socket_backend: :socket`
  for Linux OTP `socket` NIF GRO/GSO). Keep `mix test` and builds free of native C/NIF
  dependencies.
- **Single protocol core (`docs/phoenix-integration.md`)**: wire framing, origin validation,
  path routing, `connect_info` extraction, `LaneSerializer` unpacking, and `Phoenix.Socket.Transport`
  lifecycle (`connect/1`, `init/1`, `handle_in/2`, `handle_info/2` including 3/4/5-tuple `:stop`,
  `terminate/2`) live in `SessionEngine`, cleanly decoupled from `Quic.Session`.
- **Bounded binary & queue memory (`docs/scheduling-and-flow-control.md`)**:
  - `Frame.decode` must validate frame length bounds (`max_frame_size` and `len >= 1`) before
    accumulating or slicing untrusted payloads.
  - Outbound parked buffers must use O(1) `:queue` structures, incremental byte counters, and
    per-lane plus global caps so one slow heavy component cannot starve lane `0` or exhaust RAM.
  - Never perform O(N) `list ++ chunks` or `List.flatten` in hot send/retry loops.
- **Process lifecycle & supervision (`docs/phoenix-integration.md`)**:
  - Per-connection session processes belong under a `DynamicSupervisor` and `Registry` (target
    in `PLAN.md`) rather than naked unsupervised `GenServer.start/2`.
  - Never crash a session with `MatchError` on transient QUIC stream errors (such as
    `open_unidirectional_stream` returning `{:error, :stream_limit}` or `:closed`);
    degrade to control lane `0` or close cleanly.
- **Security & Dev Certs**:
  - Never call `String.to_atom/1` on untrusted network/header/path input.
  - Never log raw `auth_token`, `Phoenix.Token` secrets, or full query strings in `Logger`
    or `:telemetry` metadata.
  - `Cert` must not rely exclusively on macOS Homebrew OpenSSL paths (`/opt/homebrew/...`);
    pure-OTP `:public_key` ECDSA P-256 generation is preferred (`PLAN.md`).

## Elixir & OTP Conventions

- Follow `snake_case` for functions/variables/atoms, `PascalCase` for modules, trailing `?`
  for predicates (never `is_*?`), and `is_*` reserved for guard-safe checks.
- Add `@moduledoc` (`@moduledoc false` for internal modules) to every module and `@spec` on
  public APIs and behaviour callbacks.
- Prefer pattern matching in function heads and `with`/`case` over nested conditionals; avoid
  `rescue` or `throw`/`catch` for control flow.
- Prefer iodata/iolists for wire encoding (`Frame.encode/2`, `LaneSerializer.encode!/1`) until
  an underlying C/Erlang API explicitly requires a flat binary.
- Use `:telemetry.span/3` / `:telemetry.execute/3` with bounded-cardinality metadata instead
  of logs for transport metrics.

## Testing Rules

- `mix test` at the repo root MUST run purely with zero native build dependencies (`erlang_quic`).
- Prefer real `erlang_quic` / `quic_h3` round-trip tests and pure unit tests over heavy
  mocking, and use `Process.monitor/1` + `assert_receive` instead of `Process.sleep/1`.
