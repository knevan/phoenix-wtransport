---
name: elixir-idiomatic
description: Write, review, and refactor idiomatic, production-ready Elixir code across core language patterns, OTP concurrency, BEAM security, performance, and ExUnit testing. Use whenever writing, debugging, reviewing, or designing Elixir modules, GenServers, Supervisors, Tasks, streams, or ExUnit tests.
license: Apache-2.0
metadata:
  version: "1.0.0"
---

# Elixir Idiomatic Engineering

Production-grade guidelines for core Elixir and BEAM/OTP applications, covering language idioms, concurrency, runtime efficiency, BEAM security, and ExUnit testing.

## Reference Guides (Load On Demand)

Read the reference guide before making non-trivial changes:

- **Core Elixir, OTP, Performance, BEAM Security & ExUnit Testing:** read `references/elixir-idiomatic.md` when designing modules, pattern matching, error contracts, GenServers/Supervisors, `Task.async_stream`, streams/binaries, or ExUnit tests.

## Non-Negotiable Invariants

Never violate these rules:

1. **No atom table exhaustion:** Never call `String.to_atom/1` or `Jason.decode!(body, keys: :atoms)` / `keys: :atoms!` (or equivalent unsafe atom decoding) on untrusted input. Prefer explicit allowlist maps or pattern matching over `String.to_existing_atom/1`.
2. **No unsafe external term decoding:** Do not accept Erlang external term format (`:erlang.binary_to_term/1`) from untrusted callers. Prefer JSON; if external terms are unavoidable for compatibility, enforce strict byte-size limits and pass `[:safe]` (note: `[:safe]` does not prevent CPU/memory exhaustion).
3. **Constant-time secret comparison:** Compare fixed-length cryptographic digests or equal-length secrets with `:crypto.hash_equals/2` (or `Plug.Crypto.secure_compare/2` when `Plug` is available) after validating expected representation and length.
4. **Do not model persistent records as GenServers:** Never spawn one `GenServer` per persistent domain record merely to mimic OOP objects. Use `GenServer` only when serialized mutable runtime state, process lifecycle, timers, resource ownership, or coordination is genuinely required.
5. **No slow I/O in `GenServer.init/1`:** Never block supervisor startup with slow I/O or heavy work inside `init/1`. Return `{:ok, state, {:continue, :load}}` and initialize asynchronously in `handle_continue/2`.
6. **No silent failure swallowing:** Never ignore errors, `{:exit, reason}` outcomes, or unexpected messages. Never use `rescue` for control flow.
7. **No leaked debug output:** Never leave `IO.inspect`, `IO.puts`, or `dbg` in committed production code (`IO` is fine for intentional CLI/Mix task output).
8. **No flaky async tests:** Never use `Process.sleep/1` for test synchronization, and never mutate global state (e.g., `Application.put_env/3`) inside `async: true` tests.

## Classic Elixir Pitfalls to Avoid

- **Immutable rebinding in blocks:** Variables assigned inside `if`/`case`/`cond` do not mutate outer bindings. Always capture the expression result:
  ```elixir
  # Good
  status = if active?, do: :active, else: :inactive

  # Bad (does not update outer `status`)
  if active?, do: status = :active
  ```
- **Structs do not implement `Access`:** Never index a struct with `struct[:key]`; use `struct.key` or pattern matching. Do not use `map.key` on string-keyed or optional maps (use pattern matching, `Map.get/3`, or `Access` for dynamic/optional keys).
- **Empty map matching:** `%{}` matches *any* map. Check `map_size(map) == 0` (or `map == %{}`) when matching a truly empty map.
- **No `return` and no list bracket indexing:** The last expression in a block is always returned. Never use `list[0]`; use pattern matching or `Enum`.
- **Single-mailbox cache bottleneck:** Do not funnel read-heavy cache reads through a single `GenServer.call/2`; use `ETS` (with a `GenServer` as owner/writer) or a dedicated cache library.

## Core Everyday Defaults

- **Naming:** `snake_case` for files, functions, variables, atoms, and module attributes; `PascalCase` for modules matching file paths (`MyApp.Accounts.User` in `accounts/user.ex`). Predicates end with `?` and never start with `is_`; reserve `is_*` strictly for guards. Use `!` for raising variants; use `do_` only for recursive workers or direct internal counterparts of a public function.
- **Control flow:** Prefer pattern matching and positive guards in function heads over nested `if`/`case`. Use `with` for short happy-path chains with compatible shapes; keep `else` small and avoid step-tagging every clause—switch to `case` or normalized domain errors when per-step handling is needed.
- **Pipelines:** Use `|>` for clear sequences of transformations on one conceptual value (first argument = transformed data), one step per line. Use `then/2` sparingly.
- **Docs & specs:** Add `@moduledoc` to every module (`@moduledoc false` for intentional internals). Add `@spec` and `@typedoc` to stable public APIs, callbacks, and non-obvious contracts. Treat compiler type warnings separately from Dialyzer; never abuse `dynamic()` to hide real warnings.
- **Architecture & compile-time hygiene:** Respect public module and domain boundaries, avoid circular dependencies, avoid compile-time cross-module calls in module bodies, and avoid the process dictionary or unnecessary macros.
- **OTP & runtime defaults:** Prefer runtime config (`config/runtime.exs`) over `Application.compile_env/3` for deploy settings; use `Task.Supervisor` for dynamic tasks and `Task.async_stream/3` with explicit `:timeout`, `:on_timeout`, and `:max_concurrency`; prefer stdlib `JSON` (Elixir 1.18+) or `Jason` consistently with project dependencies.

## Verification Before Finishing

After editing Elixir code, run the checks available in the target repository:

1. `mix format --check-formatted`
2. `mix compile --warnings-as-errors`
3. `mix test` (or targeted test file first, then full suite if feasible)
4. `mix credo` / `mix dialyzer` if configured in `mix.exs`
