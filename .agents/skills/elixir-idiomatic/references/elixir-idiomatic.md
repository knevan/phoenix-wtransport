# Core Elixir, OTP, Performance & Testing Reference

Detailed guidelines for idiomatic Elixir, BEAM runtime efficiency, OTP concurrency, core security, and ExUnit testing.

---

## Naming & Function Design

- Use `snake_case` for functions, variables, atoms, and module attributes; `PascalCase` for modules (`MyApp.Accounts.User`) matching `snake_case` file names (`user.ex`).
- Name functions descriptively (`calculate_total_price/2`, not `calc/2`).
- Predicate naming:
  - End boolean predicates with `?` (e.g., `valid?/1`, `empty?/1`).
  - Reserve `is_*` prefixes strictly for guard-safe boolean checks (e.g., `defguard is_positive_integer(n)`).
  - Never combine `is_` with a trailing `?`.
- Bang functions end with `!` for raising versions (e.g., `get!/1`).
- Use `do_` only for recursive workers or internal implementations directly backing a public function; otherwise choose a descriptive private function name.
- Expose single-item functions and compose them with `Enum.map/2`, `Stream`, `Task.async_stream/3`, etc. Do not create thin collection wrappers that merely mirror `Enum`, `Stream`, or `Task` without adding domain semantics, invariants, instrumentation, or reusable configuration.
- Extract private helpers when they clarify pipeline stages, name domain intent, or reduce cyclomatic complexity; avoid trivial one-line wrappers that obscure control flow without improving readability.
- Prefer standard library functions wherever possible. Only introduce macros when explicitly requested or when code generation is genuinely required.

---

## Typespecs, Docs & Gradual Type System

- Add `@moduledoc """..."""` to every public module (even a concise one-line summary), and `@moduledoc false` to modules that are intentionally internal. Never leave a module without `@moduledoc`.
- Add `@spec` to stable public APIs, behaviours/callbacks, and functions whose contracts are not obvious.
- Define domain-specific `@type` / `@opaque` types where they clarify contracts and improve Dialyzer analysis; document non-obvious public types with `@typedoc`.
- Treat Elixir compiler type warnings separately from `@spec`/Dialyzer diagnostics; never reach for broad `dynamic()` annotations merely to silence legitimate warnings.

---

## Data Structures, Pattern Matching, Guards & Pipes

### Data Structures & Access
- Use structs (`defstruct [...]`, `@enforce_keys` where appropriate) when the domain shape is known and stable.
- Use maps for dynamic key-value data or shapes not represented by a domain struct.
- Prefer keyword lists primarily for function options (`[timeout: 5_000, retries: 3]`) and DSL-style configuration.
- Prepend to lists (`[new | list]`), never append in loops (`list ++ [new]`).
- Prefer `MapSet` when membership checks are repeated, uniqueness is part of the domain model, or set operations are needed. For small lists or a single lookup, `Enum.member?/2` is simpler and often cheaper.
- Pattern match first; use `Access` (`get_in/2`, `map[:key]`) only for dynamic or optional nested maps. Remember structs do not implement `Access` by default.

### Pattern Matching & Guards
- Prefer pattern matching and guards in function heads over `if`/`else` or nested `case` in function bodies.
- Prefix intentionally unused named variables with `_` (e.g., `_context`); use bare `_` when the value is completely irrelevant.
- Destructure function arguments when it makes required fields and invariants clearer, but avoid matching fields the function does not use—especially at public or cross-module boundaries.
- Use `map_size(map) == 0` to match an empty map; `%{}` matches any map.
- State guard conditions positively (what is accepted, not every rejected shape), e.g., `when is_binary(name) and byte_size(name) > 0`.
- Keep guards concise and strictly guard-safe. Remember a failed guard falls through to the next clause and raises `FunctionClauseError` if no clause matches.

### Pipe Operator & Collections
- Use `|>` when expressing a clear sequence of transformations on one conceptual value, with the transformed data as the first argument and one step per line. Do not introduce a pipeline solely because there are two calls.
- Prefer assigning a pipeline result before branching when clearer; piping into `case` is acceptable for a short terminal branch.
- Use `then/2` sparingly, only when transforming before matching is genuinely cleaner.
- Consider comprehensions (`for`), `Enum.flat_map/2`, or `Enum.reduce/3` when mapping and filtering large collections in a single pass remains clear; do not sacrifice readability just to eliminate a tiny second traversal.
- Prefer `Enum.reduce/3` and `Enum` helpers over manual recursion; when recursion is warranted, detect base cases via pattern matching in function heads.

---

## Error Handling & Failure Semantics

- Return `{:ok, result}` and `{:error, reason}` tuples for operations that can fail and where the caller should make a meaningful decision.
- Use `with` for short happy-path chains where every step returns compatible success/error shapes. Keep `else` small and generic.
- Avoid step-tagging every `with` clause solely to route unrelated failure shapes through one large `else`. Instead, normalize domain errors at layer boundaries, extract orchestration helpers, or use `case` when failures need operation-specific handling.
- Do not hide or collapse meaningful error contracts merely to preserve a pipeline. Transform errors only when adding domain context or explicitly translating across architectural boundaries.
- Avoid raising exceptions for control flow, and avoid `throw`/`catch` except for rare non-local returns.
- Rescue only at boundaries that add context, translate protocols, perform required cleanup, or apply an intentional recovery policy—never catch broad exceptions merely to keep running past invariant violations.
- Provide/use bang (`!`) variants when failure indicates a programmer error, violated invariant, invalid trusted configuration, or unrecoverable condition at that API boundary.
- Prefer non-bang variants for external services, user input, expected absence, transient infrastructure errors, and any failure callers may retry, translate, log, or present.
- Never assume downstream or external systems always return valid data.
- Use unified domain error types when callers need consistent handling across multiple subsystems or integrations.
- Apply "let it crash" to supervised processes only when restarting from clean state is an intentional, safe recovery strategy.

---

## Compile-Time Hygiene & Configuration

- Minimize compile-time dependencies: avoid calling other application modules in module bodies, avoid unnecessary `import`/`use` across contexts, and prefer `alias` + runtime calls so incremental compilation stays fast.
- Use module attributes (`@foo`) only for genuine compile-time constants—never capture runtime configuration or dynamic external values in module attributes.
- Use `Application.compile_env/3` only when a setting genuinely affects compilation. Prefer runtime configuration (`config/runtime.exs`) for deploy-specific values and secrets.
- Avoid calling `Application.get_env/3` repeatedly in hot paths. Resolve runtime config once at startup/process init and store it in process state, pass it explicitly, or use `:persistent_term` for read-heavy, rarely updated values.
- Avoid the process dictionary (`Process.put/2`, `Process.get/1`); it creates hidden mutable state and is usually unidiomatic.

---

## GenServer, Processes & Concurrency

### Process Design & State Ownership
- Use `GenServer` only when an entity genuinely requires serialized mutable runtime state, process lifecycle, timers, message handling, resource ownership, or concurrency coordination.
- Do NOT create one `GenServer` per persistent domain record merely to model object identity or wrap database access.
- Define explicitly whether the database, process state, event log, or external system is the authoritative source of truth.
- Never perform slow I/O or heavy work inside `init/1` (it blocks the supervisor). Return `{:ok, state, {:continue, :load}}` and perform initialization in `handle_continue/2`.
- For read-heavy caches, do not serialize all reads through a single `GenServer` mailbox; store entries in `ETS` (with a `GenServer` as table owner/writer) or use a battle-tested library (`Cachex`, `Nebulex`).
- Handle every expected `handle_info/2` message explicitly. Add a catch-all only when unknown messages are intentionally tolerated—log a bounded event name/category rather than arbitrary raw payloads, or let the process crash if an unknown message indicates a broken protocol.
- Prefer direct PID/reference passing when practical. Use `Registry`-backed `:via` tuples when processes need stable, dynamically derived local names.

### Process Communication & Tasks
- Use `GenServer.call/3` when acknowledgement, synchronous ordering, or a response is required. Remember `call` is not a substitute for bounded admission control or demand-driven backpressure.
- Use `GenServer.cast/2` only for intentionally asynchronous, best-effort commands with explicitly designed overload and failure semantics.
- Use `Task.async/1` + `Task.await/2` (or `Task.yield/2` + `Task.shutdown/2`) for short-lived tasks whose lifecycle belongs to the caller. Never spawn linked `Task.async` work and discard the handle.
- Use `Task.Supervisor` for dynamically supervised tasks or when link/failure semantics must be decoupled from the caller.

### Concurrency, Timeouts & Supervision
- Distinguish I/O-bound vs CPU-bound workloads before choosing concurrency, timeout, and scheduling strategies.
- Set `max_concurrency` deliberately: near `System.schedulers_online()` for CPU-bound work; derived from downstream capacity, DB/HTTP pool sizes, rate limits, memory, and latency budgets for I/O-bound work.
- When using `Task.async_stream/3`:
  - Consume every stream element and handle both `{:ok, value}` and `{:exit, reason}` according to the operation's contract.
  - Set `:timeout` and `:on_timeout` deliberately (remember the default `:on_timeout` is `:exit`, which crashes the caller on timeout; use `:on_timeout: :kill_task` when timeouts should be handled as `{:exit, :timeout}`).
  - Set `ordered: false` only when consumers do not depend on input order (reduces buffering and head-of-line blocking, but changes result order).
- Design bounded admission and overload behavior: use demand-driven pipelines (`Broadway`, `GenStage`) where appropriate, and enforce limits at ingress, queues, pools, rate limiters, and brokers.
- Derive timeouts from the caller's deadline, measured latency, failure semantics, and downstream capacity—never tweak defaults arbitrarily. Ensure nested calls consume a bounded share of the overall latency budget.
- Default to `:one_for_one` supervision. Use `:rest_for_one` or `:one_for_all` only when restart coupling is an explicit invariant and child startup order accurately reflects dependency order.

---

## Resource Efficiency & Binaries

- Prefer iodata/iolists when assembling large or repeated output for APIs that accept iodata. Prefer ordinary string interpolation for small data or when the consumer requires a binary.
- Use `Enum` for eager transformations when results must be materialized; use `Stream` when lazy production, early termination, or avoiding large intermediate allocations provides measurable benefit.
- Remember `Stream` caveats:
  - Wrapping an already materialized list in `Stream` does not reduce memory retained by the source list.
  - Keep `Stream` transformations free of hidden side effects when possible.
  - A `Stream` performs no work until enumerated and may execute zero, one, or multiple times depending on consumption.
- In binary parsers, match fixed-size headers and validated length fields before variable-size payloads, and bound payload sizes before allocating, copying, or recursively parsing externally controlled binaries.
- If a long-lived process (e.g., `GenServer`) retains a small sub-binary sliced from a very large binary, consider `:binary.copy/1` to release the reference to the parent binary—only when the process is long-lived, the slice is small, and profiling confirms meaningful retention.

---

## Security (Core BEAM)

- Never call `String.to_atom/1` on untrusted or externally controlled input (atoms are not garbage-collected and can crash the VM).
- Even `String.to_existing_atom/1` raises `ArgumentError` for unloaded atoms and can leak internal atom names; prefer explicit allowlist maps or pattern matching (`%{"asc" => :asc, "desc" => :desc}`).
- Never decode untrusted JSON with `keys: :atoms` or `keys: :atoms!`. Prefer the stdlib `JSON` module (Elixir 1.18+) or `Jason` consistently with the project's dependencies.
- Never use Erlang external term format as a public serialization format for untrusted inputs. If legacy compatibility requires `:erlang.binary_to_term/2`, enforce strict byte-size limits, pass `[:safe]`, and validate the decoded structure strictly.
- Compare secrets or authentication tokens using constant-time comparison (`:crypto.hash_equals/2` on fixed-length cryptographic digests or equal-length binaries, or `Plug.Crypto.secure_compare/2` when `Plug` is available) after validating expected representation and length. For variable-length secrets, compare fixed-length cryptographic digests when the protocol permits.

---

## ExUnit Testing

- Default to `use ExUnit.Case, async: true` whenever tests are isolated. Switch to `async: false` explicitly if a test touches global state.
- Never call `Application.put_env/3` or modify globally named processes inside `async: true` tests; inject config via function options, process state, or test-scoped supervisors (`start_supervised!/1`).
- Never use `Process.sleep/1` to synchronize asynchronous behavior in tests. Use deterministic synchronization: `assert_receive` / `assert_received`, process monitors (`Process.monitor/1`), `:sys.get_state/1`, or telemetry test handlers.
- Define behaviours for external boundaries and mock them with `Mox` (using `verify_on_exit!` and private allowances) rather than monkey-patching internal modules.
- Test both happy paths and meaningful failure contracts (validation errors, timeouts, task exits, unauthorized access, and boundary edge cases).
