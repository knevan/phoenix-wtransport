# Backend Architecture: `erlang_quic` (`gen_udp` + Opt-in OTP `socket`)

Tracks the QUIC / HTTP/3 server backend decision, why the prototype `cowboy` + `quicer`
(`msquic` NIF) backend was stripped out, and how `socket_backend: :socket` works.

## Decision: Pure-Erlang `erlang_quic` Only (`gen_udp` Default, Opt-in `:socket` NIF)

- **Chosen (`erlang_quic` `~> 3.3.2`)**:
  - `PhoenixWebTransport.Quic.Listener` and `PhoenixWebTransport.Quic.Session` built on
    `benoitc/erlang_quic` are the sole WebTransport backend.
  - Default UDP I/O uses `:gen_udp` for cross-platform compatibility (Windows, macOS, Linux,
    minimal containers) with zero C toolchain, `cmake`, or OpenSSL 3 install required.
  - Linux deployments on OTP 27+ can opt into `socket_backend: :socket` (top-level listener
    option or inside `quic_opts`) to enable `erlang_quic`'s OTP `socket` NIF path with UDP
    GRO (`UDP_GRO`) and per-message GSO (`UDP_SEGMENT`) packet batching; non-Linux platforms
    fall back automatically to `:gen_udp` inside `quic_socket:open/2`.

## Rejected / Removed Alternatives

1. **Retain `cowboy` + `quicer` (`msquic` NIF) as an optional second backend**:
   - *Originally kept in Phase 1* with `optional: true, runtime: false` as a C-level benchmark
     baseline, **then stripped out on 2026-12-03** because:
     - `Cowboy.Handler` lacked feature parity with `Quic.Session` (`LaneScheduler` 3-tier
       isolation, per-lane/global byte caps, `:reset_lane` / `:drop_oldest` overflow policies,
       `get_send_queue_info/1` congestion pacing, runtime `session_info`/`path_stats`/
       `set_congestion_control`/`set_stream_deadline`, `DynamicSupervisor` per-session
       supervision, and causal barrier `wait_map` tracking).
     - Maintaining `cowboy` + `quicer` required `cmake`, OpenSSL 3, `quictls` submodule init,
       `ERL_COMPILER_OPTIONS` `COWBOY_QUICER` builds (`scripts/build_quic.sh`), and either
       process-dictionary peeking (`Process.info(conn_pid, :dictionary)`) or an upstream
       Cowboy patch (`patches/0001-cowboy-webtransport-set-stream-priority.patch`).
     - `erlang_quic` already exposes OTP `socket` NIF GRO/GSO (`socket_backend: :socket`) on
       Linux alongside `get_send_queue_info/1`, `get_path_stats/1`, `set_congestion_control/2`,
       RFC 9218 urgency, and RFC 9297 datagrams without native build friction.
2. **Rustler `wtransport-elixir` NIF**:
   - *Rejected because*: introduces a Rust toolchain / NIF maintenance boundary when pure
     Erlang `erlang_quic` already satisfies protocol requirements.

## Historical Lessons Learned

- **2026-12-03 — Bumped `erlang_quic` (`quic`) to `3.3.2` & strict X.509/HTTP3 invariants**:
  - *What changed*: bumped `:quic` from `2.1.0` to `3.3.2` (`notify_streams_available`,
    `stream_reset_final_size`, `defer_requests_until_settings`, `:quic_h3_capsule` codec,
    `:quic.get_server_port/1`, stricter `quic_cert.validate_server/4`).
  - *Cert requirement*: `:quic_cert.validate_server/4` rejects certs missing KeyUsage
    `digitalSignature`, ExtendedKeyUsage `id-kp-serverAuth`, or IPv6 loopback SAN encoded as a
    16-byte binary (`<<0::120, 1::8>>` for `::1`). Pure-OTP `Cert` satisfies all three.
  - *Control lane header bug*: `Quic.Session` eagerly opened control lane `0` on `CONNECT`
    and discarded the returned `[header]` iodata (`0x54` + `session_id` + `<<0::32>>`).
    The first `:text` frame (`0x00`) was then parsed by `quic_h3` as unidirectional stream
    type `0x00` (`H3_STREAM_CREATION_ERROR`, `"duplicate control stream"`). Always enqueue
    the stream header immediately whenever opening a unidirectional lane stream.
- **2026-12-03 — Windows `:gen_udp` `{:ipv6_v6only, false}` `:einval` quirk**:
  - *What happened*: hardcoding `[:inet6, {:ipv6_v6only, false}]` in `Quic.Listener` fails on
    Windows `:gen_udp` with `{:error, :einval}` (`quic_listener` fails to start).
  - *Fix rule*: `Quic.Listener.probe_dual_stack_opts/0` opens and closes an ephemeral UDP
    socket with `[:binary, :inet6, {:ipv6_v6only, false}]`, using `[:inet6, {:ipv6_v6only, false}]`
    only when supported (Linux/macOS dual-stack) and falling back cleanly to `[]` (`0.0.0.0`
    IPv4) on Windows.
  - *2026-12-03 browser test revision*: Because Windows binds IPv4 `0.0.0.0` only while browsers resolve `localhost` to `::1` first (`net::ERR_CONNECTION_RESET`), `Quic.Listener` records `:dual_stack?` in `PhoenixWebTransport.register/1` so `PhoenixWebTransport.default_url/1` uses `127.0.0.1` instead of `localhost` when IPv6 dual-stack is unavailable (matching `Cert`'s `127.0.0.1` IP SAN).
- **2026-12-03 — Guard `socket_backend: :socket` to Linux in `Quic.Listener`**:
  - *What happened*: passing `socket_backend: :socket` on Windows caused `erlang_quic`'s
    `quic_socket:open/2` to fall back internally to `gen_udp` (sending `{udp, ...}` messages)
    while `quic_listener` held `socket_backend = socket` (matching only `{gro_packets, ...}`),
    silently dropping incoming UDP packets (`:connect_timeout`).
  - *Fix rule*: `Quic.Listener.resolve_socket_backend/1` only forwards `:socket` when
    `:os.type() == {:unix, :linux}` and resolves `:socket` / `:auto` to `:gen_udp` on
    Windows/macOS so shared cross-OS configs always work safely.
- **2026-12-14 — Zero-downtime TLS certificate hot-reload via `erlang_quic` `sni_callback`**:
  - *Chosen*: `Quic.Listener` keeps active `{cert, cert_chain, key}` in a `read_concurrency: true`
    ETS table and supplies a default `sni_callback` in `quic_opts` (respecting any user-supplied
    `sni_callback`). `PhoenixWebTransport.reload_certs/1` (and optional periodic mtime/dev-cert
    checking via `cert_reload_interval_ms`, default `60_000` ms) unwraps PKCS#8 `PrivateKeyInfo`
    via `:public_key.pem_entry_decode/1` and cryptographically verifies that the private key
    matches the leaf certificate's public key (`verify_cert_key_match/2`, returning
    `{:error, :cert_key_mismatch}` on mismatched/half-rotated ACME files) before swapping the
    ETS entry and updating `:cert_hash` in `:persistent_term`, emitting
    `[:phoenix_wtransport, :listener, :cert_reloaded]` without restarting the UDP socket or
    dropping active sessions.
  - *Rejected*: restarting `quic_h3` on cert renewal (drops all live QUIC connections and causes
    thundering-herd reconnects).

- **2026-12-03 — Stripped `cowboy` + `quicer` backend**:
  - Removed `PhoenixWebTransport.Cowboy.*`, `scripts/build_quic.sh`, `patches/`, and
    `:cowboy`/`:quicer` dependencies in favor of a single `erlang_quic` backend with
    top-level `socket_backend: :gen_udp | :socket` forwarding.

## Trade-offs

- Standardizing on `erlang_quic` eliminates C/NIF build issues and dual-backend drift; if a
  future workload exceeds pure-Erlang packet/TLS throughput even with `socket_backend: :socket`
  (Linux GRO/GSO), an optional external NIF adapter package can still implement
  `PhoenixWebTransport.Backend` without burdening the core package.
- Note from `deps/quic/src/quic_listener.erl` & `quic_socket.erl`: `socket_backend: :socket`
  cannot be combined with QUIC `preferred_address` (`preferred_address_requires_gen_udp`, unused
  here) and reads `{ip, Addr}` from `extra_socket_opts` (ignoring `{:ipv6_v6only, false}`).

## Revisit Trigger

- Revisit adding an external `msquic` / Rust `wtransport` adapter package only if real-world
  Linux benchmarks with `socket_backend: :socket` (GRO/GSO) demonstrate Erlang `:crypto` /
  packet parsing CPU saturation at target connection scale.
