# Scheduling, Flow Control, & Cross-Lane Ordering

Tracks how `phoenix_wtransport` avoids head-of-line blocking, prevents memory exhaustion,
isolates slow consumers, handles cross-lane ordering, and exposes fine-grained QUIC controls.

## Decision: Priority `:queue` + Watermark Pacing + 3-Tier Lanes + Causal Barriers

- **Chosen (`PLAN.md` Phase 4)**:
  1. **O(1) `:queue` per slot with incremental byte accounting**: replace `parked ++ chunks`
     and `List.flatten` in `Quic.Session` with Erlang `:queue` per lane slot, tracked by
     per-lane and global parked-byte counters.
  2. **Strict priority-ordered / shortest-first drain**: always drain control lane `0` first,
     then drain parked component lanes ordered by urgency / smallest pending frame size.
  3. **Proactive QUIC send-queue pacing (`:quic.get_send_queue_info/1`)**: check `bytes` and
     `congested` before writing bulk chunks (above bulk threshold / active backpressure, never
     on fast-path small/control frames) to `:quic.send_data/4`. When send queue depth crosses
     a soft watermark below `erlang_quic`'s 16 MiB (`16_777_216`) cap, park bulk chunks
     proactively so control and small interactive frames always have immediate headroom without
     hitting `:send_queue_full`. Cache `last_urgency` per slot so `:quic.set_stream_priority/4`
     (`gen_statem:call`) runs only when urgency changes, and use adaptive retry backoff
     (`2ms -> 5ms -> 10ms -> 20ms -> 50ms`) until `erlang_quic` routes `send_ready` to raw
     WebTransport stream callers.
  4. **Manual + adaptive resource & flow-control knobs**:
     - *Inbound (`Client -> Server`)*: surface QUIC receive limits (`max_data`,
       `max_stream_data_bidi_remote`, `max_streams_bidi`, `max_receive_window`,
       `max_owner_queue` via `quic_opts` / top-level flow-control options) paired with early
       `SessionEngine` bounds (`max_frame_size`, `max_in_buf_bytes`, `max_client_streams`).
     - *Outbound (`Server -> Client`)*: because QUIC egress windows (`MAX_DATA` /
       `MAX_STREAM_DATA`) are granted by the *peer* (and `quic_connection` queues up to 16 MiB
       before refusing with `:send_queue_full`), developers must also be able to bound server
       memory/CPU directly via `max_parked_bytes`, per-lane `max_lane_bytes`, `max_lanes`,
       and explicit overflow policy (`:reset_lane | :drop_oldest | :close_session`), while
       smart adaptive defaults (3-tier EMA + urgency caching + bulk watermark pacing) handle
       normal traffic without tuning.
  5. **3-tier lane isolation**: reserve slot `0` for control, slots `1..K` for small
     interactive components (payload EMA < 4 KiB), and slots `K+1..max_lanes-1` for bulk
     components, preventing modulo collisions from trapping small diffs behind heavy diffs or
     overwriting stream priority. Pin each `cid` to its slot until idle reclamation so
     per-component order is never violated.
  6. **Bounded `Frame.decode/2` & inbound limits**: enforce `max_frame_size` (default
     `16_777_216` bytes), `max_in_buf_bytes`, and `max_client_streams` before buffering.
  7. **Bounded outbound frame size & process-wide memory budget**: `max_outbound_frame_bytes`
     (default `16_777_216`) closes a session that tries to emit one oversized frame, and
     `PhoenixWebTransport.MemoryBudget` caps outbound parked bytes across *all* sessions on a
     listener (`max_total_parked_bytes`, default 256 MiB) so N stalled connections cannot
     multiply the per-session cap by N.
  8. **Causal barrier for mixed `push_event` / teardown diffs**: only when a diff splits
     across `> 1` lanes *and* lane `0` carries dependent payload (`e` events or root/component
     removals), attach a lightweight `{lane, seq}` barrier on that lane `0` frame so the
     browser waits (bounded by a 250 ms safety timeout) until companion deltas land. Pure
     component deltas carry zero barrier overhead.
  9. **Opt-in RFC 9297 Datagrams & Runtime Controls**: allow unreliable datagrams for
     ephemeral messages fitting `max_datagram_size` (falling back to streams otherwise), and
     expose `session_info/1`, `path_stats/1`, `set_congestion_control/2`, and opt-in
     `set_stream_deadline/4` (never armed by default per frame since each deadline arms a
     timer inside `quic_connection`).

## Rejected Alternatives

1. **Keep 20 ms polling + modulo `slot_for` + global `@max_parked`**:
   - *Rejected because*: 20 ms fixed polling stalls fast links unnecessarily, `parked ++ chunks`
     and `List.flatten` degrade on big queues, modulo slot sharing reintroduces HoL blocking
     between small and heavy components, and a single stalled heavy lane can exhaust the
     global 64 MiB buffer and kill the whole session.
2. **Open one ephemeral unidirectional stream per frame**:
   - *Rejected because*: exhausts peer `max_streams_uni` limits quickly under 100 ms LiveView
     ticks and pays varint header framing on every message.
3. **Global causal sequence barrier across every frame**:
   - *Rejected because*: reintroduces HoL blocking in the browser reassembly layer whenever
     one large stream stalls or suffers packet loss.

## Trade-offs

- 3-tier slot pinning trades slight slot imbalance if many components suddenly grow large in
  one session; idle reclamation rebalances slots safely once a lane's queue drains and stays
  quiet.
- Proactive watermark pacing (`get_send_queue_info/1`) adds one local `gen_statem` call per
  bulk write batch (amortized across 64 KiB chunks) in exchange for preserving low tail latency
  on interactive lanes.

## Revisit Trigger & Revision Notes

- **2026-12-04 — `max_lane_bytes` silently dropped oversized frames**:
  - *What broke*: `LaneScheduler.enqueue/4` required the **entire** frame to fit
    `max_lane_bytes` (default 8 MiB) before admitting it. A single LiveView diff larger
    than that — which the demo itself advertises (`rows=20000&pad=250` is a ~40 MB diff) —
    was shed by the `:reset_lane` path with **no error and no telemetry a client could see**.
    Because LiveView diffs are deltas, the lost frame is never re-sent: the component's DOM
    froze permanently while `phoenix.js` still reported the socket connected. Reproduced in
    isolation (`40_042_496`-byte frame → `{:overflow, {:reset_lane, 10}}`, `slot_bytes == 0`).
  - *Why the assumption was wrong*: the per-lane cap was written as if frames were divisible
    backlog. They are not: `Quic.Session.send_lane/3` hands the scheduler one already-
    materialized, indivisible frame, so a cap below frame size makes correct traffic
    undeliverable rather than merely backpressured.
  - *Fix*: an **idle** lane (`slot_bytes == 0`) and idle global queue
    (`parked_bytes == 0`) now always admits its next frame, so the caps bound *backlog*
    instead of frame size. Backlog shedding is unchanged (a second frame on a busy lane is
    still shed by the configured policy), and control lane `0` plus `:close_session` still
    fail loudly — silent loss was the bug, a visible close is not.
  - *Guards*: unit coverage in `lane_scheduler_test.exs` for the idle-admission case and the
    still-shed-when-busy case, plus a real `erlang_quic` round-trip in
    `quic_integration_test.exs` proving a 200 KB component diff on a 1 KiB `max_lane_bytes`
    lane arrives intact.

- **2026-12-04 — C: per-frame outbound cap + process-wide shared budget**:
  - *Why*: the idle-lane admission above fixed silent loss, but it also meant a single huge
    frame is now *retained* instead of dropped, and **nothing bounded the aggregate**: the
    per-session `max_parked_bytes` (64 MiB) multiplied by N stalled sessions (100 wedged
    connections could pin 6.4 GB and OOM the node). Measured with `:erlang.memory(:binary)`:
    one 40 MB diff pins ~40 MB (chunking slices the frame via `sub-binary`, so no 2x copy),
    and 5 stalled sessions each queued 38 MB — all alive simultaneously, with no total limit.
  - *Chosen `A`: per-frame cap* — `max_outbound_frame_bytes` (default `16_777_216`, mirroring
    `Frame.default_max_frame_size/0` on the inbound side). A frame above it closes the session
    with `1009` + `[:phoenix_wtransport, :session, :frame_too_large]` telemetry. Rationale: one
    message must not be able to consume the session's whole budget. Rejected silently dropping
    it (that was the original bug) and rejected buffering it whole (that is the OOM vector).
  - *Chosen `B`: shared budget* — `PhoenixWebTransport.MemoryBudget` is one `:atomics` counter
    per listener, ceiling `max_total_parked_bytes` (default 256 MiB, `0`/`:infinity` disables).
    Sessions reserve on enqueue and release per chunk as bytes leave the queue, so the counter
    tracks live parked bytes without a GenServer round-trip in the send path. Denial closes
    that session with `1013` ("Try Again Later") + `:memory_budget_exceeded` telemetry rather
    than growing the node.
  - *Release points*: sent chunks release in `do_drain_slot/4`; every lane-drop path
    (`:reset_lane`, stream closed, stream reset) funnels through `clear_slot_state/2`, which
    returns that slot's remaining bytes. An over-release clamps at zero so the unsigned atomics
    slot can never wrap.
  - *Trade-off*: a LiveView diff above 16 MiB now **disconnects** instead of being delivered.
    That is deliberate — it is visible and recoverable, unlike the previous silent freeze —
    but apps legitimately pushing diffs that large must raise `max_outbound_frame_bytes`.
  - *Known residual*: the budget is per-listener, not per-node; two listeners each get their
    own 256 MiB. Multi-listener deployments should size accordingly.
  - *Guards*: `memory_budget_test.exs` (reserve/deny/release, over-release clamp, nil=unlimited,
    concurrent reservations never exceeding the ceiling), `lane_scheduler_test.exs` for the
    per-frame cap and `frames_remaining/2`, and `quic_integration_test.exs` proving a real
    `erlang_quic` session closes with a `1009` capsule on an oversized outbound frame.

- **2026-12-05 — Idle-lane global room, CAS budget release, and exact `MemoryBudget` parity**:
  - *What broke in follow-up review*:
    1. `LaneScheduler.enqueue/4` required `scheduler.parked_bytes == 0` for idle-lane
       oversized admission, so any unrelated parked byte on another lane (e.g., pulse or
       control lane `0` in the demo) caused an idle lane's > `max_lane_bytes` diff to be
       silently dropped via `:reset_lane` even when `max_parked_bytes` still had room; and
       `handle_overflow(:reset_lane)` dropped the idle incoming slot instead of evicting the
       heaviest stalled slot when `added_bytes <= max_parked_bytes`.
    2. `shed_one_frame/5` (`:drop_oldest`) did not decrement `frames_count`.
    3. `MemoryBudget.release/2` used non-atomic `get` + `put`, allowing lost updates under
       concurrent `reserve`/`release` calls.
    4. `Quic.Session` reserved `payload_size` while releasing wire chunk bytes (including
       frame/stream headers), skipped `reserve_budget` on deferred control and initial header
       chunks, checked `max_outbound_frame_bytes` *after* encoding/opening a stream (and
       mismatched payload vs wire size inside `LaneScheduler`), double-reserved or leaked on
       `maybe_retry_after_victim_reset`, missed releasing `victim_slot` bytes (because
       `LaneScheduler.enqueue` had already run `drop_slot/2`), missed `:drop_oldest` evicted
       bytes, and never released remaining `parked_bytes` in `close_session/3` or
       `terminate/2`.
  - *Fix*:
    - `LaneScheduler.enqueue/5` admits idle lanes whenever `parked_bytes + added_bytes <=
      max_parked_bytes`, accepts `:frame_bytes` so payload cap checks match `Frame.decode/2`,
      evicts the heaviest victim on idle-lane global overflow when `added_bytes <=
      max_parked_bytes`, and decrements `frames_count` in `shed_one_frame/5`.
    - `MemoryBudget.release/2` uses a CAS loop (`:atomics.compare_exchange/4`), and
      `MemoryBudget.from_limit/1` is shared by `Supervisor` and standalone `Quic.Listener`.
    - `Quic.Session` checks `max_outbound_frame_bytes` before encoding/opening a stream,
      reserves and releases exact wire bytes across every path (initial control, deferred
      control, drain, `:drop_oldest`, `:reset_lane` delta, `send_data` failure, `close_session`,
      and `terminate`).

- **2026-12-14 — Phoenix 1.8 `stream/3` container lane isolation (Level 1)**:
  - *Why*: Phoenix 1.8's LiveView guidance prefers function components + `stream/3` over
    stateful `LiveComponent`s. Previously `LaneSerializer` only split `c` (`LiveComponent`)
    deltas, so a Phoenix 1.8 LiveView with a large `@streams.rows` table sent every stream diff
    over control lane `0` and suffered the same head-of-line blocking as WebSocket.
  - *Chosen*: Level 1 per-`stream/3` container isolation in `PhoenixWebTransport.LaneSerializer`:
    1. Walk plain dynamic slot maps (numeric slot keys `0, 1, ...` / `"0", "1", ...`) from the
       root diff without descending into any ancestor carrying `:s`/`"s"` (new statics),
       `:p`/`"p"` (ancestor-shared templates), `:k`/`"k"` (keyed comprehension), or child
       `:r`/`"r"` (root marker; top-level `:r` is a reply map and remains allowed).
    2. Extract pure stream nodes (`%{k: map, stream: [ref, inserts, deletes | _]}` with no
       `:s`/`"s"`). Self-contained `:p` templates on the stream node itself are allowed because
       `Rendered.mergeKeyed` + `comprehensionToBuffer` copy, resolve, and delete them per patch.
    3. When the same diff introduces new/revived `LiveComponent`s (`c` entries with `:s` kept on
       lane `0`), inspect `k` for integer `cid` references at numeric slots and keep referencing
       streams on lane `0` so `Rendered.recursiveCIDToString` can never race a missing component
       definition (O(1) skipped when there are no dependent components).
    4. Route each extracted stream container to a deterministic lane id in the disjoint high
       namespace `0x4000_0000 + :erlang.phash2({int_path, to_string(ref)}, 0x3FFF_FFFF)`
       (`0x4000_0000..0x7FFF_FFFF`), wrapped in its minimal path diff (`%{slot => ...}`), with
       empty intermediate maps pruned from the control payload. Existing 3-tier `LaneScheduler`
       slot pinning preserves strict FIFO order per stream (including `reset: true` followed by
       inserts), and existing `"B"` causal barriers fire automatically when control carries `:e`,
       `:r`, or `:k`.
    5. Provide opt-out via `split_streams: false` on `PhoenixWebTransport.Router` (selecting
       `PhoenixWebTransport.LaneSerializer.ComponentsOnly`) or `LaneSerializer.encode!/2`.
  - *Rejected*:
    - **Level 2 intra-stream insert sub-chunking**: deferred (`docs/deferred-backlog.md` #2)
      because splitting one `stream/3` batch across multiple patches breaks DOM atomicity
      (`at: 0` vs `-1`, `limit`, hook `mounted()` timing, `only:block` flicker).
    - **Sharing the component `cid` lane namespace**: rejected because stream lanes could collide
      with LiveComponent `cid`s and corrupt sticky tier pinning.
  - *Guards*: unit coverage in `test/phoenix_wtransport/lane_serializer_test.exs`, router opt-out
    in `test/phoenix_wtransport/router_test.exs`, real `erlang_quic` stream + causal barrier
    round-trip in `test/phoenix_wtransport/quic_integration_test.exs`, and real
    `Phoenix.LiveView.Diff` merge-order invariance + `mode=stream` showcase tests in
    `demo/test/wt_demo_web/stream_lane_serializer_test.exs` and `demo_live_test.exs`.

- **2026-12-03 — `erlang_quic 3.3.2` IPC, flow-control, and deadline review**:
  - Audited `quic_connection.erl` and `quic_h3_connection.erl`: confirmed `set_stream_priority/4`
    and `get_send_queue_info/1` are synchronous `gen_statem:call` IPCs (so `Quic.Session` must
    cache `last_urgency` per slot and gate `get_send_queue_info/1` to bulk sends/drains),
    confirmed `quic_connection` notifies `{quic, QC, send_ready}` only to its direct owner
    (`quic_h3_connection`, which does not yet forward `send_ready` to raw `:quic.send_data`
    callers), and confirmed outbound QUIC flow control is peer-governed while inbound QUIC
    windows (`max_data`, `max_stream_data_*`, `max_streams_*`, `max_receive_window`) are
    server-configured — motivating explicit developer-configurable outbound quotas alongside
    adaptive defaults.
- Replace adaptive retry polling in `Quic.Session` with pure event-driven wakeups as soon as
  upstream `erlang_quic` delivers `send_ready` notifications for claimed / raw WebTransport
  streams.
- Re-evaluate `max_lanes` default (`16`) and tier split ratio based on real mobile traces.
