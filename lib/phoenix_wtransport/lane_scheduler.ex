defmodule PhoenixWebTransport.LaneScheduler do
  @moduledoc """
  Per-session outbound lane scheduler providing:

    * O(1) `:queue` buffering per lane slot with incremental byte accounting
    * Configurable global (`max_parked_bytes`) and per-lane (`max_lane_bytes`)
      memory caps with frame-safe `:reset_lane | :drop_oldest | :close_session`
      overflow policies
    * Strict priority-ordered / shortest-remaining-first drain (`0` control
      first, then `{urgency, pending_bytes, slot}` ascending)
    * 3-tier slot isolation (`:control`, `:small`, `:bulk`) using payload-size
      EMA with sticky slot pinning and idle-safe reclamation so small
      interactive components never collide into heavy component streams
  """

  alias PhoenixWebTransport.Lanes

  @default_max_lanes 16
  @default_bulk_threshold_bytes 4_096
  @default_idle_reclaim_ms 10_000
  @default_max_parked_bytes 64 * 1024 * 1024
  @default_max_lane_bytes 8 * 1024 * 1024
  # Mirrors `Frame.default_max_frame_size/0` for the outbound direction: a single
  # LiveView diff larger than this closes the session loudly instead of being
  # buffered whole, which caps one frame's contribution to session memory.
  @default_max_outbound_frame_bytes 16_777_216
  @default_soft_send_queue_bytes 4 * 1024 * 1024

  defmodule SlotQueue do
    @moduledoc false
    defstruct partial_head: [],
              frames: :queue.new(),
              bytes: 0,
              urgency: 1,
              frames_count: 0
  end

  defstruct max_lanes: @default_max_lanes,
            bulk_threshold_bytes: @default_bulk_threshold_bytes,
            idle_reclaim_ms: @default_idle_reclaim_ms,
            max_parked_bytes: @default_max_parked_bytes,
            max_lane_bytes: @default_max_lane_bytes,
            max_outbound_frame_bytes: @default_max_outbound_frame_bytes,
            soft_send_queue_bytes: @default_soft_send_queue_bytes,
            overflow: :reset_lane,
            queues: %{},
            pins: %{},
            parked_bytes: 0

  @type tier :: :control | :small | :bulk
  @type overflow_policy :: :reset_lane | :drop_oldest | :close_session
  @type overflow_action ::
          :close_session
          | {:reset_lane, non_neg_integer()}
          | :dropped_new
          | {:frame_too_large, non_neg_integer(), non_neg_integer()}

  @type t :: %__MODULE__{
          max_lanes: pos_integer(),
          bulk_threshold_bytes: non_neg_integer(),
          idle_reclaim_ms: non_neg_integer(),
          max_parked_bytes: pos_integer(),
          max_lane_bytes: pos_integer(),
          max_outbound_frame_bytes: pos_integer() | :infinity,
          soft_send_queue_bytes: non_neg_integer(),
          overflow: overflow_policy(),
          queues: %{optional(non_neg_integer()) => %SlotQueue{}},
          pins: %{
            optional(pos_integer()) => %{
              slot: non_neg_integer(),
              ema: float(),
              last_active_ms: integer()
            }
          },
          parked_bytes: non_neg_integer()
        }

  @doc "Builds a new scheduler from session/listener options."
  @spec new(keyword()) :: t()
  def new(opts \\ []) when is_list(opts) do
    max_lanes = Keyword.get(opts, :max_lanes, @default_max_lanes)
    max_parked = Keyword.get(opts, :max_parked_bytes, @default_max_parked_bytes)
    max_lane = Keyword.get(opts, :max_lane_bytes, @default_max_lane_bytes)

    max_outbound_frame =
      Keyword.get(opts, :max_outbound_frame_bytes, @default_max_outbound_frame_bytes)

    overflow = validate_overflow(Keyword.get(opts, :overflow, :reset_lane))

    %__MODULE__{
      max_lanes: max(max_lanes, 1),
      bulk_threshold_bytes:
        Keyword.get(opts, :bulk_threshold_bytes, @default_bulk_threshold_bytes),
      idle_reclaim_ms: Keyword.get(opts, :idle_reclaim_ms, @default_idle_reclaim_ms),
      max_parked_bytes: max_parked,
      max_lane_bytes: min(max_lane, max_parked),
      max_outbound_frame_bytes: max_outbound_frame,
      soft_send_queue_bytes:
        Keyword.get(opts, :soft_send_queue_bytes, @default_soft_send_queue_bytes),
      overflow: overflow
    }
  end

  @doc """
  Assigns `{slot, tier, scheduler}` for `lane` using 3-tier isolation and
  size-EMA sticky pinning.
  """
  @spec slot_for(t(), non_neg_integer(), non_neg_integer(), integer()) ::
          {non_neg_integer(), tier(), t()}
  def slot_for(scheduler, lane, payload_size, now_ms \\ System.monotonic_time(:millisecond))

  def slot_for(%__MODULE__{} = scheduler, 0, _payload_size, _now_ms) do
    {0, :control, scheduler}
  end

  def slot_for(%__MODULE__{max_lanes: max_lanes} = scheduler, _lane, _payload_size, _now_ms)
      when max_lanes <= 1 do
    {0, :control, scheduler}
  end

  def slot_for(%__MODULE__{max_lanes: 2} = scheduler, _lane, payload_size, _now_ms) do
    tier = classify_size(payload_size, scheduler.bulk_threshold_bytes)
    {1, tier, scheduler}
  end

  def slot_for(%__MODULE__{} = scheduler, lane, payload_size, now_ms)
      when is_integer(lane) and lane > 0 do
    case Map.get(scheduler.pins, lane) do
      nil ->
        ema = payload_size * 1.0
        tier = classify_size(ema, scheduler.bulk_threshold_bytes)
        slot = pick_slot_for_tier(scheduler, lane, tier)
        pins = put_pin(scheduler, lane, slot, ema, now_ms)
        {slot, tier, %{scheduler | pins: pins}}

      %{slot: current_slot, ema: prev_ema, last_active_ms: last_active} ->
        ema = 0.7 * prev_ema + 0.3 * payload_size
        desired_tier = classify_size(ema, scheduler.bulk_threshold_bytes)
        current_tier = slot_tier(current_slot, scheduler.max_lanes)

        slot =
          if desired_tier != current_tier and
               slot_bytes(scheduler, current_slot) == 0 and
               now_ms - last_active >= scheduler.idle_reclaim_ms do
            pick_slot_for_tier(scheduler, lane, desired_tier)
          else
            current_slot
          end

        pin = %{slot: slot, ema: ema, last_active_ms: now_ms}

        {slot, slot_tier(slot, scheduler.max_lanes),
         %{scheduler | pins: Map.put(scheduler.pins, lane, pin)}}
    end
  end

  @doc """
  Enqueues an encoded frame's binary chunks onto `slot` with `urgency`.

  Options:
    * `:frame_bytes` - logical frame size checked against `max_outbound_frame_bytes`
      (defaults to the sum of `chunks`, so callers adding stream/frame headers
      can still enforce the payload limit consistently).

  Returns `{:ok, scheduler}` or `{:overflow, action, scheduler}` where `action`
  is `:close_session`, `{:reset_lane, slot}`, `:dropped_new`, or
  `{:frame_too_large, size, max}` — the last one closes the session instead of
  buffering a single oversized frame whole.
  """
  @spec enqueue(t(), non_neg_integer(), [binary()], Lanes.urgency(), keyword()) ::
          {:ok, t()} | {:overflow, overflow_action(), t()}
  def enqueue(%__MODULE__{} = scheduler, slot, chunks, urgency, opts \\ [])
      when is_list(chunks) and is_list(opts) do
    added_bytes = iodata_chunk_bytes(chunks)
    frame_bytes = Keyword.get(opts, :frame_bytes, added_bytes)

    cond do
      added_bytes == 0 ->
        {:ok, scheduler}

      # One indivisible frame bigger than the outbound cap: buffer it whole and
      # one message can pin the session's entire budget. Close loudly instead of
      # shedding silently, which would freeze that component's DOM forever.
      frame_bytes > scheduler.max_outbound_frame_bytes ->
        {:overflow, {:frame_too_large, frame_bytes, scheduler.max_outbound_frame_bytes},
         scheduler}

      true ->
        enqueue_within_or_overflow(scheduler, slot, chunks, added_bytes, urgency)
    end
  end

  @doc """
  Pops the next binary chunk from `slot` in O(1), returning
  `{:ok, chunk, urgency, scheduler}` or `:empty`.
  """
  @spec pop_chunk(t(), non_neg_integer()) ::
          {:ok, binary(), Lanes.urgency(), t()} | :empty
  def pop_chunk(%__MODULE__{} = scheduler, slot) do
    case Map.get(scheduler.queues, slot) do
      nil ->
        :empty

      %SlotQueue{partial_head: [chunk | rest]} = sq ->
        next_sq = %{sq | partial_head: rest, bytes: sq.bytes - byte_size(chunk)}
        {:ok, chunk, sq.urgency, commit_slot_queue(scheduler, slot, next_sq)}

      %SlotQueue{partial_head: [], frames: frames} = sq ->
        case :queue.out(frames) do
          {:empty, _} ->
            :empty

          {{:value, {[chunk | rest], _frame_bytes, urgency}}, rest_frames} ->
            next_sq = %{
              sq
              | partial_head: rest,
                frames: rest_frames,
                bytes: sq.bytes - byte_size(chunk),
                urgency: urgency,
                frames_count: max(0, sq.frames_count - 1)
            }

            {:ok, chunk, urgency, commit_slot_queue(scheduler, slot, next_sq)}
        end
    end
  end

  @doc """
  Returns how many whole frames `slot` still holds. An in-flight `partial_head`
  frame is not counted, so `0` means every frame in this slot is fully sent.
  """
  @spec frames_remaining(t(), non_neg_integer()) :: non_neg_integer()
  def frames_remaining(%__MODULE__{queues: queues}, slot) do
    case Map.get(queues, slot) do
      nil -> 0
      %SlotQueue{frames_count: count} -> count
    end
  end

  @doc """
  Returns a previously popped head chunk back to the front of `slot`'s queue
  in O(1) when the underlying QUIC send queue is full or congested.
  """
  @spec requeue_head_chunk(t(), non_neg_integer(), binary(), Lanes.urgency()) :: t()
  def requeue_head_chunk(%__MODULE__{} = scheduler, slot, chunk, urgency) when is_binary(chunk) do
    sq = Map.get(scheduler.queues, slot, %SlotQueue{urgency: urgency})
    chunk_size = byte_size(chunk)

    next_sq = %{
      sq
      | partial_head: [chunk | sq.partial_head],
        bytes: sq.bytes + chunk_size,
        urgency: urgency
    }

    %{
      scheduler
      | queues: Map.put(scheduler.queues, slot, next_sq),
        parked_bytes: scheduler.parked_bytes + chunk_size
    }
  end

  @doc """
  Returns non-empty slot ids ordered for draining: control slot `0` first,
  then component slots ordered by `{urgency, pending_bytes, slot}` ascending.
  """
  @spec drain_order(t()) :: [non_neg_integer()]
  def drain_order(%__MODULE__{queues: queues}) when map_size(queues) == 0, do: []

  def drain_order(%__MODULE__{queues: queues}) when map_size(queues) == 1 do
    Map.keys(queues)
  end

  def drain_order(%__MODULE__{queues: queues}) do
    {control, components} = Map.pop(queues, 0)

    sorted_components =
      components
      |> Enum.sort_by(fn {slot, %SlotQueue{urgency: urg, bytes: bytes}} ->
        {urg, bytes, slot}
      end)
      |> Enum.map(&elem(&1, 0))

    if control != nil, do: [0 | sorted_components], else: sorted_components
  end

  @doc "Clears all queued data for `slot` and decrements `parked_bytes`."
  @spec drop_slot(t(), non_neg_integer()) :: t()
  def drop_slot(%__MODULE__{} = scheduler, slot) do
    case Map.pop(scheduler.queues, slot) do
      {nil, _} ->
        scheduler

      {%SlotQueue{bytes: bytes}, rest_queues} ->
        %{scheduler | queues: rest_queues, parked_bytes: max(0, scheduler.parked_bytes - bytes)}
    end
  end

  @doc "Returns true when at least one chunk is parked across any slot."
  @spec any_parked?(t()) :: boolean()
  def any_parked?(%__MODULE__{queues: queues}), do: map_size(queues) > 0

  @doc "Returns true when `slot` currently has parked bytes."
  @spec slot_parked?(t(), non_neg_integer()) :: boolean()
  def slot_parked?(%__MODULE__{queues: queues}, slot), do: Map.has_key?(queues, slot)

  @doc "Returns parked byte counts per slot."
  @spec lane_bytes(t()) :: %{optional(non_neg_integer()) => non_neg_integer()}
  def lane_bytes(%__MODULE__{queues: queues}) do
    Map.new(queues, fn {slot, %SlotQueue{bytes: bytes}} -> {slot, bytes} end)
  end

  @doc "Returns the current pending bytes for `slot`."
  @spec slot_bytes(t(), non_neg_integer()) :: non_neg_integer()
  def slot_bytes(%__MODULE__{queues: queues}, slot) do
    case Map.get(queues, slot) do
      nil -> 0
      %SlotQueue{bytes: bytes} -> bytes
    end
  end

  # -- Helpers ---------------------------------------------------------------

  defp validate_overflow(policy) when policy in [:reset_lane, :drop_oldest, :close_session],
    do: policy

  defp validate_overflow(other) do
    raise ArgumentError,
          "overflow must be :reset_lane, :drop_oldest, or :close_session, got: #{inspect(other)}"
  end

  defp classify_size(size, threshold) when size < threshold, do: :small
  defp classify_size(_size, _threshold), do: :bulk

  defp small_tier_end(max_lanes), do: max(1, div(max_lanes, 2))

  defp slot_tier(0, _max_lanes), do: :control

  defp slot_tier(slot, max_lanes) do
    if slot <= small_tier_end(max_lanes), do: :small, else: :bulk
  end

  defp pick_slot_for_tier(scheduler, lane, tier) do
    small_end = small_tier_end(scheduler.max_lanes)

    {range_start, range_end} =
      case tier do
        :small -> {1, small_end}
        :bulk -> {min(small_end + 1, scheduler.max_lanes - 1), scheduler.max_lanes - 1}
      end

    range = range_start..range_end
    span = range_end - range_start + 1
    preferred = range_start + rem(lane - 1, span)

    # Prefer the least-loaded slot in the tier so bulk streams spread cleanly
    # and never collide with interactive slots.
    Enum.min_by(range, fn s ->
      tie = if s == preferred, do: 0, else: 1
      {slot_bytes(scheduler, s), tie, s}
    end)
  end

  defp put_pin(scheduler, lane, slot, ema, now_ms) do
    pins =
      if map_size(scheduler.pins) >= scheduler.max_lanes * 16 do
        reclaim_idle_pins(scheduler, now_ms)
      else
        scheduler.pins
      end

    Map.put(pins, lane, %{slot: slot, ema: ema, last_active_ms: now_ms})
  end

  defp reclaim_idle_pins(scheduler, now_ms) do
    Map.reject(scheduler.pins, fn {_lane, %{slot: slot, last_active_ms: last_active}} ->
      slot_bytes(scheduler, slot) == 0 and now_ms - last_active >= scheduler.idle_reclaim_ms
    end)
  end

  defp enqueue_within_or_overflow(scheduler, slot, chunks, added_bytes, urgency) do
    current_slot_bytes = slot_bytes(scheduler, slot)

    cond do
      within_caps?(scheduler, current_slot_bytes, added_bytes) ->
        {:ok, do_enqueue(scheduler, slot, chunks, added_bytes, urgency)}

      slot == 0 ->
        {:overflow, :close_session, scheduler}

      idle_admits_global?(scheduler, current_slot_bytes, added_bytes) ->
        {:ok, do_enqueue(scheduler, slot, chunks, added_bytes, urgency)}

      true ->
        handle_overflow(scheduler, slot, chunks, added_bytes, urgency)
    end
  end

  defp idle_admits_global?(scheduler, current_slot_bytes, added_bytes) do
    scheduler.overflow != :close_session and current_slot_bytes == 0 and
      scheduler.parked_bytes + added_bytes <= scheduler.max_parked_bytes
  end

  defp within_caps?(scheduler, current_slot_bytes, added_bytes) do
    current_slot_bytes + added_bytes <= scheduler.max_lane_bytes and
      scheduler.parked_bytes + added_bytes <= scheduler.max_parked_bytes
  end

  defp do_enqueue(scheduler, slot, chunks, added_bytes, urgency) do
    sq = Map.get(scheduler.queues, slot, %SlotQueue{urgency: urgency})

    next_urgency =
      if sq.bytes == 0 do
        urgency
      else
        min(sq.urgency, urgency)
      end

    next_sq = %{
      sq
      | frames: :queue.in({chunks, added_bytes, urgency}, sq.frames),
        bytes: sq.bytes + added_bytes,
        urgency: next_urgency,
        frames_count: sq.frames_count + 1
    }

    %{
      scheduler
      | queues: Map.put(scheduler.queues, slot, next_sq),
        parked_bytes: scheduler.parked_bytes + added_bytes
    }
  end

  defp handle_overflow(
         %__MODULE__{overflow: :close_session} = scheduler,
         _slot,
         _chunks,
         _bytes,
         _u
       ) do
    {:overflow, :close_session, scheduler}
  end

  defp handle_overflow(
         %__MODULE__{overflow: :reset_lane} = scheduler,
         slot,
         _chunks,
         added_bytes,
         _urgency
       ) do
    current_slot_bytes = slot_bytes(scheduler, slot)

    cond do
      current_slot_bytes > 0 ->
        {:overflow, {:reset_lane, slot}, drop_slot(scheduler, slot)}

      added_bytes <= scheduler.max_parked_bytes ->
        # Global parked_bytes hit by other lanes; evict the heaviest component
        # slot so an idle lane's indivisible frame can be retried cleanly.
        case heaviest_component_slot(scheduler) do
          nil -> {:overflow, :close_session, scheduler}
          victim -> {:overflow, {:reset_lane, victim}, drop_slot(scheduler, victim)}
        end

      true ->
        {:overflow, {:reset_lane, slot}, drop_slot(scheduler, slot)}
    end
  end

  defp handle_overflow(
         %__MODULE__{overflow: :drop_oldest} = scheduler,
         slot,
         chunks,
         added_bytes,
         urgency
       ) do
    shed = drop_oldest_frames(scheduler, slot, added_bytes)

    if within_caps?(shed, slot_bytes(shed, slot), added_bytes) do
      {:ok, do_enqueue(shed, slot, chunks, added_bytes, urgency)}
    else
      # Either an already-started partial_head blocks shedding or the single
      # incoming frame itself exceeds the configured cap.
      if slot_bytes(shed, slot) > 0 do
        {:overflow, {:reset_lane, slot}, drop_slot(shed, slot)}
      else
        {:overflow, :dropped_new, shed}
      end
    end
  end

  defp drop_oldest_frames(scheduler, slot, needed_bytes) do
    case Map.get(scheduler.queues, slot) do
      %SlotQueue{frames: frames, bytes: bytes} = sq ->
        if within_caps?(scheduler, bytes, needed_bytes) do
          scheduler
        else
          shed_one_frame(scheduler, slot, sq, frames, needed_bytes)
        end

      nil ->
        scheduler
    end
  end

  defp shed_one_frame(scheduler, slot, sq, frames, needed_bytes) do
    case :queue.out(frames) do
      {:empty, _} ->
        scheduler

      {{:value, {_chunks, frame_bytes, _urg}}, rest_frames} ->
        next_sq = %{
          sq
          | frames: rest_frames,
            bytes: sq.bytes - frame_bytes,
            frames_count: max(0, sq.frames_count - 1)
        }

        next_sched = commit_slot_queue(scheduler, slot, next_sq)
        drop_oldest_frames(next_sched, slot, needed_bytes)
    end
  end

  defp heaviest_component_slot(%__MODULE__{queues: queues}) do
    queues
    |> Enum.reject(fn {slot, _sq} -> slot == 0 end)
    |> case do
      [] -> nil
      entries -> entries |> Enum.max_by(fn {slot, sq} -> {sq.bytes, slot} end) |> elem(0)
    end
  end

  defp commit_slot_queue(scheduler, slot, %SlotQueue{bytes: bytes}) when bytes <= 0 do
    %{
      scheduler
      | queues: Map.delete(scheduler.queues, slot),
        parked_bytes: max(0, scheduler.parked_bytes - previous_slot_bytes(scheduler, slot))
    }
  end

  defp commit_slot_queue(scheduler, slot, %SlotQueue{bytes: new_bytes} = sq) do
    prev_bytes = previous_slot_bytes(scheduler, slot)
    delta = new_bytes - prev_bytes

    %{
      scheduler
      | queues: Map.put(scheduler.queues, slot, sq),
        parked_bytes: max(0, scheduler.parked_bytes + delta)
    }
  end

  defp previous_slot_bytes(scheduler, slot) do
    case Map.get(scheduler.queues, slot) do
      nil -> 0
      %SlotQueue{bytes: bytes} -> bytes
    end
  end

  defp iodata_chunk_bytes(chunks) do
    Enum.reduce(chunks, 0, fn chunk, acc -> acc + byte_size(chunk) end)
  end
end
