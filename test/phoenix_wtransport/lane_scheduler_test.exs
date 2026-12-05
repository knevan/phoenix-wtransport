defmodule PhoenixWebTransport.LaneSchedulerTest do
  use ExUnit.Case, async: true

  alias PhoenixWebTransport.LaneScheduler

  test "3-tier isolation separates control, small, and bulk components" do
    sched = LaneScheduler.new(max_lanes: 8, bulk_threshold_bytes: 1_000, idle_reclaim_ms: 500)

    {0, :control, sched} = LaneScheduler.slot_for(sched, 0, 10_000, 1_000)
    {small_slot, :small, sched} = LaneScheduler.slot_for(sched, 1, 200, 1_000)
    {bulk_slot, :bulk, sched} = LaneScheduler.slot_for(sched, 2, 50_000, 1_000)

    assert small_slot in 1..4
    assert bulk_slot in 5..7
    refute small_slot == bulk_slot

    # Sticky pinning keeps component 1 on small_slot while active/within idle window
    {^small_slot, :small, sched} = LaneScheduler.slot_for(sched, 1, 5_000, 1_100)

    # Once idle past idle_reclaim_ms with empty queue and EMA >= threshold, safe migration occurs
    {^small_slot, :small, sched} = LaneScheduler.slot_for(sched, 1, 5_000, 1_200)
    {new_slot, :bulk, _sched} = LaneScheduler.slot_for(sched, 1, 10_000, 2_000)
    assert new_slot in 5..7
  end

  test "drains control slot 0 first, then component slots by urgency and shortest bytes" do
    sched = LaneScheduler.new(max_lanes: 16)

    {:ok, sched} = LaneScheduler.enqueue(sched, 9, [String.duplicate("b", 5_000)], 5)
    {:ok, sched} = LaneScheduler.enqueue(sched, 2, [String.duplicate("s", 300)], 1)
    {:ok, sched} = LaneScheduler.enqueue(sched, 1, [String.duplicate("m", 100)], 1)
    {:ok, sched} = LaneScheduler.enqueue(sched, 0, [String.duplicate("c", 800)], 1)

    assert LaneScheduler.drain_order(sched) == [0, 1, 2, 9]
    assert sched.parked_bytes == 6_200
  end

  test "pop_chunk and requeue_head_chunk preserve O(1) framing and byte counts" do
    sched = LaneScheduler.new()
    {:ok, sched} = LaneScheduler.enqueue(sched, 1, ["aaa", "bbb"], 1)
    assert sched.parked_bytes == 6

    assert {:ok, "aaa", 1, sched} = LaneScheduler.pop_chunk(sched, 1)
    assert sched.parked_bytes == 3

    sched = LaneScheduler.requeue_head_chunk(sched, 1, "aaa", 1)
    assert sched.parked_bytes == 6

    assert {:ok, "aaa", 1, sched} = LaneScheduler.pop_chunk(sched, 1)
    assert {:ok, "bbb", 1, sched} = LaneScheduler.pop_chunk(sched, 1)
    assert :empty = LaneScheduler.pop_chunk(sched, 1)
    assert sched.parked_bytes == 0
    refute LaneScheduler.any_parked?(sched)
  end

  test "rejects a single frame above max_outbound_frame_bytes instead of buffering it whole" do
    sched =
      LaneScheduler.new(
        max_outbound_frame_bytes: 1_000,
        max_lane_bytes: 10_000,
        max_parked_bytes: 100_000
      )

    assert {:overflow, {:frame_too_large, 2_000, 1_000}, _} =
             LaneScheduler.enqueue(sched, 3, [:binary.copy("x", 2_000)], 3)

    # Frames at or under the cap are still admitted.
    assert {:ok, sched} = LaneScheduler.enqueue(sched, 3, [:binary.copy("x", 1_000)], 3)
    assert LaneScheduler.slot_bytes(sched, 3) == 1_000

    # `:frame_bytes` lets callers check logical payload size separately from framing headers.
    assert {:ok, sched} =
             LaneScheduler.enqueue(sched, 4, ["hdr", :binary.copy("x", 1_000)], 3,
               frame_bytes: 1_000
             )

    assert LaneScheduler.slot_bytes(sched, 4) == 1_003
  end

  test "tracks whole frames remaining so a drained slot reports zero" do
    sched = LaneScheduler.new(max_lane_bytes: 10_000, max_parked_bytes: 100_000)
    assert LaneScheduler.frames_remaining(sched, 5) == 0

    {:ok, sched} = LaneScheduler.enqueue(sched, 5, ["aa", "bb"], 3)
    {:ok, sched} = LaneScheduler.enqueue(sched, 5, ["cc"], 3)
    assert LaneScheduler.frames_remaining(sched, 5) == 2

    {:ok, "aa", _, sched} = LaneScheduler.pop_chunk(sched, 5)
    {:ok, "bb", _, sched} = LaneScheduler.pop_chunk(sched, 5)
    # First frame fully sent, the second is still a queued whole frame.
    assert LaneScheduler.frames_remaining(sched, 5) == 1

    {:ok, "cc", _, sched} = LaneScheduler.pop_chunk(sched, 5)
    assert LaneScheduler.frames_remaining(sched, 5) == 0
  end

  test "drop_oldest decrements frames_remaining accurately" do
    sched = LaneScheduler.new(max_lane_bytes: 10, max_parked_bytes: 100, overflow: :drop_oldest)
    {:ok, sched} = LaneScheduler.enqueue(sched, 2, ["aaaa"], 1)
    {:ok, sched} = LaneScheduler.enqueue(sched, 2, ["bbbb"], 1)
    assert LaneScheduler.frames_remaining(sched, 2) == 2

    # 8B incoming forces shedding both 4B frames so only the new frame remains.
    {:ok, sched} = LaneScheduler.enqueue(sched, 2, ["cccccccc"], 1)
    assert LaneScheduler.frames_remaining(sched, 2) == 1
    assert LaneScheduler.slot_bytes(sched, 2) == 8
  end

  test "admits an oversized frame on an idle lane instead of silently dropping it" do
    # A single LiveView diff can exceed max_lane_bytes (demo: rows=20000&pad=250
    # is ~40 MB). Frames are indivisible, so dropping it would freeze that
    # component's DOM forever because diffs are deltas.
    sched =
      LaneScheduler.new(max_lane_bytes: 100, max_parked_bytes: 10_000, overflow: :reset_lane)

    big = :binary.copy("x", 1_000)

    assert {:ok, sched} = LaneScheduler.enqueue(sched, 3, [big], 5)
    assert LaneScheduler.slot_bytes(sched, 3) == 1_000

    # Another idle lane still admits > max_lane_bytes while global max_parked_bytes has room.
    assert {:ok, sched} = LaneScheduler.enqueue(sched, 4, [big], 5)
    assert LaneScheduler.slot_bytes(sched, 4) == 1_000

    # The cap still bounds backlog: a second frame on a busy lane sheds it.
    assert {:overflow, {:reset_lane, 3}, sched} = LaneScheduler.enqueue(sched, 3, [big], 5)
    assert LaneScheduler.slot_bytes(sched, 3) == 0
  end

  test "idle lane evicts heaviest stalled victim when global cap is hit but frame fits max_parked_bytes" do
    sched = LaneScheduler.new(max_lane_bytes: 100, max_parked_bytes: 1_500, overflow: :reset_lane)
    {:ok, sched} = LaneScheduler.enqueue(sched, 9, [:binary.copy("x", 1_000)], 5)

    # Idle slot 1 sends 800B (> max_lane_bytes, <= max_parked_bytes): evict stalled victim 9.
    assert {:overflow, {:reset_lane, 9}, sched} =
             LaneScheduler.enqueue(sched, 1, [:binary.copy("y", 800)], 1)

    assert LaneScheduler.slot_bytes(sched, 9) == 0
    assert {:ok, sched} = LaneScheduler.enqueue(sched, 1, [:binary.copy("y", 800)], 1)
    assert LaneScheduler.slot_bytes(sched, 1) == 800
  end

  test "still sheds an oversized frame when the global cap is already in use" do
    sched = LaneScheduler.new(max_lane_bytes: 100, max_parked_bytes: 500, overflow: :reset_lane)
    {:ok, sched} = LaneScheduler.enqueue(sched, 9, ["abc"], 5)

    assert {:overflow, {:reset_lane, _}, _} =
             LaneScheduler.enqueue(sched, 1, [:binary.copy("x", 1_000)], 5)
  end

  test "enforces max_lane_bytes and max_parked_bytes with :reset_lane, :drop_oldest, and :close_session" do
    # 1) :reset_lane drops stalled lane and protects other lanes
    sched = LaneScheduler.new(max_lane_bytes: 10, max_parked_bytes: 20, overflow: :reset_lane)
    {:ok, sched} = LaneScheduler.enqueue(sched, 1, ["123456"], 1)
    assert {:overflow, {:reset_lane, 1}, sched} = LaneScheduler.enqueue(sched, 1, ["12345"], 1)
    assert LaneScheduler.slot_bytes(sched, 1) == 0
    assert sched.parked_bytes == 0

    # 2) :drop_oldest preserves partial_head while shedding whole unsent frames
    sched2 = LaneScheduler.new(max_lane_bytes: 10, max_parked_bytes: 20, overflow: :drop_oldest)
    {:ok, sched2} = LaneScheduler.enqueue(sched2, 2, ["aa", "bb"], 1)
    {:ok, sched2} = LaneScheduler.enqueue(sched2, 2, ["cccc"], 1)
    assert {:ok, "aa", 1, sched2} = LaneScheduler.pop_chunk(sched2, 2)
    # Remaining in slot 2: partial_head ["bb"] (2B) + frame ["cccc"] (4B) = 6B
    # Enqueue 6B -> drops unsent ["cccc"], keeps ["bb"], enqueues ["dddddd"] (total 8B <= 10B)
    assert {:ok, sched2} = LaneScheduler.enqueue(sched2, 2, ["dddddd"], 1)
    assert {:ok, "bb", 1, sched2} = LaneScheduler.pop_chunk(sched2, 2)
    assert {:ok, "dddddd", 1, sched2} = LaneScheduler.pop_chunk(sched2, 2)
    assert :empty = LaneScheduler.pop_chunk(sched2, 2)

    # 3) :close_session (and control lane 0 overflow) returns :close_session
    sched3 = LaneScheduler.new(max_lane_bytes: 5, overflow: :close_session)
    assert {:overflow, :close_session, _} = LaneScheduler.enqueue(sched3, 1, ["123456"], 1)
    assert {:overflow, :close_session, _} = LaneScheduler.enqueue(sched, 0, ["12345678901"], 1)

    # 4) Global max_parked_bytes hit by another heavy lane evicts heaviest victim slot
    sched4 = LaneScheduler.new(max_lane_bytes: 10, max_parked_bytes: 12, overflow: :reset_lane)
    {:ok, sched4} = LaneScheduler.enqueue(sched4, 9, ["123456789"], 5)
    assert {:overflow, {:reset_lane, 9}, sched4} = LaneScheduler.enqueue(sched4, 1, ["abcd"], 1)
    assert LaneScheduler.slot_bytes(sched4, 9) == 0
    assert {:ok, sched4} = LaneScheduler.enqueue(sched4, 1, ["abcd"], 1)
    assert sched4.parked_bytes == 4
  end
end
