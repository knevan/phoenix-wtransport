defmodule PhoenixWebTransport.MemoryBudgetTest do
  use ExUnit.Case, async: true

  alias PhoenixWebTransport.MemoryBudget

  test "reserves, denies past the ceiling, and releases" do
    budget = MemoryBudget.new(1_000)

    assert MemoryBudget.used(budget) == 0
    assert MemoryBudget.limit(budget) == 1_000

    assert :ok = MemoryBudget.reserve(budget, 600)
    assert MemoryBudget.used(budget) == 600

    assert :deny = MemoryBudget.reserve(budget, 600)
    assert MemoryBudget.used(budget) == 600

    assert :ok = MemoryBudget.reserve(budget, 400)
    assert MemoryBudget.used(budget) == 1_000

    assert :ok = MemoryBudget.release(budget, 400)
    assert MemoryBudget.used(budget) == 600
  end

  test "an over-release clamps at zero instead of wrapping the unsigned slot" do
    budget = MemoryBudget.new(1_000)
    assert :ok = MemoryBudget.reserve(budget, 100)

    assert :ok = MemoryBudget.release(budget, 5_000)
    assert MemoryBudget.used(budget) == 0
  end

  test "nil means unlimited so a standalone listener needs no configuration" do
    assert :ok = MemoryBudget.reserve(nil, 10_000_000)
    assert MemoryBudget.release(nil, 10_000_000) == :ok
    assert MemoryBudget.used(nil) == 0
    assert MemoryBudget.limit(nil) == :infinity
  end

  test "from_limit disables on 0, :infinity, or nil and builds on positive integers" do
    assert MemoryBudget.from_limit(0) == nil
    assert MemoryBudget.from_limit(:infinity) == nil
    assert MemoryBudget.from_limit(nil) == nil

    budget = MemoryBudget.from_limit(4_096)
    assert MemoryBudget.limit(budget) == 4_096
  end

  test "concurrent reservations never exceed the ceiling" do
    budget = MemoryBudget.new(10_000)

    results =
      1..200
      |> Task.async_stream(fn _ -> MemoryBudget.reserve(budget, 100) end,
        max_concurrency: 32,
        timeout: :infinity
      )
      |> Enum.map(fn {:ok, result} -> result end)

    granted = Enum.count(results, &(&1 == :ok))
    assert granted == 100
    assert MemoryBudget.used(budget) == 10_000
  end

  test "concurrent reserve and release never lose updates" do
    budget = MemoryBudget.new(1_000_000)
    assert :ok = MemoryBudget.reserve(budget, 50_000)

    net_deltas =
      1..200
      |> Task.async_stream(
        fn i ->
          if rem(i, 2) == 0 do
            :ok = MemoryBudget.reserve(budget, 120)
            120
          else
            :ok = MemoryBudget.release(budget, 70)
            -70
          end
        end,
        max_concurrency: 32,
        timeout: :infinity
      )
      |> Enum.reduce(0, fn {:ok, delta}, acc -> acc + delta end)

    assert MemoryBudget.used(budget) == 50_000 + net_deltas
  end
end
