defmodule PhoenixWebTransport.MemoryBudget do
  @moduledoc false

  # Lock-free :atomics process-wide cap on outbound parked bytes shared across sessions.

  @type t :: {reference(), pos_integer()}

  @doc "Creates a budget ceiling in bytes."
  @spec new(pos_integer()) :: t()
  def new(max) when is_integer(max) and max > 0 do
    {:atomics.new(1, signed: false), max}
  end

  @doc "Builds a budget from a configured limit (`0` or `:infinity` disables)."
  @spec from_limit(term()) :: t() | nil
  def from_limit(max) when is_integer(max) and max > 0, do: new(max)
  def from_limit(_unlimited), do: nil

  @doc "Reserves `bytes` against `budget`, returning `:ok` or `:deny`."
  @spec reserve(t() | nil, non_neg_integer()) :: :ok | :deny
  def reserve(nil, _bytes), do: :ok

  def reserve({_ref, _max} = budget, 0), do: reserve_zero(budget)

  def reserve({ref, max}, bytes) when is_integer(bytes) and bytes > 0 do
    reserve_cas(ref, max, bytes, :atomics.get(ref, 1))
  end

  @doc "Releases `bytes` previously reserved against `budget`."
  @spec release(t() | nil, non_neg_integer()) :: :ok
  def release(nil, _bytes), do: :ok

  def release({ref, _max}, bytes) when is_integer(bytes) and bytes > 0 do
    # Clamp at zero via CAS so concurrent reserve/release calls never drop updates
    # and an over-release cannot wrap the unsigned atomics slot.
    release_cas(ref, bytes, :atomics.get(ref, 1))
  end

  def release({_ref, _max}, _bytes), do: :ok

  defp reserve_cas(_ref, max, bytes, current) when current + bytes > max, do: :deny

  defp reserve_cas(ref, max, bytes, current) do
    case :atomics.compare_exchange(ref, 1, current, current + bytes) do
      :ok -> :ok
      actual -> reserve_cas(ref, max, bytes, actual)
    end
  end

  defp release_cas(ref, bytes, current) do
    target = max(0, current - bytes)

    case :atomics.compare_exchange(ref, 1, current, target) do
      :ok -> :ok
      actual -> release_cas(ref, bytes, actual)
    end
  end

  @doc "Returns the reserved bytes, or `0` when no budget is configured."
  @spec used(t() | nil) :: non_neg_integer()
  def used(nil), do: 0
  def used({ref, _max}), do: :atomics.get(ref, 1)

  @doc "Returns the configured ceiling in bytes, or `:infinity`."
  @spec limit(t() | nil) :: pos_integer() | :infinity
  def limit(nil), do: :infinity
  def limit({_ref, max}), do: max

  defp reserve_zero({ref, _max}) do
    _ = :atomics.get(ref, 1)
    :ok
  end
end
