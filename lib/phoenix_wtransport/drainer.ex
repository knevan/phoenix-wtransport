defmodule PhoenixWebTransport.Drainer do
  @moduledoc """
  Graceful shutdown drainer started after the listener inside
  `PhoenixWebTransport.Supervisor`.

  Because OTP supervises children in reverse startup order on termination, this
  process's `terminate/2` runs *before* the QUIC listener stops: it signals every
  registered WebTransport session in batches (`:phoenix_wt_drain`), emits
  `[:phoenix_wtransport, :drain]` telemetry, and waits for active sessions to
  send `DRAIN_WEBTRANSPORT_SESSION` + `1012` close capsules within
  `:drain_timeout`.
  """

  use GenServer

  @default_batch_size 10_000
  @default_batch_interval 2_000
  @default_drain_timeout 5_000

  @doc "Child specification with shutdown timeout covering drain execution."
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) when is_list(opts) do
    drain_timeout = Keyword.get(opts, :drain_timeout, @default_drain_timeout)

    %{
      id: Keyword.get(opts, :id, __MODULE__),
      start: {__MODULE__, :start_link, [opts]},
      shutdown: max(drain_timeout + 1_000, 2_000)
    }
  end

  @doc "Starts the drainer process."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) when is_list(opts) do
    name = Keyword.get(opts, :name)

    if name do
      GenServer.start_link(__MODULE__, opts, name: name)
    else
      GenServer.start_link(__MODULE__, opts)
    end
  end

  @doc "Lists live registered session pids tracked by `drainer`."
  @spec sessions(GenServer.server()) :: [pid()]
  def sessions(drainer), do: GenServer.call(drainer, :sessions)

  @impl true
  def init(opts) do
    Process.flag(:trap_exit, true)

    state = %{
      registry: Keyword.fetch!(opts, :registry),
      endpoint: Keyword.get(opts, :endpoint),
      batch_size: Keyword.get(opts, :batch_size, @default_batch_size),
      batch_interval: Keyword.get(opts, :batch_interval, @default_batch_interval),
      drain_timeout: Keyword.get(opts, :drain_timeout, @default_drain_timeout)
    }

    {:ok, state}
  end

  @impl true
  def handle_call(:sessions, _from, state) do
    {:reply, session_pids(state.registry), state}
  end

  @impl true
  def terminate(_reason, state) do
    pids = session_pids(state.registry)
    total = length(pids)

    if total > 0 do
      deadline_ms = System.monotonic_time(:millisecond) + state.drain_timeout
      drain_batches(pids, total, state, deadline_ms)
    end

    :ok
  end

  defp session_pids(registry) do
    registry
    |> Registry.lookup(:sessions)
    |> Enum.map(&elem(&1, 0))
    |> Enum.uniq()
  rescue
    ArgumentError -> []
  end

  defp drain_batches(pids, total, state, deadline_ms) do
    chunks = Enum.chunk_every(pids, state.batch_size)
    rounds = length(chunks)

    refs =
      chunks
      |> Enum.with_index(1)
      |> Enum.flat_map(fn {batch, index} ->
        emit_drain_telemetry(length(batch), total, index, rounds, state)
        batch_refs = Enum.map(batch, &signal_and_monitor/1)

        if index < rounds do
          Process.sleep(min(state.batch_interval, remaining_ms(deadline_ms)))
        end

        batch_refs
      end)

    await_down(MapSet.new(refs), deadline_ms)
  end

  defp signal_and_monitor(pid) do
    ref = Process.monitor(pid)
    send(pid, :phoenix_wt_drain)
    ref
  end

  defp await_down(pending_refs, deadline_ms) do
    if MapSet.size(pending_refs) > 0 do
      wait_ms = remaining_ms(deadline_ms)

      if wait_ms > 0 do
        await_next_down(pending_refs, wait_ms, deadline_ms)
      end
    end
  end

  defp await_next_down(pending_refs, wait_ms, deadline_ms) do
    receive do
      {:DOWN, ref, :process, _pid, _reason} ->
        await_down(MapSet.delete(pending_refs, ref), deadline_ms)
    after
      wait_ms -> :ok
    end
  end

  defp remaining_ms(deadline_ms) do
    max(deadline_ms - System.monotonic_time(:millisecond), 0)
  end

  defp emit_drain_telemetry(count, total, index, rounds, state) do
    :telemetry.execute(
      [:phoenix_wtransport, :drain],
      %{count: count, total: total, index: index, rounds: rounds},
      %{endpoint: state.endpoint, batch_interval: state.batch_interval}
    )
  end
end
