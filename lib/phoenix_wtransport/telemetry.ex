defmodule PhoenixWebTransport.Telemetry do
  @moduledoc """
  Ready-to-use `Telemetry.Metrics` definitions and `:telemetry_poller`
  periodic measurements for `Phoenix.LiveDashboard` and Prometheus/StatsD
  reporters.

  ## Usage in a Phoenix `Telemetry` supervisor

      def metrics do
        [
          # ... your existing Phoenix / Ecto / VM metrics ...
        ] ++ PhoenixWebTransport.Telemetry.metrics()
      end

      defp periodic_measurements do
        PhoenixWebTransport.Telemetry.periodic_measurements(MyApp.WebTransport)
      end

  Note: `metrics/0` requires `:telemetry_metrics` in the host application's
  dependencies (included by default in Phoenix apps).
  """

  alias PhoenixWebTransport.Supervisor, as: WtSupervisor

  @compile {:no_warn_undefined, [Telemetry.Metrics]}

  @doc """
  Returns a list of `Telemetry.Metrics` structs covering WebTransport session
  lifecycle, lane scheduling, backpressure, datagrams, listener admission/cert
  reloads, active sessions, and shared memory budget usage.

  Requires `:telemetry_metrics` to be loaded in the host application.
  """
  @spec metrics() :: [struct()]
  def metrics do
    unless Code.ensure_loaded?(Telemetry.Metrics) do
      raise RuntimeError,
            "PhoenixWebTransport.Telemetry.metrics/0 requires the :telemetry_metrics dependency"
    end

    [
      # Session lifecycle & security
      counter("phoenix_wtransport.session.connect.count", tags: [:result, :status, :path]),
      summary("phoenix_wtransport.session.stop.duration",
        unit: {:native, :millisecond},
        tags: [:code, :path]
      ),
      counter("phoenix_wtransport.session.auth_timeout.count", tags: [:path]),
      summary("phoenix_wtransport.session.frame_too_large.bytes",
        unit: :byte,
        tags: [:slot]
      ),
      counter("phoenix_wtransport.session.memory_budget_exceeded.count", tags: [:slot]),

      # Lane scheduling & backpressure
      summary("phoenix_wtransport.lane.send.bytes", unit: :byte, tags: [:tier]),
      summary("phoenix_wtransport.lane.park.parked_bytes", unit: :byte, tags: [:slot]),
      counter("phoenix_wtransport.lane.overflow.count", tags: [:slot, :policy]),
      counter("phoenix_wtransport.lane.fallback.count", tags: [:reason]),

      # Datagrams
      summary("phoenix_wtransport.datagram.send.bytes", unit: :byte, tags: [:result]),
      summary("phoenix_wtransport.datagram.receive.bytes", unit: :byte),

      # Listener & draining
      counter("phoenix_wtransport.listener.rejected.count", tags: [:reason]),
      counter("phoenix_wtransport.listener.cert_reloaded.count"),
      sum("phoenix_wtransport.drain.count", tags: [:endpoint]),

      # Periodic gauges (emitted via `periodic_measurements/1` + `:telemetry_poller`)
      last_value("phoenix_wtransport.sessions.active"),
      last_value("phoenix_wtransport.memory_budget.used_bytes", unit: :byte),
      last_value("phoenix_wtransport.memory_budget.limit_bytes", unit: :byte)
    ]
  end

  @doc """
  Returns `:telemetry_poller` MFA measurement specs for `supervisor`.
  """
  @spec periodic_measurements(Elixir.Supervisor.supervisor()) :: [{module(), atom(), list()}]
  def periodic_measurements(supervisor \\ WtSupervisor) do
    [{__MODULE__, :dispatch_stats, [supervisor]}]
  end

  @doc """
  Samples active session count and shared memory budget usage from `supervisor`
  and emits:

    * `[:phoenix_wtransport, :sessions]` with `%{active: non_neg_integer()}`
    * `[:phoenix_wtransport, :memory_budget]` with `%{used_bytes: non_neg_integer()}`
      (plus `:limit_bytes` when bounded)

  Returns `:ok` silently if `supervisor` is not currently running.
  """
  @spec dispatch_stats(Elixir.Supervisor.supervisor()) :: :ok
  def dispatch_stats(supervisor \\ WtSupervisor) do
    case WtSupervisor.stats(supervisor) do
      {:ok, stats} ->
        meta = %{supervisor: supervisor}

        :telemetry.execute(
          [:phoenix_wtransport, :sessions],
          %{active: stats.active_sessions},
          meta
        )

        budget_measurements =
          case stats.memory_budget_limit_bytes do
            limit when is_integer(limit) ->
              %{used_bytes: stats.memory_budget_used_bytes, limit_bytes: limit}

            _ ->
              %{used_bytes: stats.memory_budget_used_bytes}
          end

        :telemetry.execute(
          [:phoenix_wtransport, :memory_budget],
          budget_measurements,
          meta
        )

        :ok

      :error ->
        :ok
    end
  end

  defp counter(name, opts \\ []), do: Telemetry.Metrics.counter(name, opts)
  defp sum(name, opts), do: Telemetry.Metrics.sum(name, opts)
  defp summary(name, opts), do: Telemetry.Metrics.summary(name, opts)
  defp last_value(name, opts \\ []), do: Telemetry.Metrics.last_value(name, opts)
end
