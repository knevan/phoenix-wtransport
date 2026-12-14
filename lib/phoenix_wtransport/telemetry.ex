defmodule PhoenixWebTransport.Telemetry do
  @moduledoc """
  Ready-to-use `Telemetry.Metrics` definitions and `:telemetry_poller`
  periodic measurements for `Phoenix.LiveDashboard` and Prometheus/StatsD
  reporters.

  ## Usage

  Wire `metrics/0` and `periodic_measurements/1` into your Phoenix `Telemetry`
  supervisor:

      def metrics do
        [
          # ... your existing Phoenix / Ecto / VM metrics ...
        ] ++ PhoenixWebTransport.Telemetry.metrics()
      end

      defp periodic_measurements do
        PhoenixWebTransport.Telemetry.periodic_measurements(PhoenixWebTransport.Supervisor)
      end

  Note: `metrics/0` requires `:telemetry_metrics` in the host application's
  dependencies (included by default in Phoenix apps).

  ## Telemetry Events

  All events use the `:phoenix_wtransport` prefix with bounded-cardinality
  metadata:

  ### Session Lifecycle & Security

    * `[:phoenix_wtransport, :session, :connect]` — emitted on each `CONNECT`
      upgrade.
      * Measurements: `%{count: 1}`
      * Metadata: `%{result: :ok | :error, status: integer(), path: String.t()}`
    * `[:phoenix_wtransport, :session, :stop]` — emitted when a session closes.
      * Measurements: `%{duration: native_time}`
      * Metadata: `%{code: non_neg_integer(), backend: :quic, path: String.t()}`
    * `[:phoenix_wtransport, :session, :auth_timeout]` — emitted when a
      deferred pre-join `:auth` handshake times out.
      * Measurements: `%{count: 1}`
      * Metadata: `%{path: String.t()}`
    * `[:phoenix_wtransport, :session, :frame_too_large]` — emitted when an
      outbound frame exceeds `:max_outbound_frame_bytes`.
      * Measurements: `%{bytes: non_neg_integer(), max_bytes: pos_integer()}`
      * Metadata: `%{slot: non_neg_integer()}`
    * `[:phoenix_wtransport, :session, :memory_budget_exceeded]` — emitted when
      the shared `:max_total_parked_bytes` ceiling denies an enqueue.
      * Measurements: `%{bytes: non_neg_integer(), used: non_neg_integer()}`
      * Metadata: `%{slot: non_neg_integer()}`

  ### Lanes & Backpressure

    * `[:phoenix_wtransport, :lane, :send]` — emitted on outbound lane frame sends.
      * Measurements: `%{bytes: non_neg_integer(), urgency: 1..7}`
      * Metadata: `%{slot: non_neg_integer(), tier: :control | :small | :bulk}`
    * `[:phoenix_wtransport, :lane, :park]` — emitted when outbound bytes park
      behind QUIC backpressure.
      * Measurements: `%{bytes: non_neg_integer(), parked_bytes: non_neg_integer()}`
      * Metadata: `%{slot: non_neg_integer()}`
    * `[:phoenix_wtransport, :lane, :overflow]` — emitted when a lane hits its
      memory cap and applies `:overflow`.
      * Measurements: `%{bytes: non_neg_integer(), parked_bytes: non_neg_integer()}`
      * Metadata: `%{slot: non_neg_integer(), policy: :reset_lane | :drop_oldest | :close_session}`
    * `[:phoenix_wtransport, :lane, :fallback]` — emitted when a lane degrades to
      control lane `0` (e.g. stream limit reached).
      * Measurements: `%{count: 1}`
      * Metadata: `%{reason: atom()}`

  ### Datagrams

    * `[:phoenix_wtransport, :datagram, :send]` — emitted on outbound datagram sends.
      * Measurements: `%{bytes: non_neg_integer()}`
      * Metadata: `%{result: :ok | :fallback}`
    * `[:phoenix_wtransport, :datagram, :receive]` — emitted on inbound datagrams.
      * Measurements: `%{bytes: non_neg_integer()}`
      * Metadata: `%{backend: :quic}`

  ### Listener, Draining & Periodic Gauges

    * `[:phoenix_wtransport, :listener, :start]` / `:stop` — listener lifecycle
      (`%{port: port}`, `%{backend: :quic}`).
    * `[:phoenix_wtransport, :listener, :rejected]` — session admission rejected
      (`%{count: 1}`, `%{backend: :quic, reason: atom()}`).
    * `[:phoenix_wtransport, :listener, :cert_reloaded]` — certificate hot-reloaded
      (`%{count: 1}`, `%{backend: :quic, changed?: boolean()}`).
    * `[:phoenix_wtransport, :drain]` — emitted per shutdown drain batch
      (`%{count, total, index, rounds}`, `%{endpoint, batch_interval}`).
    * `[:phoenix_wtransport, :sessions]` — emitted by `dispatch_stats/1`
      (`%{active: non_neg_integer()}`, `%{supervisor: term()}`).
    * `[:phoenix_wtransport, :memory_budget]` — emitted by `dispatch_stats/1`
      (`%{used_bytes: non_neg_integer(), limit_bytes: pos_integer()}`,
      `%{supervisor: term()}`).
  """

  alias PhoenixWebTransport.Supervisor, as: WtSupervisor

  @compile {:no_warn_undefined, [Telemetry.Metrics]}

  @doc """
  Returns a list of `Telemetry.Metrics` structs covering all WebTransport
  lifecycle, lane, datagram, listener, and memory-budget events.

  Requires `:telemetry_metrics` to be loaded in the host application; raises
  `RuntimeError` if it is not available.

  ## Examples

      metrics = PhoenixWebTransport.Telemetry.metrics()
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

  Defaults to `PhoenixWebTransport.Supervisor`.

  ## Examples

      {:telemetry_poller,
       measurements: PhoenixWebTransport.Telemetry.periodic_measurements(),
       period: 10_000}
  """
  @spec periodic_measurements(Elixir.Supervisor.supervisor()) :: [{module(), atom(), list()}]
  def periodic_measurements(supervisor \\ PhoenixWebTransport.Supervisor) do
    [{__MODULE__, :dispatch_stats, [supervisor]}]
  end

  @doc """
  Samples active session count and shared memory budget usage from `supervisor`
  and emits `:telemetry` gauge events.

  Emits:

    * `[:phoenix_wtransport, :sessions]` with `%{active: non_neg_integer()}`
    * `[:phoenix_wtransport, :memory_budget]` with `%{used_bytes: non_neg_integer()}`
      (plus `:limit_bytes` when bounded)

  Returns `:ok` silently if `supervisor` is not currently running.
  """
  @spec dispatch_stats(Elixir.Supervisor.supervisor()) :: :ok
  def dispatch_stats(supervisor \\ PhoenixWebTransport.Supervisor) do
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
