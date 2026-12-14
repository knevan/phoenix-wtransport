defmodule PhoenixWebTransport.Supervisor do
  @moduledoc """
  Supervision tree for a WebTransport listener, its active sessions, and
  graceful shutdown draining.

  ## Supervision Tree

  Starts four children under `:one_for_one` in strict startup order so OTP
  terminates them in reverse order during shutdown:

    1. `Registry` (`:duplicate`) tracking live WebTransport session pids
    2. `DynamicSupervisor` supervising per-connection session processes
       (`:temporary`), bounded by `:max_sessions`
    3. Pure-Erlang QUIC / HTTP/3 listener (`erlang_quic`)
    4. Graceful shutdown drainer that signals active sessions in batches before
       the UDP listener closes

  ## Options

  ### Listener & TLS

    * `:endpoint` — Phoenix Endpoint module (required when auto-discovering
      sockets via `Endpoint.__sockets__/0` or using `:sockets`).
    * `:port` — UDP port to bind (default `4433`; pass `0` for an ephemeral
      port in tests).
    * `:ip` — explicit bind IP tuple (defaults to dual-stack IPv6/IPv4 when
      supported by the OS, or IPv4 `0.0.0.0`).
    * `:url` — public `https://` WebTransport URL returned by
      `PhoenixWebTransport.url/0`.
    * `:certfile` / `:keyfile` — PEM certificate (chain) and private key paths
      for production. When omitted, a 13-day ECDSA P-256 development certificate
      is auto-generated in `:cert_dir` (default `"priv/cert"`).
    * `:cert_reload_interval_ms` — interval for automatic certificate mtime /
      dev-cert freshness polling in milliseconds (default `60_000`; `false` or
      `0` disables polling while keeping manual `PhoenixWebTransport.reload_certs/1`).
    * `:socket_backend` — `:gen_udp` (default, cross-platform) or `:socket`
      (opt-in OTP `socket` NIF with UDP GRO/GSO on Linux OTP 27+; safely falls
      back to `:gen_udp` on other platforms).
    * `:congestion_control` — initial QUIC congestion control algorithm
      (`:bbr`, `:cubic`, or `:newreno`).
    * `:quic_opts` — map of additional low-level `erlang_quic` server options.
    * `:enabled` — when `false`, `start_link/1` returns `:ignore` (default `true`).
    * `:register` — whether to register listener metadata for
      `PhoenixWebTransport.url/0`, `port/0`, and `cert_hash/0` (default `true`).
    * `:name` — registered name for this supervisor (default `__MODULE__`).

  ### Routing & Authentication

    * `:sockets` — explicit list of socket mounts overriding automatic
      `Endpoint.__sockets__/0` discovery, e.g. `[{"/live", Phoenix.LiveView.Socket}]`
      or `[{"/socket", MyAppWeb.UserSocket, check_origin: false}]`.
    * `:socket` / `:path` — shorthand for mounting a single socket module
      (default path `"/live"`).
    * `:split_streams` — when `true` (default), `PhoenixWebTransport.LaneSerializer`
      splits pure Phoenix 1.8 `stream/3` updates onto dedicated QUIC lanes in
      addition to `LiveComponent` deltas; set `false` to use
      `PhoenixWebTransport.LaneSerializer.ComponentsOnly`.
    * `:check_origin` — origin policy (`true`, `false`, list of origin patterns,
      `:conn`, or `{mod, fun, args}` MFA), mirroring Phoenix's `:check_origin`.
    * `:connect_info` — list of `connect_info` keys (`:peer_data`, `:uri`,
      `:user_agent`, `:x_headers`, `:trace_context_headers`, `:auth_token`, etc.).
    * `:auth_token` — `true` (optional), `:required` (rejects connections
      without a valid pre-join token), or `false`.
    * `:auth_timeout_ms` — maximum wait for a deferred pre-join `:auth` frame
      before closing with `1008` (default `5_000`).

  ### Lanes, Memory Limits & Backpressure

    * `:max_sessions` — maximum concurrent sessions admitted (default `:infinity`).
    * `:max_lanes` — maximum outbound QUIC stream slots per session (default `16`).
    * `:max_total_parked_bytes` — process-wide outbound buffer ceiling shared
      across all sessions on this listener (default `256 MiB`; `0` or `:infinity`
      disables).
    * `:max_parked_bytes` — per-session outbound buffer ceiling (default `64 MiB`).
    * `:max_lane_bytes` — per-lane outbound buffer ceiling (default `8 MiB`).
    * `:max_outbound_frame_bytes` — maximum single outbound frame size (default
      `16 MiB`).
    * `:max_frame_size` — maximum single inbound frame payload size (default
      `16 MiB`).
    * `:max_in_buf_bytes` — maximum total buffered inbound bytes per session
      (default `32 MiB`).
    * `:max_client_streams` — maximum concurrent inbound client streams per
      session (default `64`).
    * `:overflow` — per-lane overflow policy: `:reset_lane` (default),
      `:drop_oldest`, or `:close_session`.
    * `:bulk_threshold_bytes` — payload EMA threshold separating `:small` and
      `:bulk` stream tiers (default `4_096`).

  ### Graceful Shutdown Draining

    * `:drain_batch_size` — sessions drained per batch (default `10_000`).
    * `:drain_batch_interval` — delay between drain batches in ms (default `2_000`).
    * `:drain_timeout` — maximum total drain time in ms before stopping the
      listener (default `5_000`).

  ## Example

      # In lib/my_app/application.ex after MyAppWeb.Endpoint
      children = [
        MyAppWeb.Endpoint,
        {PhoenixWebTransport.Supervisor,
         endpoint: MyAppWeb.Endpoint,
         port: 4433,
         max_sessions: 10_000,
         socket_backend: :socket}
      ]
  """

  use Supervisor

  alias PhoenixWebTransport.{Backend, Drainer, MemoryBudget, Router}

  @typedoc """
  Operational snapshot returned by `stats/1`.

    * `:active_sessions` — count of currently registered live sessions
    * `:memory_budget_used_bytes` — bytes currently parked across all sessions
    * `:memory_budget_limit_bytes` — configured `:max_total_parked_bytes` ceiling
      or `:infinity`
  """
  @type stats :: %{
          active_sessions: non_neg_integer(),
          memory_budget_used_bytes: non_neg_integer(),
          memory_budget_limit_bytes: pos_integer() | :infinity
        }

  # Process-wide outbound buffer ceiling across all sessions on this listener.
  # 256 MiB covers many concurrent heavy LiveViews while keeping a wedged fleet
  # of clients from pinning the node; 0 or :infinity disables the cap.
  @default_max_total_parked_bytes 256 * 1024 * 1024

  @doc """
  Starts the WebTransport supervision tree unless `enabled: false` is set.

  See the module documentation for all supported options.
  """
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts) when is_list(opts) do
    if Keyword.get(opts, :enabled, true) do
      name = Keyword.get(opts, :name, __MODULE__)
      Supervisor.start_link(__MODULE__, {name, opts}, name: name)
    else
      :ignore
    end
  end

  @doc """
  Returns the UDP port bound by the supervised listener.

  Useful when starting the supervisor with `port: 0` in tests.

  ## Examples

      port = PhoenixWebTransport.Supervisor.port()
      port = PhoenixWebTransport.Supervisor.port(MyApp.WebTransport)
  """
  @spec port(Supervisor.supervisor()) :: :inet.port_number()
  def port(supervisor \\ __MODULE__) do
    listener_pid = child_pid!(supervisor, :listener)
    GenServer.call(listener_pid, :port)
  end

  @doc """
  Returns the pids of all live WebTransport sessions tracked under `supervisor`.

  ## Examples

      sessions = PhoenixWebTransport.Supervisor.sessions()
      length(sessions)
  """
  @spec sessions(Supervisor.supervisor()) :: [pid()]
  def sessions(supervisor \\ __MODULE__) do
    supervisor
    |> child_pid!(:drainer)
    |> Drainer.sessions()
  end

  @doc """
  Returns `{:ok, listener_pid}` for a running `PhoenixWebTransport.Supervisor`,
  or `:error` if the supervisor is not running.
  """
  @spec listener_pid(Supervisor.supervisor()) :: {:ok, pid()} | :error
  def listener_pid(supervisor \\ __MODULE__) do
    with pid when is_pid(pid) <- GenServer.whereis(supervisor),
         true <- wt_supervisor_process?(pid),
         child_pid when is_pid(child_pid) <- find_child_pid(pid, :listener) do
      {:ok, child_pid}
    else
      _ -> :error
    end
  catch
    :exit, _ -> :error
  end

  defp wt_supervisor_process?(pid) when node(pid) == node() do
    case :erlang.process_info(pid, {:dictionary, :"$initial_call"}) do
      {{:dictionary, :"$initial_call"}, {:supervisor, __MODULE__, 1}} -> true
      _ -> false
    end
  end

  defp wt_supervisor_process?(_pid), do: true

  @doc """
  Returns operational stats (`t:stats/0`) for `supervisor`, or `:error` when
  the supervisor is not running.

  ## Examples

      {:ok, %{active_sessions: count, memory_budget_used_bytes: bytes}} =
        PhoenixWebTransport.Supervisor.stats()
  """
  @spec stats(Supervisor.supervisor()) :: {:ok, stats()} | :error
  def stats(supervisor \\ __MODULE__) do
    with {:ok, listener} <- listener_pid(supervisor) do
      {:ok, GenServer.call(listener, :stats)}
    end
  catch
    :exit, _ -> :error
  end

  @impl true
  def init({name, opts}) do
    backend = Keyword.get(opts, :backend, :quic)
    {:ok, listener_mod} = Backend.resolve(backend)
    routes = Router.compile(opts)

    # One ceiling shared by every session on this listener, so N stalled
    # connections cannot multiply the per-session cap by N and OOM the node.
    budget =
      opts
      |> Keyword.get(:max_total_parked_bytes, @default_max_total_parked_bytes)
      |> MemoryBudget.from_limit()

    {registry, session_sup, listener_name, server_name, drainer_name} = derive_names(name, opts)

    listener_opts =
      opts
      |> Keyword.put(:name, listener_name)
      |> Keyword.put(:server_name, server_name)
      |> Keyword.put(:registry, registry)
      |> Keyword.put(:session_supervisor, session_sup)
      |> Keyword.put(:routes, routes)
      |> Keyword.put(:memory_budget, budget)

    drainer_opts = [
      name: drainer_name,
      registry: registry,
      endpoint: Keyword.get(opts, :endpoint),
      batch_size: Keyword.get(opts, :drain_batch_size, 10_000),
      batch_interval: Keyword.get(opts, :drain_batch_interval, 2_000),
      drain_timeout: Keyword.get(opts, :drain_timeout, 5_000)
    ]

    max_sessions = validate_max_sessions!(Keyword.get(opts, :max_sessions, :infinity))

    children = [
      Supervisor.child_spec({Registry, keys: :duplicate, name: registry}, id: :registry),
      Supervisor.child_spec(
        {DynamicSupervisor,
         strategy: :one_for_one, name: session_sup, max_children: max_sessions},
        id: :session_supervisor
      ),
      Supervisor.child_spec({listener_mod, listener_opts}, id: :listener),
      Supervisor.child_spec({Drainer, drainer_opts}, id: :drainer)
    ]

    Supervisor.init(children, strategy: :one_for_one)
  end

  defp validate_max_sessions!(:infinity), do: :infinity

  defp validate_max_sessions!(n) when is_integer(n) and n >= 0, do: n

  defp validate_max_sessions!(other) do
    raise ArgumentError,
          "max_sessions must be a non-negative integer or :infinity, got: #{inspect(other)}"
  end

  defp child_pid!(supervisor, child_id) do
    find_child_pid(supervisor, child_id) ||
      raise "WebTransport supervisor child #{inspect(child_id)} is not running"
  end

  defp find_child_pid(supervisor, child_id) do
    supervisor
    |> Supervisor.which_children()
    |> Enum.find_value(fn
      {^child_id, pid, _type, _mods} when is_pid(pid) -> pid
      _ -> nil
    end)
  end

  defp derive_names(name, opts) when is_atom(name) do
    registry = Keyword.get(opts, :registry, Module.concat(name, Registry))
    session_sup = Keyword.get(opts, :session_supervisor, Module.concat(name, SessionSupervisor))
    listener_name = Keyword.get(opts, :listener_name, Module.concat(name, Listener))
    server_name = Keyword.get(opts, :server_name, listener_name)
    drainer_name = Keyword.get(opts, :drainer_name, Module.concat(name, Drainer))
    {registry, session_sup, listener_name, server_name, drainer_name}
  end

  defp derive_names(_name, opts) do
    {
      Keyword.fetch!(opts, :registry),
      Keyword.fetch!(opts, :session_supervisor),
      Keyword.fetch!(opts, :listener_name),
      Keyword.get(opts, :server_name, Keyword.fetch!(opts, :listener_name)),
      Keyword.fetch!(opts, :drainer_name)
    }
  end
end
