defmodule PhoenixWebTransport.Supervisor do
  @moduledoc """
  Production supervision tree for a WebTransport listener and its sessions.

  Starts four children under `:one_for_one` in exact startup order (so OTP
  terminates them in reverse order during graceful shutdown):

    1. `Registry` (`:duplicate`) tracking live WebTransport session pids
    2. `DynamicSupervisor` supervising individual session processes (`:temporary`)
    3. Backend listener (`PhoenixWebTransport.Quic.Listener`)
    4. `PhoenixWebTransport.Drainer` signalling live sessions on shutdown before
       the UDP listener closes

  ## Example

      # In application.ex after MyAppWeb.Endpoint
      {PhoenixWebTransport.Supervisor,
       endpoint: MyAppWeb.Endpoint,
       port: 4433}
  """

  use Supervisor

  alias PhoenixWebTransport.{Backend, Drainer, MemoryBudget, Router}

  # Process-wide outbound buffer ceiling across all sessions on this listener.
  # 256 MiB covers many concurrent heavy LiveViews while keeping a wedged fleet
  # of clients from pinning the node; 0 or :infinity disables the cap.
  @default_max_total_parked_bytes 256 * 1024 * 1024

  @doc "Starts the WebTransport supervision tree unless `enabled: false`."
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts) when is_list(opts) do
    if Keyword.get(opts, :enabled, true) do
      name = Keyword.get(opts, :name, __MODULE__)
      Supervisor.start_link(__MODULE__, {name, opts}, name: name)
    else
      :ignore
    end
  end

  @doc "Returns the UDP port bound by the supervised listener."
  @spec port(Supervisor.supervisor()) :: :inet.port_number()
  def port(supervisor \\ __MODULE__) do
    listener_pid = child_pid!(supervisor, :listener)
    GenServer.call(listener_pid, :port)
  end

  @doc "Returns all currently registered live session pids under `supervisor`."
  @spec sessions(Supervisor.supervisor()) :: [pid()]
  def sessions(supervisor \\ __MODULE__) do
    supervisor
    |> child_pid!(:drainer)
    |> Drainer.sessions()
  end

  @doc """
  Returns the listener child pid for `supervisor`, or `:error` if `supervisor`
  is not a running `PhoenixWebTransport.Supervisor`.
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
  Returns lightweight operational stats (`active_sessions`,
  `memory_budget_used_bytes`, `memory_budget_limit_bytes`) for `supervisor`, or
  `:error` when not running.
  """
  @spec stats(Supervisor.supervisor()) ::
          {:ok,
           %{
             active_sessions: non_neg_integer(),
             memory_budget_used_bytes: non_neg_integer(),
             memory_budget_limit_bytes: pos_integer() | :infinity
           }}
          | :error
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
