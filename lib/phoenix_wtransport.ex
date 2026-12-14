defmodule PhoenixWebTransport do
  @moduledoc """
  WebTransport (HTTP/3 over QUIC) as a transport for Phoenix sockets and
  LiveView, with one QUIC stream per LiveView component and
  shortest-message-first scheduling.

  Add `{PhoenixWebTransport, endpoint: MyAppWeb.Endpoint}` (or
  `PhoenixWebTransport.Supervisor` / `PhoenixWebTransport.Quic.Listener`) to
  your supervision tree next to the endpoint:

    * Pure-Erlang QUIC + HTTP/3 on `benoitc/erlang_quic` (zero native builds)
    * Optional `socket_backend: :socket` for OTP `socket` NIF (GRO/GSO on Linux)

  Listeners register here (unless `register: false`), so pages and
  `PhoenixWebTransport.Plug` can read `url/0`, `port/0`, and `cert_hash/0`.
  """

  alias PhoenixWebTransport.{Cert, Supervisor}
  alias PhoenixWebTransport.Quic.{Listener, Session}

  @key {__MODULE__, :opts}

  @doc "Child specification delegating to `PhoenixWebTransport.Supervisor`."
  @spec child_spec(keyword()) :: Elixir.Supervisor.child_spec()
  def child_spec(opts) when is_list(opts) do
    Supervisor.child_spec(opts)
  end

  @doc "Starts `PhoenixWebTransport.Supervisor` with the given options."
  @spec start_link(keyword()) :: Elixir.Supervisor.on_start()
  def start_link(opts) when is_list(opts) do
    Supervisor.start_link(opts)
  end

  @doc false
  def register(opts), do: :persistent_term.put(@key, opts)

  @doc false
  def unregister, do: :persistent_term.erase(@key)

  @doc "Whether a WebTransport listener is running in this VM."
  @spec enabled?() :: boolean()
  def enabled?, do: :persistent_term.get(@key, nil) != nil

  @doc "The UDP port of the registered WebTransport listener, or nil."
  @spec port() :: :inet.port_number() | nil
  def port do
    case :persistent_term.get(@key, nil) do
      nil -> nil
      opts -> Keyword.get(opts, :port)
    end
  end

  @doc "The URL pages should hand to `LiveSocket`, or nil when no listener runs."
  @spec url() :: String.t() | nil
  def url do
    case :persistent_term.get(@key, nil) do
      nil -> nil
      opts -> Keyword.get(opts, :url) || default_url(opts)
    end
  end

  @doc "Hex SHA-256 of the served dev cert for `serverCertificateHashes`, or nil."
  @spec cert_hash() :: String.t() | nil
  def cert_hash do
    case :persistent_term.get(@key, nil) do
      nil -> nil
      opts -> cert_hash_from_opts(opts)
    end
  end

  defp cert_hash_from_opts(opts) do
    case Keyword.get(opts, :cert_hash) do
      hash when is_binary(hash) -> hash
      nil -> cert_hash_from_disk(opts)
    end
  end

  defp cert_hash_from_disk(opts) do
    case {Keyword.get(opts, :certfile), Keyword.get(opts, :cert_dir, "priv/cert")} do
      {cert, _} when is_binary(cert) -> Cert.hash_hex(cert)
      {nil, dir} -> dir |> Path.expand() |> Path.join("cert.pem") |> Cert.hash_hex()
    end
  end

  @doc """
  Returns `true` when `socket_or_pid` is backed by a `PhoenixWebTransport`
  session, and `false` for WebSocket, LongPoll, disconnected dead-render
  LiveView sockets, or arbitrary values.

  Accepts a `%Phoenix.Socket{}`, a `%Phoenix.LiveView.Socket{}`, or a raw
  transport `pid()`.
  """
  @spec webtransport?(map() | pid() | term()) :: boolean()
  def webtransport?(%{transport: :webtransport}), do: true
  def webtransport?(%{transport: transport}) when not is_nil(transport), do: false
  def webtransport?(%{transport_pid: pid}) when is_pid(pid), do: session_process?(pid)
  def webtransport?(pid) when is_pid(pid), do: session_process?(pid)
  def webtransport?(_other), do: false

  @doc """
  Pushes a channel event over an unreliable RFC 9297 WebTransport datagram when
  `socket` is connected over WebTransport, automatically falling back to
  `Phoenix.Channel.push/3` when the client is on WebSocket or LongPoll.

  Encodes the standard Phoenix V2 message frame
  `[join_ref, nil, socket.topic, event, payload]` so `phoenix.js` dispatches it
  directly to `channel.on(event, ...)` with zero client changes.

  Options:
    * `:fallback` — when `true` (default), falls back to `Phoenix.Channel.push/3`
      for non-WebTransport sockets; set `false` to drop ephemeral messages when
      not on WebTransport.
    * `:type` — datagram frame type (`:text` default, or `:binary`).
    * `:join_ref` — override the V2 `join_ref` field (defaults to `socket.join_ref`).
  """
  @spec push_datagram(Phoenix.Socket.t(), String.t(), map(), keyword()) :: :ok
  def push_datagram(%Phoenix.Socket{} = socket, event, payload, opts \\ [])
      when is_binary(event) and is_list(opts) do
    if webtransport?(socket) and is_pid(socket.transport_pid) do
      join_ref = Keyword.get(opts, :join_ref, socket.join_ref)
      json = Phoenix.json_library().encode!([join_ref, nil, socket.topic, event, payload])
      dgram_opts = opts |> Keyword.take([:type]) |> Keyword.put_new(:type, :text)
      send_datagram(socket.transport_pid, json, dgram_opts)
    else
      if Keyword.get(opts, :fallback, true) do
        Phoenix.Channel.push(socket, event, payload)
      else
        :ok
      end
    end
  end

  @doc """
  Hot-reloads the TLS certificate and private key for a running WebTransport
  listener or `PhoenixWebTransport.Supervisor` without restarting the UDP
  socket or dropping existing sessions.

  When called with no arguments, reloads the registered listener.
  """
  @spec reload_certs(GenServer.server() | nil) ::
          {:ok, %{cert_hash: String.t(), changed?: boolean()}} | {:error, term()}
  def reload_certs(target \\ nil)

  def reload_certs(nil) do
    case :persistent_term.get(@key, nil) do
      nil ->
        {:error, :not_running}

      opts ->
        case Keyword.get(opts, :listener) do
          nil -> {:error, :not_running}
          listener -> Listener.reload_certs(listener)
        end
    end
  end

  def reload_certs(target) do
    case Supervisor.listener_pid(target) do
      {:ok, listener_pid} -> Listener.reload_certs(listener_pid)
      :error -> Listener.reload_certs(target)
    end
  end

  @doc "Returns runtime diagnostics for a live WebTransport session process."
  @spec session_info(GenServer.server()) :: {:ok, map()} | {:error, term()}
  def session_info(session), do: Session.session_info(session)

  @doc "Returns QUIC path metrics (`srtt`, `cwnd`, `congested`, etc.) for a session."
  @spec path_stats(GenServer.server()) :: {:ok, map()} | {:error, term()}
  def path_stats(session), do: Session.path_stats(session)

  @doc "Switches congestion control (`:bbr | :cubic | :newreno`) on a live session."
  @spec set_congestion_control(GenServer.server(), :bbr | :cubic | :newreno) ::
          :ok | {:error, term()}
  def set_congestion_control(session, algorithm) do
    Session.set_congestion_control(session, algorithm)
  end

  @doc "Sets an opt-in send deadline (`timeout_ms`) on a lane or slot."
  @spec set_stream_deadline(GenServer.server(), non_neg_integer(), pos_integer(), keyword()) ::
          :ok | {:error, term()}
  def set_stream_deadline(session, lane_or_slot, timeout_ms, opts \\ []) do
    Session.set_stream_deadline(session, lane_or_slot, timeout_ms, opts)
  end

  @doc "Sends an opt-in RFC 9297 unreliable datagram (with automatic lane-0 fallback)."
  @spec send_datagram(GenServer.server(), iodata(), keyword()) :: :ok
  def send_datagram(session, payload, opts \\ []) do
    Session.send_datagram(session, payload, opts)
  end

  defp session_process?(pid) when node(pid) == node() do
    case :erlang.process_info(pid, {:dictionary, :"$initial_call"}) do
      {{:dictionary, :"$initial_call"}, {Session, :init, 1}} -> true
      _ -> false
    end
  end

  defp session_process?(pid) do
    match?({:ok, _}, session_info(pid))
  catch
    :exit, _ -> false
  end

  defp default_url(opts) do
    host = default_host(opts)
    "https://#{host}:#{Keyword.get(opts, :port, 4433)}#{Keyword.get(opts, :path, "/live")}"
  end

  defp default_host(opts) do
    case Keyword.get(opts, :ip) do
      {0, 0, 0, 0} -> "127.0.0.1"
      {0, 0, 0, 0, 0, 0, 0, 0} -> "localhost"
      ip when is_tuple(ip) and tuple_size(ip) == 8 -> "[#{:inet.ntoa(ip)}]"
      ip when is_tuple(ip) and tuple_size(ip) == 4 -> :inet.ntoa(ip) |> List.to_string()
      _ -> if(Keyword.get(opts, :dual_stack?, true), do: "localhost", else: "127.0.0.1")
    end
  end
end
