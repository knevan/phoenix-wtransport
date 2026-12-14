defmodule PhoenixWebTransport do
  @moduledoc """
  WebTransport (HTTP/3 over QUIC) transport for Phoenix sockets and LiveView.

  `PhoenixWebTransport` runs alongside Bandit or Cowboy without patching
  Phoenix or LiveView. Independent `LiveComponent` diffs and Phoenix 1.8
  `stream/3` updates travel on separate QUIC streams with shortest-message-first
  scheduling, while clients on UDP-blocked networks fall back automatically to
  WebSocket and LongPoll.

  ## Quick Start

  Add `PhoenixWebTransport` (which delegates to `PhoenixWebTransport.Supervisor`)
  to your supervision tree after your Phoenix endpoint:

      children = [
        MyAppWeb.Endpoint,
        {PhoenixWebTransport,
         endpoint: MyAppWeb.Endpoint,
         port: 4433,
         certfile: "/etc/letsencrypt/live/quic.example.com/fullchain.pem",
         keyfile: "/etc/letsencrypt/live/quic.example.com/privkey.pem",
         url: "https://quic.example.com:4433/live"}
      ]

  See `PhoenixWebTransport.Supervisor` for the full list of configuration
  options. By default (`register: true`), the running listener registers its
  metadata so layouts and `PhoenixWebTransport.Plug` can read `url/0`, `port/0`,
  and `cert_hash/0`:

      <meta name="wt-url" content={PhoenixWebTransport.url()} />
      <meta name="wt-cert-hash" content={PhoenixWebTransport.cert_hash()} />

  ## Runtime Controls

  Live listeners and sessions can be inspected and tuned at runtime without
  restarting connections:

    * `reload_certs/1` — hot-reloads TLS certificates and keys with zero downtime
    * `session_info/1` and `path_stats/1` — inspect lane queues, memory usage,
      and QUIC path metrics (`srtt`, `cwnd`, congestion state)
    * `set_congestion_control/2` — switch between `:bbr`, `:cubic`, and `:newreno`
    * `set_stream_deadline/4` — apply send deadlines to individual lanes

  ## Datagrams

  Use `webtransport?/1` to detect WebTransport-backed sockets and
  `push_datagram/4` (or the lower-level `send_datagram/3`) to send unreliable
  RFC 9297 datagrams for ephemeral updates such as cursors or telemetry ticks.
  """

  alias PhoenixWebTransport.{Cert, Supervisor}
  alias PhoenixWebTransport.Quic.{Listener, Session}

  @typedoc "QUIC congestion control algorithm supported on live sessions."
  @type congestion_control :: :bbr | :cubic | :newreno

  @typedoc """
  Result returned by `reload_certs/1`.

  On success, `cert_hash` is the lowercase hex SHA-256 fingerprint of the active
  leaf certificate and `changed?` indicates whether the served certificate
  changed compared to the previous one.
  """
  @type reload_result ::
          {:ok, %{cert_hash: String.t(), changed?: boolean()}} | {:error, term()}

  @key {__MODULE__, :opts}

  @doc """
  Returns a child specification delegating to `PhoenixWebTransport.Supervisor`.

  Accepts all options documented in `PhoenixWebTransport.Supervisor`.
  """
  @spec child_spec(keyword()) :: Elixir.Supervisor.child_spec()
  def child_spec(opts) when is_list(opts) do
    Supervisor.child_spec(opts)
  end

  @doc """
  Starts `PhoenixWebTransport.Supervisor` with the given options.

  Returns `:ignore` when `enabled: false` is passed. See
  `PhoenixWebTransport.Supervisor` for all supported options.
  """
  @spec start_link(keyword()) :: Elixir.Supervisor.on_start()
  def start_link(opts) when is_list(opts) do
    Supervisor.start_link(opts)
  end

  @doc false
  def register(opts), do: :persistent_term.put(@key, opts)

  @doc false
  def unregister, do: :persistent_term.erase(@key)

  @doc """
  Returns `true` if a registered WebTransport listener is currently running in
  this VM.

  ## Examples

      if PhoenixWebTransport.enabled?() do
        PhoenixWebTransport.url()
      end
  """
  @spec enabled?() :: boolean()
  def enabled?, do: :persistent_term.get(@key, nil) != nil

  @doc """
  Returns the bound UDP port of the registered WebTransport listener, or `nil`
  when no listener is running.
  """
  @spec port() :: :inet.port_number() | nil
  def port do
    case :persistent_term.get(@key, nil) do
      nil -> nil
      opts -> Keyword.get(opts, :port)
    end
  end

  @doc """
  Returns the WebTransport endpoint URL for browser clients, or `nil` when no
  listener is running.

  Uses the configured `:url` option when provided; otherwise derives a local
  development URL from the listener's bound host, port, and socket path.

  ## Examples

      <meta name="wt-url" content={PhoenixWebTransport.url()} />
  """
  @spec url() :: String.t() | nil
  def url do
    case :persistent_term.get(@key, nil) do
      nil -> nil
      opts -> Keyword.get(opts, :url) || default_url(opts)
    end
  end

  @doc """
  Returns the lowercase hex SHA-256 fingerprint of the served certificate's DER
  bytes, or `nil` when no listener is running.

  Used in development to populate the browser's `serverCertificateHashes` option
  when serving self-signed 13-day ECDSA P-256 certificates (see
  `PhoenixWebTransport.Cert`). The fingerprint is cached in `:persistent_term`
  at startup and updated automatically by `reload_certs/1`.

  ## Examples

      <meta name="wt-cert-hash" content={PhoenixWebTransport.cert_hash()} />
  """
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
  session, and `false` otherwise.

  Accepts a `%Phoenix.Socket{}`, a `%Phoenix.LiveView.Socket{}`, or a raw
  transport `pid()`. Returns `false` for WebSocket, LongPoll, disconnected
  dead-render LiveView sockets, and arbitrary values.

  ## Examples

      # Inside a Phoenix Channel
      if PhoenixWebTransport.webtransport?(socket) do
        PhoenixWebTransport.push_datagram(socket, "cursor", %{x: x, y: y})
      end

      # Inside a LiveView mount/3
      assign(socket, :transport, if(PhoenixWebTransport.webtransport?(socket), do: :wt, else: :ws))
  """
  @spec webtransport?(map() | pid() | term()) :: boolean()
  def webtransport?(socket_or_pid)
  def webtransport?(%{transport: :webtransport}), do: true
  def webtransport?(%{transport: transport}) when not is_nil(transport), do: false
  def webtransport?(%{transport_pid: pid}) when is_pid(pid), do: session_process?(pid)
  def webtransport?(pid) when is_pid(pid), do: session_process?(pid)
  def webtransport?(_other), do: false

  @doc """
  Pushes a channel event over an unreliable RFC 9297 WebTransport datagram,
  with automatic fallback to `Phoenix.Channel.push/3` on non-WebTransport
  sockets.

  Encodes the standard Phoenix V2 message frame
  `[join_ref, nil, socket.topic, event, payload]` so `phoenix.js` dispatches it
  directly to `channel.on(event, ...)` with zero client changes.

  ## Options

    * `:fallback` — when `true` (default), falls back to `Phoenix.Channel.push/3`
      for WebSocket/LongPoll sockets; set `false` to silently drop ephemeral
      messages when not connected over WebTransport.
    * `:type` — datagram frame type (`:text` default, or `:binary`).
    * `:join_ref` — overrides the V2 `join_ref` field (defaults to
      `socket.join_ref`).

  ## Examples

      def handle_in("cursor_move", %{"x" => x, "y" => y}, socket) do
        PhoenixWebTransport.push_datagram(socket, "cursor", %{x: x, y: y})
        {:noreply, socket}
      end

      # Drop high-frequency ticks on WebSocket fallback instead of queueing on TCP
      PhoenixWebTransport.push_datagram(socket, "tick", %{seq: n}, fallback: false)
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
  Hot-reloads the TLS certificate and private key without restarting the UDP
  socket or dropping existing sessions.

  Verifies that the private key cryptographically matches the leaf certificate
  before swapping the active certificate served to new QUIC handshakes. Returns
  `{:error, :cert_key_mismatch}` if the certificate and key files do not match
  (for example, during a partial ACME renewal), leaving the previously active
  certificate untouched.

  When `target` is omitted or `nil`, reloads the default registered listener.
  Otherwise, pass a `PhoenixWebTransport.Supervisor` name or pid.

  ## Examples

      {:ok, %{cert_hash: hash, changed?: true}} = PhoenixWebTransport.reload_certs()

      {:ok, _} = PhoenixWebTransport.reload_certs(MyApp.WebTransport)
  """
  @spec reload_certs(GenServer.server() | nil) :: reload_result()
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

  @doc """
  Returns runtime diagnostics for a live WebTransport session process.

  The returned map includes `:session_id`, `:path`, `:endpoint`, `:socket`,
  `:lanes` (open slot count), `:open_slots`, `:parked_bytes`, `:lane_bytes`,
  `:in_buf_bytes`, `:datagrams_enabled?`, `:max_datagram_size`,
  `:send_queue_info`, and `:closing?`.

  ## Examples

      [session | _] = PhoenixWebTransport.Supervisor.sessions()
      {:ok, %{parked_bytes: bytes, lanes: lane_count}} = PhoenixWebTransport.session_info(session)
  """
  @spec session_info(GenServer.server()) :: {:ok, map()} | {:error, term()}
  def session_info(session), do: Session.session_info(session)

  @doc """
  Returns QUIC path metrics (`srtt`, `cwnd`, `congested`, etc.) for a live
  WebTransport session.

  ## Examples

      {:ok, stats} = PhoenixWebTransport.path_stats(socket.transport_pid)
  """
  @spec path_stats(GenServer.server()) :: {:ok, map()} | {:error, term()}
  def path_stats(session), do: Session.path_stats(session)

  @doc """
  Switches the QUIC congestion control algorithm on a live session.

  Supported algorithms are `:bbr`, `:cubic`, and `:newreno`.

  ## Examples

      :ok = PhoenixWebTransport.set_congestion_control(socket.transport_pid, :bbr)
  """
  @spec set_congestion_control(GenServer.server(), congestion_control()) ::
          :ok | {:error, term()}
  def set_congestion_control(session, algorithm) do
    Session.set_congestion_control(session, algorithm)
  end

  @doc """
  Sets an opt-in send deadline (`timeout_ms`) on an open lane or slot of a live
  session.

  `lane_or_slot` may be either a logical lane id (such as a `LiveComponent`
  `cid`) or a stream slot index. Returns `{:error, :lane_not_open}` if the lane
  does not currently have an open QUIC stream.

  ## Options

    * `:action` — action taken when the deadline expires (defaults to `:reset`).

  ## Examples

      :ok = PhoenixWebTransport.set_stream_deadline(socket.transport_pid, 1, 2_000)
  """
  @spec set_stream_deadline(GenServer.server(), non_neg_integer(), pos_integer(), keyword()) ::
          :ok | {:error, term()}
  def set_stream_deadline(session, lane_or_slot, timeout_ms, opts \\ []) do
    Session.set_stream_deadline(session, lane_or_slot, timeout_ms, opts)
  end

  @doc """
  Sends a raw RFC 9297 unreliable datagram on a live WebTransport session.

  If the peer did not negotiate HTTP/3 datagrams or `payload` exceeds the peer's
  maximum datagram size, the frame falls back automatically to reliable control
  lane `0`. For Phoenix Channel events, prefer `push_datagram/4`.

  ## Options

    * `:type` — frame type tag (`:binary` default, or `:text`).

  ## Examples

      :ok = PhoenixWebTransport.send_datagram(socket.transport_pid, <<1, 2, 3>>)
      :ok = PhoenixWebTransport.send_datagram(socket.transport_pid, json, type: :text)
  """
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
