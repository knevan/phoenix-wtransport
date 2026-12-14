defmodule PhoenixWebTransport.Quic.Listener do
  @moduledoc """
  WebTransport listener on `erlang_quic` (benoitc/erlang_quic), a pure Erlang
  QUIC + HTTP/3 stack with zero native build dependencies.

  erlang_quic ships the primitives WebTransport needs (extended CONNECT,
  HTTP datagrams, claiming the WebTransport stream types, RFC 9218 stream
  priority in its send path) and leaves the session protocol to a library.
  This module starts the HTTP/3 server and spawns a
  `PhoenixWebTransport.Quic.Session` per connection (either under
  `session_supervisor` when run via `PhoenixWebTransport.Supervisor` or directly).

  Options: `:endpoint`, `:socket` / `:sockets` / `:routes` (or auto-discovered
  via `Endpoint.__sockets__/0`), `:path` (default `"/live"`), `:port` (default
  4433, `0` for an ephemeral port), `:cert_dir` or `:certfile`/`:keyfile`,
  `:check_origin`, `:connect_info`, `:auth_token`, `:max_lanes` (default 16),
  `:max_frame_size`, `:max_in_buf_bytes`, `:max_client_streams`,
  `:socket_backend` (`:gen_udp` default, or `:socket` for OTP `socket` NIF with
  Linux GRO/GSO), `:quic_opts`, `:url`, `:enabled` (`false` skips the
  listener), `:register` (default `true`), `:name`, `:server_name`,
  `:session_supervisor`, `:registry`.
  """

  @behaviour PhoenixWebTransport.Backend

  use GenServer

  require Logger

  alias PhoenixWebTransport.{Cert, MemoryBudget, Router}
  alias PhoenixWebTransport.Quic.Session

  @default_port 4433
  # SETTINGS ids: legacy ENABLE_WEBTRANSPORT (draft-02), WT_MAX_SESSIONS
  # (drafts 07-13). erlang_quic's own `wt_enabled` is the draft-15 id.
  @enable_webtransport_legacy 0x2B603742
  @wt_max_sessions 0xC671706A

  @impl PhoenixWebTransport.Backend
  def available?, do: :quic.is_available()

  @impl PhoenixWebTransport.Backend
  def capabilities do
    %{
      native_build: false,
      datagrams: true,
      stream_priority: :rfc9218
    }
  end

  @impl PhoenixWebTransport.Backend
  def start_link(opts) do
    if Keyword.get(opts, :enabled, true),
      do: GenServer.start_link(__MODULE__, opts, name: Keyword.get(opts, :name, __MODULE__)),
      else: :ignore
  end

  @doc "Returns the UDP port bound by the listener."
  @spec port(GenServer.server()) :: :inet.port_number()
  def port(listener \\ __MODULE__), do: GenServer.call(listener, :port)

  @impl true
  def init(opts) do
    port = Keyword.get(opts, :port, @default_port)
    server_name = Keyword.get(opts, :server_name, Keyword.get(opts, :name, __MODULE__))
    register? = Keyword.get(opts, :register, true)
    session_sup = Keyword.get(opts, :session_supervisor)
    routes = Router.compile(opts)

    {certfile, keyfile} = cert_paths(opts)
    {cert_der, chain, key} = load_cert_and_key(certfile, keyfile)

    session_opts =
      opts
      |> Keyword.put(:routes, routes)
      |> maybe_put_memory_budget()
      |> Session.options()

    server_opts = build_server_opts(opts, cert_der, chain, key, session_sup, session_opts)
    maybe_enable_debug_logs()

    {:ok, _server} = :quic_h3.start_server(server_name, port, server_opts)
    {:ok, actual_port} = :quic.get_server_port(server_name)

    if register? do
      dual_stack? = :inet6 in server_opts.quic_opts.extra_socket_opts

      PhoenixWebTransport.register(
        opts
        |> Keyword.put(:port, actual_port)
        |> Keyword.put(:cert_hash, Cert.hash_hex_der(cert_der))
        |> Keyword.put_new(:dual_stack?, dual_stack?)
      )
    end

    :telemetry.execute(
      [:phoenix_wtransport, :listener, :start],
      %{port: actual_port},
      %{backend: :quic}
    )

    Logger.info(
      "WebTransport (erlang_quic) listener on udp://0.0.0.0:#{actual_port} (cert #{certfile})"
    )

    {:ok, %{server_name: server_name, port: actual_port, register?: register?}}
  end

  @impl true
  def handle_call(:port, _from, state), do: {:reply, state.port, state}

  @impl true
  def terminate(_reason, state) do
    if state.register?, do: PhoenixWebTransport.unregister()

    :telemetry.execute(
      [:phoenix_wtransport, :listener, :stop],
      %{port: state.port},
      %{backend: :quic}
    )

    :quic_h3.stop_server(state.server_name)
    :ok
  end

  @forwarded_quic_opts [
    :max_data,
    :max_stream_data_bidi_local,
    :max_stream_data_bidi_remote,
    :max_stream_data_uni,
    :max_streams_bidi,
    :max_streams_uni,
    :max_receive_window,
    :max_owner_queue,
    :max_datagram_frame_size,
    :datagram_recv_queue_len,
    :max_connections,
    :cc_algorithm,
    :socket_backend
  ]

  defp build_server_opts(opts, cert_der, chain, key, session_sup, session_opts) do
    extra_socket_opts = resolve_extra_socket_opts(opts)

    forwarded_fc =
      opts
      |> Keyword.take(@forwarded_quic_opts)
      |> Map.new()
      |> maybe_put_cc_algorithm(Keyword.get(opts, :congestion_control))
      |> maybe_put_max_connections(Keyword.get(opts, :max_sessions))

    quic_opts =
      forwarded_fc
      |> Map.merge(Keyword.get(opts, :quic_opts, %{}))
      |> Map.update(:socket_backend, :gen_udp, &resolve_socket_backend/1)
      |> Map.put_new(:extra_socket_opts, extra_socket_opts)
      |> Map.put_new(:cert_chain, chain)

    %{
      cert: cert_der,
      key: key,
      alpn: ["h3"],
      # Dual-stack when supported by the OS: browsers resolve localhost to ::1
      # first. quic_h3 forwards only `quic_opts` to the QUIC listener.
      quic_opts: quic_opts,
      settings: %{
        @enable_webtransport_legacy => 1,
        @wt_max_sessions => 100,
        enable_connect_protocol: 1,
        h3_datagram: 1,
        wt_enabled: 1
      },
      h3_datagram_enabled: true,
      notify_streams_available: true,
      stream_reset_final_size: true,
      defer_requests_until_settings: true,
      stream_type_handler: &claim/3,
      connection_handler: fn quic_conn ->
        case start_session(session_sup, quic_conn, session_opts) do
          {:ok, owner} ->
            # Requests are delivered to the owner; the per-request handler is a no-op.
            %{owner: owner, handler: fn _conn, _sid, _method, _path, _headers -> :ok end}

          {:error, reason} ->
            emit_rejected_telemetry(reason)
            Logger.warning("webtransport connection rejected: #{inspect(reason)}")
            :quic.safe_close(quic_conn)
            {:error, reason}
        end
      end
    }
  end

  defp maybe_put_memory_budget(opts) do
    case Keyword.fetch(opts, :memory_budget) do
      {:ok, _budget} ->
        opts

      :error ->
        case Keyword.fetch(opts, :max_total_parked_bytes) do
          {:ok, limit} -> Keyword.put(opts, :memory_budget, MemoryBudget.from_limit(limit))
          :error -> opts
        end
    end
  end

  defp maybe_put_cc_algorithm(map, algo) when algo in [:bbr, :cubic, :newreno],
    do: Map.put_new(map, :cc_algorithm, algo)

  defp maybe_put_cc_algorithm(map, _algo), do: map

  defp maybe_put_max_connections(map, limit) when is_integer(limit) and limit >= 0,
    do: Map.put_new(map, :max_connections, limit)

  defp maybe_put_max_connections(map, _limit), do: map

  defp emit_rejected_telemetry(reason) do
    :telemetry.execute(
      [:phoenix_wtransport, :listener, :rejected],
      %{count: 1},
      %{backend: :quic, reason: reason}
    )
  end

  # erlang_quic's quic_listener matches {gro_packets, ...} when socket_backend == :socket,
  # but quic_socket:open/2 falls back to gen_udp ({udp, ...} messages) on non-Linux OSes.
  # Guard :socket to Linux so cross-platform configs never drop packets silently.
  defp resolve_socket_backend(:socket) do
    if :os.type() == {:unix, :linux}, do: :socket, else: :gen_udp
  end

  defp resolve_socket_backend(:auto), do: resolve_socket_backend(:socket)
  defp resolve_socket_backend(_other), do: :gen_udp

  defp start_session(nil, quic_conn, session_opts),
    do: Session.start(quic_conn, session_opts)

  defp start_session(session_sup, quic_conn, session_opts) do
    DynamicSupervisor.start_child(session_sup, {Session, {quic_conn, session_opts}})
  end

  defp maybe_enable_debug_logs do
    if System.get_env("WT_DEBUG") do
      :logger.set_module_level(
        [:quic_connection, :quic_tls, :quic_h3_connection, :quic_listener, :quic_socket],
        :debug
      )
    end
  end

  defp resolve_extra_socket_opts(opts) do
    case Keyword.fetch(opts, :extra_socket_opts) do
      {:ok, extra} -> extra
      :error -> ip_or_dual_stack_opts(Keyword.fetch(opts, :ip))
    end
  end

  defp ip_or_dual_stack_opts({:ok, ip}) when tuple_size(ip) == 8, do: [:inet6, {:ip, ip}]
  defp ip_or_dual_stack_opts({:ok, ip}) when tuple_size(ip) == 4, do: [{:ip, ip}]
  defp ip_or_dual_stack_opts(:error), do: probe_dual_stack_opts()

  # Windows gen_udp rejects `{:ipv6_v6only, false}` with :einval; probe once at
  # listener boot so dual-stack works on Linux/macOS without breaking Windows.
  defp probe_dual_stack_opts do
    case :gen_udp.open(0, [:binary, :inet6, {:ipv6_v6only, false}]) do
      {:ok, sock} ->
        :gen_udp.close(sock)
        [:inet6, {:ipv6_v6only, false}]

      {:error, _} ->
        []
    end
  end

  # WebTransport stream types: WT_STREAM (uni) and WT_BIDI_SIGNAL (bidi).
  defp claim(:uni, _stream_id, 0x54), do: :claim
  defp claim(:bidi, _stream_id, 0x41), do: :claim
  defp claim(_dir, _stream_id, _type), do: :ignore

  defp cert_paths(opts) do
    case {Keyword.get(opts, :certfile), Keyword.get(opts, :keyfile)} do
      {cert, key} when is_binary(cert) and is_binary(key) ->
        {cert, key}

      _ ->
        opts
        |> Keyword.get(:cert_dir, "priv/cert")
        |> Path.expand()
        |> Cert.ensure!()
    end
  end

  # A PEM with several certificates (e.g. Let's Encrypt fullchain.pem) is
  # served as leaf plus chain.
  defp load_cert_and_key(certfile, keyfile) do
    [cert_der | chain] =
      for {:Certificate, der, :not_encrypted} <- :public_key.pem_decode(File.read!(certfile)),
          do: der

    key =
      case keyfile |> File.read!() |> :public_key.pem_decode() do
        [{:PrivateKeyInfo, der, :not_encrypted}] -> :public_key.der_decode(:PrivateKeyInfo, der)
        [{:ECPrivateKey, der, :not_encrypted}] -> :public_key.der_decode(:ECPrivateKey, der)
        [{:RSAPrivateKey, der, :not_encrypted}] -> :public_key.der_decode(:RSAPrivateKey, der)
      end

    {cert_der, chain, key}
  end
end
