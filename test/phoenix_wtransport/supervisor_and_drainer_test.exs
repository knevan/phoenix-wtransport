defmodule PhoenixWebTransport.SupervisorAndDrainerTest do
  use ExUnit.Case, async: false

  alias PhoenixWebTransport.{Cert, Frame}

  defmodule MultiEndpoint do
    def __sockets__ do
      [
        {"/live", PhoenixWebTransport.SupervisorAndDrainerTest.LiveTestSocket,
         [
           websocket: [
             connect_info: [:peer_data, :uri, :user_agent, :x_headers, :trace_context_headers]
           ]
         ]},
        {"/chat/:room", PhoenixWebTransport.SupervisorAndDrainerTest.ChatAuthSocket,
         [auth_token: true, websocket: [connect_info: [:peer_data, :uri, :auth_token]]]}
      ]
    end

    def config(:check_origin), do: false
    def config(:code_reloader), do: false
    def config(_), do: nil
  end

  defmodule LiveTestSocket do
    @behaviour Phoenix.Socket.Transport

    def child_spec(_opts), do: :ignore

    def connect(config) do
      notify({:live_connect, self(), config})
      {:ok, %{socket: :live}}
    end

    def init(state) do
      notify({:live_init, self()})
      {:ok, state}
    end

    def handle_in({payload, opcode: opcode}, state), do: {:reply, :ok, {opcode, payload}, state}
    def handle_info(:socket_drain, state), do: {:stop, {:shutdown, :restart}, state}
    def handle_info(_msg, state), do: {:ok, state}
    def terminate(_reason, _state), do: :ok

    defp notify(msg) do
      if pid = Application.get_env(:phoenix_wtransport, :sup_test_pid), do: send(pid, msg)
    end
  end

  defmodule ChatAuthSocket do
    @behaviour Phoenix.Socket.Transport

    def child_spec(_opts), do: :ignore

    def connect(config) do
      notify({:chat_connect, config})

      if config.connect_info[:auth_token] == "secret-jwt" do
        {:ok, %{room: config.params["room"]}}
      else
        :error
      end
    end

    def init(state), do: {:ok, state}

    def handle_in({payload, opcode: :text}, state) do
      {:reply, :ok, {:text, "#{state.room}:#{payload}"}, state}
    end

    def handle_in(_msg, state), do: {:ok, state}
    def handle_info(:socket_drain, state), do: {:stop, {:shutdown, :restart}, state}
    def handle_info(_msg, state), do: {:ok, state}
    def terminate(_reason, _state), do: :ok

    defp notify(msg) do
      if pid = Application.get_env(:phoenix_wtransport, :sup_test_pid), do: send(pid, msg)
    end
  end

  @tag :tmp_dir
  test "supervises multi-socket routes, pre-join auth_token, and graceful shutdown drain", %{
    tmp_dir: dir
  } do
    Application.put_env(:phoenix_wtransport, :sup_test_pid, self())
    on_exit(fn -> Application.delete_env(:phoenix_wtransport, :sup_test_pid) end)

    {cert_path, _key_path} = Cert.ensure!(dir)

    [{:Certificate, cert_der, :not_encrypted}] =
      cert_path |> File.read!() |> :public_key.pem_decode()

    sup_name = :"wt_sup_#{System.unique_integer([:positive])}"
    handler_id = :"wt_drain_telemetry_#{System.unique_integer([:positive])}"
    test_pid = self()

    :telemetry.attach(
      handler_id,
      [:phoenix_wtransport, :drain],
      fn event, measurements, metadata, _cfg ->
        send(test_pid, {:telemetry_drain, event, measurements, metadata})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    {:ok, sup} =
      PhoenixWebTransport.Supervisor.start_link(
        name: sup_name,
        endpoint: MultiEndpoint,
        port: 0,
        cert_dir: dir,
        register: false,
        drain_timeout: 2_000
      )

    on_exit(fn ->
      if Process.alive?(sup), do: Supervisor.stop(sup, :normal, 5_000)
    end)

    port = PhoenixWebTransport.Supervisor.port(sup)
    assert port > 0

    # 1. Connect to /live/webtransport with ConnectInfo headers
    client1 = connect_h3_client(port, cert_der)
    on_exit(fn -> safe_close(client1) end)

    live_headers = [
      {<<":method">>, <<"CONNECT">>},
      {<<":scheme">>, <<"https">>},
      {<<":authority">>, <<"localhost:#{port}">>},
      {<<":path">>, <<"/live/webtransport?vsn=2.0.0">>},
      {<<":protocol">>, <<"webtransport">>},
      {<<"user-agent">>, <<"QuicTest/1.0">>},
      {<<"x-custom-id">>, <<"abc">>},
      {<<"traceparent">>, <<"00-1234-5678-01">>}
    ]

    {:ok, sid1} = :quic_h3.request(client1, live_headers, %{end_stream: false})
    assert_receive {:quic_h3, ^client1, {:response, ^sid1, 200, _}}, 5_000
    assert_receive {:live_connect, _pid, live_cfg}, 5_000
    assert live_cfg.connect_info.user_agent == "QuicTest/1.0"
    assert live_cfg.connect_info.x_headers == [{"x-custom-id", "abc"}]
    assert live_cfg.connect_info.trace_context_headers == [{"traceparent", "00-1234-5678-01"}]
    assert live_cfg.connect_info.uri.port == port

    # 2. Connect to parameterized route /chat/:room/webtransport with pre-join :auth frame
    client2 = connect_h3_client(port, cert_der)
    on_exit(fn -> safe_close(client2) end)

    chat_headers = [
      {<<":method">>, <<"CONNECT">>},
      {<<":scheme">>, <<"https">>},
      {<<":authority">>, <<"localhost:#{port}">>},
      {<<":path">>, <<"/chat/lobby/webtransport?wt_auth=1">>},
      {<<":protocol">>, <<"webtransport">>}
    ]

    {:ok, sid2} = :quic_h3.request(client2, chat_headers, %{end_stream: false})
    assert_receive {:quic_h3, ^client2, {:response, ^sid2, 200, _}}, 5_000
    refute_received {:chat_connect, _}

    auth_token_payload = "base64url.bearer.phx." <> Base.encode64("secret-jwt")
    send_client_frames(client2, sid2, [{:auth, auth_token_payload}, {:text, "hi"}])

    assert_receive {:chat_connect, chat_cfg}, 5_000
    assert chat_cfg.params["room"] == "lobby"
    assert chat_cfg.connect_info.auth_token == "secret-jwt"

    assert {:ok, [{:text, "lobby:hi"}]} = receive_lane0_frames(client2, sid2, nil, <<>>, 5_000)

    # Verify sessions are registered under the DynamicSupervisor / Registry
    sessions = PhoenixWebTransport.Supervisor.sessions(sup)
    assert [_, _] = sessions

    # 3. Connect client 3 with missing :auth frame -> rejected with CLOSE_WEBTRANSPORT_SESSION 1008
    client3 = connect_h3_client(port, cert_der)
    on_exit(fn -> safe_close(client3) end)

    {:ok, sid3} = :quic_h3.request(client3, chat_headers, %{end_stream: false})
    assert_receive {:quic_h3, ^client3, {:response, ^sid3, 200, _}}, 5_000
    send_client_frames(client3, sid3, [{:text, "unauthenticated"}])

    assert {[{0x2843, <<1008::32, "auth token required">>}], true} =
             collect_connect_capsules(client3, sid3, <<>>, [], 5_000)

    # 4. Graceful supervisor shutdown triggers Drainer before listener closes
    sup_ref = Process.monitor(sup)
    :ok = Supervisor.stop(sup, :normal, 5_000)
    assert_receive {:DOWN, ^sup_ref, :process, ^sup, :normal}, 5_000

    assert_receive {:telemetry_drain, [:phoenix_wtransport, :drain], %{count: count}, _meta},
                   1_000

    assert count >= 2

    assert {[{0x78AE, <<>>}, {0x2843, <<1012::32, "service restart">>}], true} =
             collect_connect_capsules(client1, sid1, <<>>, [], 5_000)
  end

  @tag :tmp_dir
  test "enforces auth_timeout_ms, stream_headers cap, and max_sessions admission control", %{
    tmp_dir: dir
  } do
    {cert_path, _key_path} = Cert.ensure!(dir)

    [{:Certificate, cert_der, :not_encrypted}] =
      cert_path |> File.read!() |> :public_key.pem_decode()

    test_pid = self()
    auth_handler = :"wt_auth_timeout_#{System.unique_integer([:positive])}"
    reject_handler = :"wt_rejected_#{System.unique_integer([:positive])}"

    :telemetry.attach(
      auth_handler,
      [:phoenix_wtransport, :session, :auth_timeout],
      fn event, meas, meta, _ -> send(test_pid, {:telemetry_event, event, meas, meta}) end,
      nil
    )

    :telemetry.attach(
      reject_handler,
      [:phoenix_wtransport, :listener, :rejected],
      fn event, meas, meta, _ -> send(test_pid, {:telemetry_event, event, meas, meta}) end,
      nil
    )

    on_exit(fn ->
      :telemetry.detach(auth_handler)
      :telemetry.detach(reject_handler)
    end)

    # 1. auth_timeout_ms closes silent deferred-auth sessions with 1008
    sup_auth =
      start_supervised!(
        {PhoenixWebTransport.Supervisor,
         name: :"wt_auth_sup_#{System.unique_integer([:positive])}",
         endpoint: MultiEndpoint,
         port: 0,
         cert_dir: dir,
         register: false,
         auth_timeout_ms: 80,
         max_client_streams: 2},
        id: :sup_auth
      )

    auth_port = PhoenixWebTransport.Supervisor.port(sup_auth)
    client_timeout = connect_h3_client(auth_port, cert_der)
    on_exit(fn -> safe_close(client_timeout) end)

    {:ok, sid_timeout} =
      :quic_h3.request(
        client_timeout,
        [
          {<<":method">>, <<"CONNECT">>},
          {<<":scheme">>, <<"https">>},
          {<<":authority">>, <<"localhost:#{auth_port}">>},
          {<<":path">>, <<"/chat/lobby/webtransport?wt_auth=1">>},
          {<<":protocol">>, <<"webtransport">>}
        ],
        %{end_stream: false}
      )

    assert_receive {:quic_h3, ^client_timeout, {:response, ^sid_timeout, 200, _}}, 5_000
    [timeout_session_pid] = PhoenixWebTransport.Supervisor.sessions(sup_auth)
    timeout_ref = Process.monitor(timeout_session_pid)

    assert {[{0x2843, <<1008::32, "auth timeout">>}], true} =
             collect_connect_capsules(client_timeout, sid_timeout, <<>>, [], 5_000)

    assert_receive {:telemetry_event, [:phoenix_wtransport, :session, :auth_timeout], %{count: 1},
                    %{path: "/chat/:room"}},
                   2_000

    assert_receive {:DOWN, ^timeout_ref, :process, ^timeout_session_pid, :normal}, 2_000

    # 2. stream_headers cap bounds Slowloris client streams before session-id varint finishes
    client_cap = connect_h3_client(auth_port, cert_der)
    on_exit(fn -> safe_close(client_cap) end)

    {:ok, sid_cap} =
      :quic_h3.request(
        client_cap,
        [
          {<<":method">>, <<"CONNECT">>},
          {<<":scheme">>, <<"https">>},
          {<<":authority">>, <<"localhost:#{auth_port}">>},
          {<<":path">>, <<"/live/webtransport">>},
          {<<":protocol">>, <<"webtransport">>}
        ],
        %{end_stream: false}
      )

    assert_receive {:quic_h3, ^client_cap, {:response, ^sid_cap, 200, _}}, 5_000

    qc_cap = :quic_h3.get_quic_conn(client_cap)

    # Open 4 client bidi streams sending only the 0x41 WT_BIDI_SIGNAL type (no session id yet).
    # With max_client_streams: 2, the 3rd and 4th must be reset and stream_headers bounded <= 2.
    for _ <- 1..4 do
      {:ok, bidi_sid} = :quic_h3.open_bidi_stream(client_cap, 0x41)
      :ok = :quic.send_data(qc_cap, bidi_sid, :quic_varint.encode(0x41), false)
    end

    for _ <- 1..2 do
      assert_receive {:quic_h3, ^client_cap, {:stream_type_reset, :bidi, _reset_sid, _code}},
                     2_000
    end

    [cap_session_pid] = PhoenixWebTransport.Supervisor.sessions(sup_auth)
    cap_state = :sys.get_state(cap_session_pid)
    assert map_size(cap_state.stream_headers) + map_size(cap_state.engine.in_buf) <= 2

    # 3. max_sessions enforces DynamicSupervisor max_children and emits :rejected telemetry
    sup_cap =
      start_supervised!(
        {PhoenixWebTransport.Supervisor,
         name: :"wt_cap_sup_#{System.unique_integer([:positive])}",
         endpoint: MultiEndpoint,
         port: 0,
         cert_dir: dir,
         register: false,
         max_sessions: 1,
         quic_opts: %{max_connections: :infinity}},
        id: :sup_cap
      )

    cap_port = PhoenixWebTransport.Supervisor.port(sup_cap)
    c1 = connect_h3_client(cap_port, cert_der)
    on_exit(fn -> safe_close(c1) end)

    {:ok, s1} =
      :quic_h3.request(
        c1,
        [
          {<<":method">>, <<"CONNECT">>},
          {<<":scheme">>, <<"https">>},
          {<<":authority">>, <<"localhost:#{cap_port}">>},
          {<<":path">>, <<"/live/webtransport">>},
          {<<":protocol">>, <<"webtransport">>}
        ],
        %{end_stream: false}
      )

    assert_receive {:quic_h3, ^c1, {:response, ^s1, 200, _}}, 5_000
    assert [_] = PhoenixWebTransport.Supervisor.sessions(sup_cap)

    # Second connection hits DynamicSupervisor :max_children and is declined cleanly
    assert {:error, _reason} =
             :quic_h3.connect("127.0.0.1", cap_port, %{
               sync: true,
               timeout: 1_500,
               cacerts: [cert_der]
             })

    assert_receive {:telemetry_event, [:phoenix_wtransport, :listener, :rejected], %{count: 1},
                    %{backend: :quic, reason: :max_children}},
                   2_000

    assert Process.alive?(sup_cap)
    assert [_] = PhoenixWebTransport.Supervisor.sessions(sup_cap)
  end

  defp connect_h3_client(port, cert_der) do
    {:ok, client} =
      :quic_h3.connect("127.0.0.1", port, %{
        sync: true,
        cacerts: [cert_der],
        h3_datagram_enabled: true,
        settings: %{enable_connect_protocol: 1, h3_datagram: 1, wt_enabled: 1},
        stream_type_handler: fn
          :uni, _sid, 0x54 -> :claim
          :bidi, _sid, 0x41 -> :claim
          _, _, _ -> :ignore
        end
      })

    client
  end

  defp send_client_frames(client, sid, frames) do
    {:ok, bidi_sid} = :quic_h3.open_bidi_stream(client, 0x41)
    qc = :quic_h3.get_quic_conn(client)

    payload =
      IO.iodata_to_binary([
        :quic_varint.encode(0x41),
        :quic_varint.encode(sid),
        Enum.map(frames, fn {type, data} -> Frame.encode(type, data) end)
      ])

    :ok = :quic.send_data(qc, bidi_sid, payload, false)
  end

  defp receive_lane0_frames(client, expected_sid, stream_state, buf, timeout) do
    receive do
      {:quic_h3, ^client, {:stream_type_data, :uni, _uni_sid, data, _fin}} ->
        consume_lane0_chunk(client, expected_sid, stream_state, buf <> data, timeout)
    after
      timeout -> flunk("timed out waiting for lane 0 frame")
    end
  end

  defp consume_lane0_chunk(client, expected_sid, nil, combined, timeout) do
    case decode_varint(combined) do
      {^expected_sid, <<0::32, rest::binary>>} ->
        consume_lane0_chunk(client, expected_sid, :ready, rest, timeout)

      _ ->
        receive_lane0_frames(client, expected_sid, nil, combined, timeout)
    end
  end

  defp consume_lane0_chunk(client, expected_sid, :ready, combined, timeout) do
    case Frame.decode(combined) do
      {:ok, [_ | _] = frames, _rest} -> {:ok, frames}
      {:ok, [], rest} -> receive_lane0_frames(client, expected_sid, :ready, rest, timeout)
    end
  end

  defp decode_varint(<<0::2, v::6, rest::binary>>), do: {v, rest}
  defp decode_varint(<<1::2, v::14, rest::binary>>), do: {v, rest}
  defp decode_varint(<<2::2, v::30, rest::binary>>), do: {v, rest}
  defp decode_varint(<<3::2, v::62, rest::binary>>), do: {v, rest}
  defp decode_varint(_), do: :more

  defp collect_connect_capsules(client, sid, buf, acc, timeout) do
    receive do
      {:quic_h3, ^client, {:data, ^sid, data, fin}} ->
        {capsules, rest} = decode_all_capsules(buf <> data, [])
        all = acc ++ capsules
        if fin, do: {all, true}, else: collect_connect_capsules(client, sid, rest, all, timeout)
    after
      timeout -> flunk("timed out waiting for connect stream capsules, got: #{inspect(acc)}")
    end
  end

  defp decode_all_capsules(buf, acc) do
    case :quic_h3_capsule.decode(buf) do
      {:ok, {type, val, rest}} -> decode_all_capsules(rest, [{type, val} | acc])
      {:more, _} -> {Enum.reverse(acc), buf}
    end
  end

  defp safe_close(client) do
    :quic_h3.close(client)
  catch
    _, _ -> :ok
  end
end
