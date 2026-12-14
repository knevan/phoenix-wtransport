defmodule PhoenixWebTransport.QuicIntegrationTest do
  use ExUnit.Case, async: false

  alias PhoenixWebTransport.{Cert, Frame, Lanes, LaneScheduler, LaneSerializer, MemoryBudget}
  alias PhoenixWebTransport.Quic.Listener

  defmodule TestSocket do
    @behaviour Phoenix.Socket.Transport

    def child_spec(_opts), do: :ignore

    def connect(config) do
      test_pid = Application.get_env(:phoenix_wtransport, :test_notify_pid)
      if test_pid, do: send(test_pid, {:socket_connect, self(), config})
      {:ok, %{test_pid: test_pid}}
    end

    def init(state) do
      if state.test_pid, do: send(state.test_pid, {:socket_init, self()})
      {:ok, state}
    end

    def handle_in({"huge", opcode: :text}, state) do
      # A component diff bigger than the configured max_lane_bytes, like a large
      # table. It lands on a component lane and must still arrive.
      msg = %Phoenix.Socket.Message{
        topic: "lv:phx-1",
        event: "diff",
        payload: %{c: %{1 => %{0 => :binary.copy("x", 200_000)}}},
        join_ref: "1",
        ref: nil
      }

      {:socket_push, :binary, container} = LaneSerializer.encode!(msg)
      {:reply, :ok, {:binary, container}, state}
    end

    def handle_in({"oversized", opcode: :text}, state) do
      # Larger than any sane max_outbound_frame_bytes: the session must close
      # loudly rather than buffer the whole frame.
      msg = %Phoenix.Socket.Message{
        topic: "lv:phx-1",
        event: "diff",
        payload: %{c: %{1 => %{0 => :binary.copy("x", 5_000)}}},
        join_ref: "1",
        ref: nil
      }

      {:socket_push, :binary, container} = LaneSerializer.encode!(msg)
      {:reply, :ok, {:binary, container}, state}
    end

    def handle_in({"bulk:" <> tag, opcode: :text}, state) do
      [cid_str, size_str] = String.split(tag, ":")
      cid = String.to_integer(cid_str)
      size = String.to_integer(size_str)
      if state.test_pid, do: send(state.test_pid, {:socket_bulk, self(), cid})

      msg = %Phoenix.Socket.Message{
        topic: "lv:phx-1",
        event: "diff",
        payload: %{c: %{cid => %{0 => :binary.copy("x", size)}}},
        join_ref: "1",
        ref: nil
      }

      {:socket_push, :binary, container} = LaneSerializer.encode!(msg)
      {:reply, :ok, {:binary, container}, state}
    end

    def handle_in({"split", opcode: :text}, state) do
      if state.test_pid, do: send(state.test_pid, {:socket_split, self()})

      msg = %Phoenix.Socket.Message{
        topic: "lv:phx-1",
        event: "diff",
        payload: %{0 => "root", c: %{1 => %{0 => "pulse"}, 2 => %{0 => "heavy"}}},
        join_ref: "1",
        ref: nil
      }

      {:socket_push, :binary, container} = LaneSerializer.encode!(msg)
      {:reply, :ok, {:binary, container}, state}
    end

    def handle_in({"barrier", opcode: :text}, state) do
      msg = %Phoenix.Socket.Message{
        topic: "lv:phx-1",
        event: "diff",
        payload: %{e: [["flash", %{ok: true}]], c: %{1 => %{0 => "updated"}}},
        join_ref: "1",
        ref: nil
      }

      {:socket_push, :binary, container} = LaneSerializer.encode!(msg)
      {:reply, :ok, {:binary, container}, state}
    end

    def handle_in({"stream_barrier", opcode: :text}, state) do
      msg = %Phoenix.Socket.Message{
        topic: "lv:phx-1",
        event: "diff",
        payload: %{
          0 => %{
            2 => %{
              k: %{0 => %{0 => "rows-1", 1 => :binary.copy("x", 6_000)}, kc: 1},
              stream: ["0", [["rows-1", -1, nil, nil]], []]
            }
          },
          e: [["scroll_stream", %{id: "rows-1"}]]
        },
        join_ref: "1",
        ref: nil
      }

      {:socket_push, :binary, container} = LaneSerializer.encode!(msg)
      {:reply, :ok, {:binary, container}, state}
    end

    def handle_in({"ping_dgram", opcode: :text}, state) do
      {:reply, :ok, {:datagram, :text, "pong_dgram"}, state}
    end

    def handle_in({payload, opcode: opcode}, state) do
      if state.test_pid, do: send(state.test_pid, {:socket_in, opcode, payload})
      {:ok, state}
    end

    def handle_info(%Phoenix.Socket.Broadcast{event: "disconnect"}, state) do
      {:stop, {:shutdown, :disconnected}, 1001, state}
    end

    def handle_info(:socket_drain, state) do
      {:stop, {:shutdown, :restart}, state}
    end

    def handle_info(_msg, state), do: {:ok, state}

    def terminate(reason, state) do
      if state.test_pid, do: send(state.test_pid, {:socket_terminate, reason})
      :ok
    end
  end

  @tag :tmp_dir
  test "serves WebTransport handshake, multi-lane frames, and 1001 close capsule end-to-end", %{
    tmp_dir: dir
  } do
    %{client: client, sid: sid, session_pid: session_pid} =
      start_wt_session(dir,
        listener_opts: [check_origin: ["https://localhost"]],
        connect_path: "/live/webtransport?vsn=2.0.0",
        origin: "https://localhost"
      )

    send_client_frame(client, sid, :text, "split")

    # Collect uni streams opened by server (lanes 0, 1, 2)
    received = collect_lane_frames(client, sid, %{}, 5_000, %{0 => 1, 1 => 1, 2 => 1})

    [{:text, lane0_json}] = received[0]
    [{:text, lane1_json}] = received[1]
    [{:text, lane2_json}] = received[2]

    assert Jason.decode!(lane0_json) == ["1", nil, "lv:phx-1", "diff", %{"0" => "root"}]

    assert Jason.decode!(lane1_json) == [
             "1",
             nil,
             "lv:phx-1",
             "diff",
             %{"c" => %{"1" => %{"0" => "pulse"}}}
           ]

    assert Jason.decode!(lane2_json) == [
             "1",
             nil,
             "lv:phx-1",
             "diff",
             %{"c" => %{"2" => %{"0" => "heavy"}}}
           ]

    # Trigger 4-tuple disconnect broadcast -> expects CLOSE_WEBTRANSPORT_SESSION (1001) + fin
    send(session_pid, %Phoenix.Socket.Broadcast{event: "disconnect", payload: %{}, topic: "u:1"})
    assert_receive {:socket_terminate, :closed}, 5_000

    {capsules, true} = collect_connect_capsules(client, sid, <<>>, [], 5_000)
    assert [{0x2843, <<1001::32>>}] = capsules
  end

  @tag :tmp_dir
  test "sends DRAIN and 1012 CLOSE capsules on :socket_drain", %{tmp_dir: dir} do
    %{client: client, sid: sid, session_pid: session_pid} = start_wt_session(dir)

    send(session_pid, :socket_drain)
    assert_receive {:socket_terminate, :closed}, 5_000

    {capsules, true} = collect_connect_capsules(client, sid, <<>>, [], 5_000)
    assert [{0x78AE, <<>>}, {0x2843, <<1012::32, "service restart">>}] = capsules
  end

  @tag :tmp_dir
  test "delivers one frame larger than max_lane_bytes instead of silently dropping it", %{
    tmp_dir: dir
  } do
    # Regression: LaneScheduler used to shed a frame bigger than max_lane_bytes
    # with no error, so a big LiveView diff (a delta) vanished and that
    # component's DOM froze forever while the session stayed "connected".
    %{client: client, sid: sid} =
      start_wt_session(dir,
        listener_opts: [max_lane_bytes: 1024, max_parked_bytes: 64 * 1024 * 1024]
      )

    send_client_frame(client, sid, :text, "huge")

    received = collect_lane_frames(client, sid, %{}, 15_000, %{9 => 1})
    assert [{:text, text}] = received[9]
    assert byte_size(text) > 200_000
  end

  @tag :tmp_dir
  test "closes the session when one outbound frame exceeds max_outbound_frame_bytes", %{
    tmp_dir: dir
  } do
    # Per-frame cap: buffer nothing oversized. The session must close loudly
    # (not shed silently, which froze the component's DOM).
    %{client: client, sid: sid} =
      start_wt_session(dir, listener_opts: [max_outbound_frame_bytes: 1_000])

    send_client_frame(client, sid, :text, "oversized")

    assert_receive {:socket_terminate, _reason}, 10_000

    # The close capsule is the observable contract; the process then exits after
    # its 150 ms close-grace window.
    {capsules, _fin} = collect_connect_capsules(client, sid, <<>>, [], 10_000)
    assert [{0x2843, <<1009::32, "outbound frame too large">>}] = capsules
  end

  @tag :tmp_dir
  test "admits outbound frame at exact max_outbound_frame_bytes payload boundary", %{tmp_dir: dir} do
    # Compute exact encoded JSON payload size for cid 1 with 5_000 bytes so headers
    # push the total wire chunks past payload_size; boundary must still succeed.
    msg = %Phoenix.Socket.Message{
      topic: "lv:phx-1",
      event: "diff",
      payload: %{c: %{1 => %{0 => :binary.copy("x", 5_000)}}},
      join_ref: "1",
      ref: nil
    }

    {:socket_push, :binary, container} = LaneSerializer.encode!(msg)
    [{1, {:text, exact_json}}] = Lanes.frames_for_push({:binary, container})
    exact_payload_size = byte_size(exact_json)

    %{client: client, sid: sid} =
      start_wt_session(dir, listener_opts: [max_outbound_frame_bytes: exact_payload_size])

    send_client_frame(client, sid, :text, "oversized")
    received = collect_lane_frames(client, sid, %{}, 5_000, %{9 => 1})
    assert [{:text, ^exact_json}] = received[9]
  end

  @tag :tmp_dir
  test "MemoryBudget tracks exact wire bytes on multi-lane drain", %{tmp_dir: dir} do
    budget = MemoryBudget.new(100_000)

    %{client: client, sid: sid, session_pid: pid} =
      start_wt_session(dir, listener_opts: [memory_budget: budget])

    send_client_frame(client, sid, :text, "split")
    _received = collect_lane_frames(client, sid, %{}, 5_000, %{0 => 1, 1 => 1, 2 => 1})
    _ = :sys.get_state(pid)
    assert MemoryBudget.used(budget) == 0
  end

  @tag :tmp_dir
  test "MemoryBudget tracks deferred-control parked bytes and releases them on close", %{
    tmp_dir: dir
  } do
    budget = MemoryBudget.new(100_000)

    %{client: client, sid: sid, session_pid: pid} =
      start_wt_session(dir,
        listener_opts: [memory_budget: budget],
        quic_opts: %{max_streams_uni: 3}
      )

    send_client_frame(client, sid, :text, "split")
    assert_receive {:socket_split, ^pid}, 5_000
    _ = :sys.get_state(pid)
    {:ok, info} = PhoenixWebTransport.session_info(pid)
    assert info.parked_bytes > 0
    assert MemoryBudget.used(budget) == info.parked_bytes

    ref = Process.monitor(pid)
    send(pid, :socket_drain)
    assert_receive {:socket_terminate, :closed}, 5_000
    assert_receive {:DOWN, ^ref, :process, ^pid, :normal}, 5_000
    assert MemoryBudget.used(budget) == 0
  end

  @tag :tmp_dir
  test "MemoryBudget releases victim and evicted bytes on :reset_lane and :drop_oldest", %{
    tmp_dir: dir
  } do
    budget = MemoryBudget.new(100_000)

    # 1) :reset_lane victim eviction + retry keeps budget equal to remaining parked bytes.
    %{client: client1, sid: sid1, session_pid: pid1} =
      start_wt_session(dir,
        listener_opts: [
          memory_budget: budget,
          max_lanes: 16,
          max_lane_bytes: 10_000,
          max_parked_bytes: 12_000,
          soft_send_queue_bytes: 0,
          overflow: :reset_lane
        ]
      )

    send_client_frames(client1, sid1, [{:text, "bulk:1:8000"}, {:text, "bulk:2:8000"}])
    assert_receive {:socket_bulk, ^pid1, 1}, 5_000
    assert_receive {:socket_bulk, ^pid1, 2}, 5_000
    _ = :sys.get_state(pid1)
    {:ok, info1} = PhoenixWebTransport.session_info(pid1)
    assert info1.parked_bytes > 8_000
    assert info1.parked_bytes < 10_000
    assert Map.keys(info1.lane_bytes) == [10]
    assert MemoryBudget.used(budget) == info1.parked_bytes

    ref1 = Process.monitor(pid1)
    send(pid1, :socket_drain)
    assert_receive {:DOWN, ^ref1, :process, ^pid1, :normal}, 5_000
    assert MemoryBudget.used(budget) == 0

    # 2) :drop_oldest drops the older parked frame and releases its bytes.
    %{client: client2, sid: sid2, session_pid: pid2} =
      start_wt_session(dir,
        listener_opts: [
          memory_budget: budget,
          max_lanes: 16,
          max_lane_bytes: 7_000,
          max_parked_bytes: 64_000,
          soft_send_queue_bytes: 0,
          overflow: :drop_oldest
        ]
      )

    send_client_frames(client2, sid2, [{:text, "bulk:1:5000"}, {:text, "bulk:1:5000"}])
    assert_receive {:socket_bulk, ^pid2, 1}, 5_000
    assert_receive {:socket_bulk, ^pid2, 1}, 5_000
    _ = :sys.get_state(pid2)
    {:ok, info2} = PhoenixWebTransport.session_info(pid2)
    assert info2.parked_bytes > 5_000
    assert info2.parked_bytes < 6_000
    assert MemoryBudget.used(budget) == info2.parked_bytes

    ref2 = Process.monitor(pid2)
    send(pid2, :socket_drain)
    assert_receive {:DOWN, ^ref2, :process, ^pid2, :normal}, 5_000
    assert MemoryBudget.used(budget) == 0
  end

  @tag :tmp_dir
  test "closes session with 1013 when MemoryBudget is exhausted and leaks 0 bytes", %{
    tmp_dir: dir
  } do
    tight_budget = MemoryBudget.new(2_000)

    %{client: client, sid: sid, session_pid: pid} =
      start_wt_session(dir,
        listener_opts: [memory_budget: tight_budget, max_outbound_frame_bytes: 64_000]
      )

    ref = Process.monitor(pid)
    send_client_frame(client, sid, :text, "oversized")
    assert_receive {:socket_terminate, _reason}, 10_000
    {capsules, _fin} = collect_connect_capsules(client, sid, <<>>, [], 10_000)
    assert [{0x2843, <<1013::32, "server send budget exhausted">>}] = capsules
    assert_receive {:DOWN, ^ref, :process, ^pid, :normal}, 5_000
    assert MemoryBudget.used(tight_budget) == 0
  end

  @tag :tmp_dir
  test "falls back to control lane 0 when peer max_streams_uni limit is reached", %{tmp_dir: dir} do
    # HTTP/3 opens 3 uni streams (control, qpack encoder, qpack decoder);
    # limit 4 leaves room only for WebTransport control lane 0.
    %{client: client, sid: sid} = start_wt_session(dir, quic_opts: %{max_streams_uni: 4})

    send_client_frame(client, sid, :text, "split")

    received = collect_lane_frames(client, sid, %{}, 5_000, %{0 => 3})
    assert Map.keys(received) == [0]

    decoded = Enum.map(received[0], fn {:text, json} -> Jason.decode!(json) end)
    assert ["1", nil, "lv:phx-1", "diff", %{"0" => "root"}] in decoded
    assert ["1", nil, "lv:phx-1", "diff", %{"c" => %{"1" => %{"0" => "pulse"}}}] in decoded
    assert ["1", nil, "lv:phx-1", "diff", %{"c" => %{"2" => %{"0" => "heavy"}}}] in decoded
  end

  @tag :tmp_dir
  test "rejects oversized inbound frames with close code 1009", %{tmp_dir: dir} do
    %{client: client, sid: sid} =
      start_wt_session(dir, listener_opts: [max_frame_size: 32])

    send_client_frame(client, sid, :text, String.duplicate("x", 64))
    assert_receive {:socket_terminate, :closed}, 5_000

    {capsules, true} = collect_connect_capsules(client, sid, <<>>, [], 5_000)
    assert [{0x2843, <<1009::32, "frame too large">>}] = capsules
  end

  @tag :tmp_dir
  test "delivers causal barrier on lane 0, RFC 9297 datagrams, runtime controls, and telemetry",
       %{
         tmp_dir: dir
       } do
    test_pid = self()
    handler_id = "wt-phase4-test-#{System.unique_integer([:positive])}"

    :telemetry.attach_many(
      handler_id,
      [
        [:phoenix_wtransport, :listener, :start],
        [:phoenix_wtransport, :session, :connect],
        [:phoenix_wtransport, :lane, :send],
        [:phoenix_wtransport, :datagram, :send],
        [:phoenix_wtransport, :datagram, :receive]
      ],
      fn event, measurements, metadata, _cfg ->
        send(test_pid, {:telemetry_event, event, measurements, metadata})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    %{client: client, sid: sid, session_pid: session_pid} =
      start_wt_session(dir,
        listener_opts: [
          max_lanes: 8,
          max_data: 1_048_576,
          max_receive_window: 524_288,
          socket_backend: :socket
        ]
      )

    # 1) Runtime inspection & congestion control APIs
    assert {:ok, info} = PhoenixWebTransport.session_info(session_pid)
    assert info.session_id == sid
    assert info.datagrams_enabled? == true
    assert info.max_datagram_size > 0
    assert {:ok, stats} = PhoenixWebTransport.path_stats(session_pid)
    assert is_map(stats)
    assert :ok = PhoenixWebTransport.set_congestion_control(session_pid, :bbr)

    # 2) Causal barrier: component lane 1 + wrapped lane 0 ["__wt_barrier", {"1": 1}, ...]
    send_client_frame(client, sid, :text, "barrier")

    {received, streams} =
      collect_lane_frames_with_state(client, sid, %{}, 5_000, %{0 => 1, 1 => 1})

    [{:text, lane0_json}] = received[0]
    assert ["__wt_barrier", %{"1" => 1}, ctrl_msg] = Jason.decode!(lane0_json)
    assert List.last(ctrl_msg) == %{"e" => [["flash", %{"ok" => true}]]}

    # 3) RFC 9297 Datagram round-trip + oversized automatic lane-0 fallback
    :ok = :quic_h3.send_datagram(client, sid, <<0, "ping_dgram">>)
    assert_receive {:quic_h3, ^client, {:datagram, ^sid, <<0, "pong_dgram">>}}, 5_000

    oversized = String.duplicate("z", info.max_datagram_size + 256)
    :ok = PhoenixWebTransport.send_datagram(session_pid, oversized, type: :text)

    {received2, _streams} =
      collect_lane_frames_with_state(client, sid, reset_decoded(streams), 5_000, %{0 => 1})

    assert [{:text, ^oversized}] = received2[0]

    # 4) Stream deadline API on open lane 1
    assert :ok = PhoenixWebTransport.set_stream_deadline(session_pid, 1, 5_000)

    # 5) Telemetry assertions
    assert_received {:telemetry_event, [:phoenix_wtransport, :listener, :start], %{port: _},
                     %{backend: :quic}}

    assert_received {:telemetry_event, [:phoenix_wtransport, :session, :connect], %{count: 1},
                     %{result: :ok, status: 200}}

    assert_received {:telemetry_event, [:phoenix_wtransport, :lane, :send], %{bytes: _},
                     %{slot: 0, tier: :control}}

    assert_received {:telemetry_event, [:phoenix_wtransport, :datagram, :receive], %{bytes: 11},
                     %{backend: :quic}}

    assert_received {:telemetry_event, [:phoenix_wtransport, :datagram, :send], %{bytes: _},
                     %{result: :ok}}

    assert_received {:telemetry_event, [:phoenix_wtransport, :datagram, :send], %{bytes: _},
                     %{result: :fallback}}
  end

  @tag :tmp_dir
  test "receives concurrent frames across multiple client bidi streams (control + binary upload)",
       %{tmp_dir: dir} do
    %{client: client, sid: sid} = start_wt_session(dir)

    # Primary bidi stream sends text control message, secondary bidi stream sends binary upload chunk
    send_client_frame(client, sid, :text, "ctrl-hello")
    upload_chunk = :binary.copy(<<0xAB>>, 8_192)
    send_client_frame(client, sid, :binary, upload_chunk)

    assert_receive {:socket_in, :text, "ctrl-hello"}, 5_000
    assert_receive {:socket_in, :binary, ^upload_chunk}, 5_000
  end

  @tag :tmp_dir
  test "routes Phoenix 1.8 stream/3 updates onto bulk QUIC lanes with causal barriers end-to-end",
       %{tmp_dir: dir} do
    %{client: client, sid: sid} = start_wt_session(dir)

    stream_lane = LaneSerializer.stream_lane_id([0, 2], "0")
    {expected_slot, :bulk, _} = LaneScheduler.slot_for(LaneScheduler.new(), stream_lane, 6_100)
    assert expected_slot > 0

    send_client_frame(client, sid, :text, "stream_barrier")

    received =
      collect_lane_frames(client, sid, %{}, 5_000, %{0 => 1, expected_slot => 1})

    [{:text, stream_json}] = received[expected_slot]
    [{:text, barrier_json}] = received[0]

    assert [
             "1",
             nil,
             "lv:phx-1",
             "diff",
             %{"0" => %{"2" => %{"stream" => ["0", [["rows-1", -1, nil, nil]], []]}}}
           ] = Jason.decode!(stream_json)

    slot_key = Integer.to_string(expected_slot)

    assert [
             "__wt_barrier",
             %{^slot_key => 1},
             ["1", nil, "lv:phx-1", "diff", %{"e" => [["scroll_stream", %{"id" => "rows-1"}]]}]
           ] = Jason.decode!(barrier_json)
  end

  @tag :tmp_dir
  test "hot-reloads TLS certificates without restarting the listener or dropping existing sessions",
       %{tmp_dir: dir} do
    cert_path = Path.join(dir, "cert.pem")
    key_path = Path.join(dir, "key.pem")
    {cert_a_der, key_a} = Cert.generate_keypair()
    hash_a = Cert.hash_hex_der(cert_a_der)
    write_pem_pair!(cert_path, key_path, cert_a_der, key_a)

    parent = self()
    handler_id = :"wt_cert_reload_#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler_id,
      [:phoenix_wtransport, :listener, :cert_reloaded],
      fn event, measurements, metadata, _ ->
        send(parent, {:telemetry, event, measurements, metadata})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    listener_name = :"wt_reload_test_#{System.unique_integer([:positive])}"

    {:ok, listener} =
      start_supervised(
        Supervisor.child_spec(
          {Listener,
           [
             name: listener_name,
             server_name: listener_name,
             register: false,
             endpoint: TestEndpoint,
             socket: TestSocket,
             path: "/live",
             port: 0,
             certfile: cert_path,
             keyfile: key_path,
             cert_reload_interval_ms: false,
             check_origin: false
           ]},
          id: listener_name
        )
      )

    Application.put_env(:phoenix_wtransport, :test_notify_pid, self())
    on_exit(fn -> Application.delete_env(:phoenix_wtransport, :test_notify_pid) end)

    port = Listener.port(listener)

    # 1) Client 1 connects trusting cert A; verify webtransport?/1 identifies the live session pid.
    {:ok, client1} = connect_wt_client(port, cert_a_der)
    on_exit(fn -> safe_close_client(client1) end)
    sid1 = open_wt_session!(client1, "/live/webtransport?vsn=2.0.0")
    assert_receive {:socket_init, session1_pid}, 5_000
    assert PhoenixWebTransport.webtransport?(session1_pid)
    assert PhoenixWebTransport.webtransport?(%{transport_pid: session1_pid})

    # 2) Rotate cert on disk to cert B and hot-reload.
    {cert_b_der, key_b} = Cert.generate_keypair()
    hash_b = Cert.hash_hex_der(cert_b_der)
    assert hash_a != hash_b
    write_pem_pair!(cert_path, key_path, cert_b_der, key_b)

    assert {:ok, %{cert_hash: ^hash_b, changed?: true}} =
             PhoenixWebTransport.reload_certs(listener)

    assert_receive {:telemetry, [:phoenix_wtransport, :listener, :cert_reloaded], %{count: 1},
                    %{backend: :quic, changed?: true}}

    # 3) Client 2 connects on the SAME port trusting ONLY cert B -> handshake succeeds.
    {:ok, client2} = connect_wt_client(port, cert_b_der)
    on_exit(fn -> safe_close_client(client2) end)
    _sid2 = open_wt_session!(client2, "/live/webtransport?vsn=2.0.0")
    assert_receive {:socket_init, session2_pid}, 5_000
    assert session2_pid != session1_pid

    # 4) Existing Client 1 session stayed open and responsive across cert rotation.
    send_client_frame(client1, sid1, :text, "still-alive")
    assert_receive {:socket_in, :text, "still-alive"}, 5_000

    # 5) Mismatched cert/key pair (e.g. half-completed ACME rotation) is rejected
    #    with {:error, :cert_key_mismatch} without clobbering active cert B.
    write_pem_pair!(cert_path, key_path, cert_a_der, key_b)
    assert {:error, :cert_key_mismatch} = PhoenixWebTransport.reload_certs(listener)

    # 6) Corrupted file on disk returns {:error, _} without crashing or clobbering active cert B.
    File.write!(cert_path, "not-a-valid-pem")
    assert {:error, _reason} = PhoenixWebTransport.reload_certs(listener)
    assert Process.alive?(listener)

    {:ok, client3} = connect_wt_client(port, cert_b_der)
    on_exit(fn -> safe_close_client(client3) end)
    _sid3 = open_wt_session!(client3, "/live/webtransport?vsn=2.0.0")
    assert_receive {:socket_init, _session3_pid}, 5_000
  end

  defp write_pem_pair!(cert_path, key_path, cert_der, ec_priv) do
    cert_pem = :public_key.pem_encode([{:Certificate, cert_der, :not_encrypted}])
    key_pem = :public_key.pem_encode([:public_key.pem_entry_encode(:ECPrivateKey, ec_priv)])
    File.write!(cert_path, cert_pem)
    File.write!(key_path, key_pem)
  end

  defp connect_wt_client(port, cert_der) do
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
  end

  defp open_wt_session!(client, path) do
    headers = [
      {":method", "CONNECT"},
      {":protocol", "webtransport"},
      {":scheme", "https"},
      {":authority", "localhost"},
      {":path", path}
    ]

    {:ok, sid} = :quic_h3.request(client, headers)

    receive do
      {:quic_h3, ^client, {:response, ^sid, 200, _resp_headers}} -> sid
    after
      5_000 -> flunk("timed out waiting for 200 CONNECT response")
    end
  end

  defp safe_close_client(client) do
    :quic_h3.close(client)
  catch
    _, _ -> :ok
  end

  defp start_wt_session(dir, opts \\ []) do
    Application.put_env(:phoenix_wtransport, :test_notify_pid, self())
    on_exit(fn -> Application.delete_env(:phoenix_wtransport, :test_notify_pid) end)

    {cert_path, _key_path} = Cert.ensure!(dir)

    [{:Certificate, cert_der, :not_encrypted}] =
      cert_path |> File.read!() |> :public_key.pem_decode()

    listener_name = :"wt_test_#{System.unique_integer([:positive])}"

    base_listener_opts = [
      name: listener_name,
      server_name: listener_name,
      register: false,
      endpoint: TestEndpoint,
      socket: TestSocket,
      path: "/live",
      port: 0,
      cert_dir: dir,
      check_origin: false
    ]

    {:ok, listener} =
      start_supervised(
        Supervisor.child_spec(
          {Listener, Keyword.merge(base_listener_opts, Keyword.get(opts, :listener_opts, []))},
          id: listener_name
        )
      )

    port = Listener.port(listener)
    assert port > 0

    {:ok, client} =
      :quic_h3.connect("127.0.0.1", port, %{
        sync: true,
        cacerts: [cert_der],
        h3_datagram_enabled: true,
        quic_opts: Keyword.get(opts, :quic_opts, %{}),
        settings: %{enable_connect_protocol: 1, h3_datagram: 1, wt_enabled: 1},
        stream_type_handler: fn
          :uni, _sid, 0x54 -> :claim
          :bidi, _sid, 0x41 -> :claim
          _, _, _ -> :ignore
        end
      })

    on_exit(fn ->
      try do
        :quic_h3.close(client)
      catch
        _, _ -> :ok
      end
    end)

    origin_headers =
      case Keyword.get(opts, :origin) do
        nil -> []
        origin -> [{<<"origin">>, origin}]
      end

    headers =
      [
        {<<":method">>, <<"CONNECT">>},
        {<<":scheme">>, <<"https">>},
        {<<":authority">>, <<"localhost:#{port}">>},
        {<<":path">>, Keyword.get(opts, :connect_path, "/live")},
        {<<":protocol">>, <<"webtransport">>}
      ] ++ origin_headers

    {:ok, sid} = :quic_h3.request(client, headers, %{end_stream: false})
    assert_receive {:quic_h3, ^client, {:response, ^sid, 200, _resp_headers}}, 5_000
    assert_receive {:socket_init, session_pid}, 5_000

    %{client: client, sid: sid, session_pid: session_pid, port: port}
  end

  defp send_client_frame(client, sid, type, payload) do
    send_client_frames(client, sid, [{type, payload}])
  end

  defp send_client_frames(client, sid, frames) do
    {:ok, bidi_sid} = :quic_h3.open_bidi_stream(client, 0x41)
    qc = :quic_h3.get_quic_conn(client)

    client_payload =
      IO.iodata_to_binary([
        :quic_varint.encode(0x41),
        :quic_varint.encode(sid),
        Enum.map(frames, fn {type, payload} -> Frame.encode(type, payload) end)
      ])

    :ok = :quic.send_data(qc, bidi_sid, client_payload, false)
  end

  # Collects until every expected lane has at least the requested frame count.
  defp collect_lane_frames(client, sid, streams, timeout, expected_counts) do
    {decoded, _streams} =
      collect_lane_frames_with_state(client, sid, streams, timeout, expected_counts)

    decoded
  end

  defp collect_lane_frames_with_state(client, sid, streams, timeout, expected_counts) do
    decoded = decoded_by_lane(streams)

    done? =
      Enum.all?(expected_counts, fn {lane, min_count} ->
        length(Map.get(decoded, lane, [])) >= min_count
      end)

    if done? do
      {decoded, streams}
    else
      receive do
        {:quic_h3, ^client, {:stream_type_open, :uni, stream_id, 0x54}} ->
          streams = Map.put_new(streams, stream_id, {:header, <<>>})
          collect_lane_frames_with_state(client, sid, streams, timeout, expected_counts)

        {:quic_h3, ^client, {:stream_type_data, :uni, stream_id, data, _fin}} ->
          streams = feed_uni_data(streams, stream_id, sid, data)
          collect_lane_frames_with_state(client, sid, streams, timeout, expected_counts)

        {:quic_h3, ^client, {:closed, reason}} ->
          flunk(
            "client closed early: #{inspect(reason)}, got: #{inspect(decoded_by_lane(streams))}"
          )

        {:quic_h3, ^client, {:goaway, last_id}} ->
          flunk("client received goaway(#{inspect(last_id)})")

        {:socket_terminate, reason} ->
          flunk("server socket terminated early: #{inspect(reason)}")
      after
        timeout ->
          flunk("timed out waiting for lane frames, got: #{inspect(decoded_by_lane(streams))}")
      end
    end
  end

  defp reset_decoded(streams) do
    Map.new(streams, fn
      {stream_id, {:lane, lane, _frames, tail}} -> {stream_id, {:lane, lane, [], tail}}
      other -> other
    end)
  end

  defp feed_uni_data(streams, stream_id, expected_sid, data) do
    case Map.get(streams, stream_id, {:header, <<>>}) do
      {:header, buf} ->
        combined = buf <> data

        with {sess_id, rest} <- decode_varint(combined),
             true <- sess_id == expected_sid,
             <<lane::32, frame_bytes::binary>> <- rest do
          {:ok, frames, tail} = Frame.decode(frame_bytes)
          Map.put(streams, stream_id, {:lane, lane, frames, tail})
        else
          _ -> Map.put(streams, stream_id, {:header, combined})
        end

      {:lane, lane, frames, buf} ->
        {:ok, more_frames, tail} = Frame.decode(buf <> data)
        Map.put(streams, stream_id, {:lane, lane, frames ++ more_frames, tail})
    end
  end

  defp decoded_by_lane(streams) do
    for {_stream_id, {:lane, lane, frames, _tail}} <- streams, into: %{} do
      {lane, frames}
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

        if fin do
          {all, true}
        else
          collect_connect_capsules(client, sid, rest, all, timeout)
        end
    after
      timeout ->
        flunk("timed out waiting for connect stream close capsules, got: #{inspect(acc)}")
    end
  end

  defp decode_all_capsules(buf, acc) do
    case :quic_h3_capsule.decode(buf) do
      {:ok, {type, val, rest}} -> decode_all_capsules(rest, [{type, val} | acc])
      {:more, _} -> {Enum.reverse(acc), buf}
    end
  end
end
