defmodule PhoenixWebTransport.SessionEngineTest do
  use ExUnit.Case, async: true

  alias PhoenixWebTransport.{Frame, LaneSerializer, SessionEngine}

  defmodule FakeSocket do
    @behaviour Phoenix.Socket.Transport

    def child_spec(_opts), do: :ignore
    def connect(%{params: %{"reject" => "1"}}), do: :error
    def connect(%{params: %{"reason" => r}}), do: {:error, r}
    def connect(config), do: {:ok, %{config: config, in_msgs: [], terminated: nil}}

    def init(state), do: {:ok, Map.put(state, :inited_pid, self())}

    def handle_in({"ping", opcode: :text}, state) do
      {:reply, :ok, {:text, "pong"}, state}
    end

    def handle_in({"multi", opcode: :text}, state) do
      {:reply, :ok, [{:text, "a"}, {:binary, <<1, 2>>}], state}
    end

    def handle_in({"stop4", opcode: :text}, state) do
      {:stop, {:shutdown, :disconnected}, 1001, state}
    end

    def handle_in({payload, opcode: _}, state) do
      {:ok, update_in(state.in_msgs, &[payload | &1])}
    end

    def handle_info(:disconnect_broadcast, state) do
      {:stop, {:shutdown, :disconnected}, 1001, state}
    end

    def handle_info(:socket_drain, state) do
      {:stop, {:shutdown, :restart}, state}
    end

    def handle_info(:stop_with_flush, state) do
      {:stop, :normal, {1008, "policy"}, [{:text, "goodbye"}], state}
    end

    def handle_info({:push_msg, push}, state) do
      {:push, push, state}
    end

    def handle_info(_msg, state), do: {:ok, state}

    def terminate(reason, state) do
      send(self(), {:socket_terminated, reason, state})
      :ok
    end
  end

  defp build_engine(opts \\ []) do
    Keyword.merge([endpoint: FakeEndpoint, socket: FakeSocket, path: "/live"], opts)
    |> SessionEngine.new()
  end

  describe "connect/2" do
    test "validates protocol, path, and origin" do
      engine = build_engine(check_origin: ["https://app.example.com"])

      assert {:error, 400, {:protocol, :missing}} =
               SessionEngine.connect(engine, %{path: "/live", headers: []})

      assert {:error, 400, {:protocol, "websocket"}} =
               SessionEngine.connect(engine, %{
                 path: "/live",
                 headers: [{":protocol", "websocket"}]
               })

      assert {:error, 404, {:path, "/live2"}} =
               SessionEngine.connect(engine, %{
                 path: "/live2",
                 headers: [{":protocol", "webtransport"}, {"origin", "https://app.example.com"}]
               })

      assert {:error, 403, :origin_missing} =
               SessionEngine.connect(engine, %{
                 path: "/live",
                 headers: [{":protocol", "webtransport"}]
               })

      assert {:error, 403, {:origin_not_allowed, "https://evil.test"}} =
               SessionEngine.connect(engine, %{
                 path: "/live",
                 headers: [{":protocol", "webtransport"}, {"origin", "https://evil.test"}]
               })

      assert {:ok, connected} =
               SessionEngine.connect(engine, %{
                 path: "/live/webtransport?vsn=2.0.0&token=abc",
                 headers: [
                   {":protocol", "WebTransport"},
                   {"origin", "https://app.example.com"},
                   {":authority", "app.example.com:4433"}
                 ]
               })

      assert connected.socket_state.config.params == %{"vsn" => "2.0.0", "token" => "abc"}
      assert connected.socket_state.config.transport == :webtransport
    end

    test "maps socket connect refusal to 403" do
      engine = build_engine()

      assert {:error, 403, :socket_refused} =
               SessionEngine.connect(engine, %{
                 path: "/live?reject=1",
                 headers: [{":protocol", "webtransport"}]
               })

      assert {:error, 403, "denied"} =
               SessionEngine.connect(engine, %{
                 path: "/live?reason=denied",
                 headers: [{":protocol", "webtransport"}]
               })
    end
  end

  describe "handle_in/3 and handle_info/2" do
    setup do
      {:ok, engine} =
        build_engine(max_frame_size: 128, max_in_buf_bytes: 256)
        |> SessionEngine.connect(%{
          path: "/live",
          headers: [{":protocol", "webtransport"}]
        })

      {:ok, engine} = SessionEngine.init_socket(engine)
      {:ok, engine: SessionEngine.open_stream(engine, 0)}
    end

    test "decodes inbound frames and executes replies", %{engine: engine} do
      payload = IO.iodata_to_binary([Frame.encode(:text, "ping"), Frame.encode(:text, "multi")])
      {engine, actions} = SessionEngine.handle_in(engine, 0, payload)

      assert actions == [
               {:push, 0, {:text, "pong"}},
               {:push, 0, {:text, "a"}},
               {:push, 0, {:binary, <<1, 2>>}}
             ]

      assert engine.in_buf_bytes == 0
    end

    test "splits LaneSerializer containers across lanes on push", %{engine: engine} do
      msg = %Phoenix.Socket.Message{
        topic: "lv:phx-1",
        event: "diff",
        payload: %{0 => "root", c: %{3 => %{0 => "delta"}}},
        join_ref: "1",
        ref: nil
      }

      {:socket_push, :binary, container} = LaneSerializer.encode!(msg)
      {_engine, actions} = SessionEngine.handle_info(engine, {:push_msg, {:binary, container}})

      assert [{:push, 0, {:text, root_json}}, {:push, 3, {:text, comp_json}}] = actions
      assert Jason.decode!(root_json) == ["1", nil, "lv:phx-1", "diff", %{"0" => "root"}]

      assert Jason.decode!(comp_json) == [
               "1",
               nil,
               "lv:phx-1",
               "diff",
               %{"c" => %{"3" => %{"0" => "delta"}}}
             ]
    end

    test "closes with 1009 on oversized frame or inbound buffer exhaustion", %{engine: engine} do
      {next_engine, actions} = SessionEngine.handle_in(engine, 0, <<200::32>>)
      assert next_engine.closing
      assert actions == [{:close_session, 1009, "frame too large"}]

      # Large partial valid-header stream exceeding max_in_buf_bytes across two streams
      engine2 = SessionEngine.open_stream(engine, 4)

      {engine2, []} =
        SessionEngine.handle_in(engine2, 0, <<120::32, 0, String.duplicate("a", 100)::binary>>)

      {engine2, []} =
        SessionEngine.handle_in(engine2, 4, <<120::32, 0, String.duplicate("b", 100)::binary>>)

      {engine2, actions2} = SessionEngine.handle_in(engine2, 4, String.duplicate("c", 80))

      assert engine2.closing
      assert actions2 == [{:close_session, 1009, "inbound buffer exceeded"}]
    end

    test "supports 3, 4, and 5-tuple :stop returns including 1001 disconnect and 1012 drain", %{
      engine: engine
    } do
      {e1, a1} = SessionEngine.handle_info(engine, :disconnect_broadcast)
      assert e1.closing
      assert a1 == [{:close_session, 1001, ""}]

      {e2, a2} = SessionEngine.handle_info(engine, :socket_drain)
      assert e2.closing
      assert a2 == [:drain_session, {:close_session, 1012, "service restart"}]

      {e3, a3} = SessionEngine.handle_info(engine, :stop_with_flush)
      assert e3.closing
      assert a3 == [{:push, 0, {:text, "goodbye"}}, {:close_session, 1008, "policy"}]

      {e4, a4} =
        SessionEngine.handle_in(engine, 0, IO.iodata_to_binary(Frame.encode(:text, "stop4")))

      assert e4.closing
      assert a4 == [{:close_session, 1001, ""}]
    end

    test "terminate/2 runs at most once", %{engine: engine} do
      engine = SessionEngine.terminate(engine, {:closed, 1001, ""})
      assert_received {:socket_terminated, :closed, _}

      _engine = SessionEngine.terminate(engine, :closed)
      refute_received {:socket_terminated, _, _}
    end

    test "emits :push_barrier on mixed push_event + component diffs", %{engine: engine} do
      msg = %Phoenix.Socket.Message{
        topic: "lv:phx-1",
        event: "diff",
        payload: %{e: [["toast", %{ok: true}]], c: %{3 => %{0 => "delta"}}},
        join_ref: "1",
        ref: nil
      }

      {:socket_push, :binary, container} = LaneSerializer.encode!(msg)
      {_engine, actions} = SessionEngine.handle_info(engine, {:push_msg, {:binary, container}})

      assert [{:push, 3, {:text, _comp}}, {:push_barrier, 0, {:text, _ctrl}, [3]}] = actions
    end

    test "dispatches inbound datagrams and enforces max_frame_size", %{engine: engine} do
      {_engine, actions} =
        SessionEngine.handle_datagram(
          engine,
          PhoenixWebTransport.Lanes.encode_datagram(:text, "ping")
        )

      assert actions == [{:push, 0, {:text, "pong"}}]

      {closing_engine, err_actions} =
        SessionEngine.handle_datagram(engine, String.duplicate("x", 200))

      assert closing_engine.closing
      assert err_actions == [{:close_session, 1009, "datagram too large"}]
    end

    test "enforces max_client_streams and frees capacity on close_stream", %{engine: engine} do
      limited = %{engine | max_client_streams: 2}
      assert SessionEngine.admit_stream?(limited, 0)
      assert SessionEngine.admit_stream?(limited, 4)

      limited = SessionEngine.open_stream(limited, 4)
      assert SessionEngine.admit_stream?(limited, 4)
      refute SessionEngine.admit_stream?(limited, 8)

      limited = SessionEngine.close_stream(limited, 4)
      assert SessionEngine.admit_stream?(limited, 8)
      # Pending stream headers count toward max_client_streams.
      refute SessionEngine.admit_stream?(limited, 8, 1)
    end

    test "reassembles multi-chunk frames split across header and body boundaries", %{
      engine: engine
    } do
      f1 = IO.iodata_to_binary(Frame.encode(:text, "ping"))
      f2 = IO.iodata_to_binary(Frame.encode(:binary, String.duplicate("x", 60)))
      stream_bytes = f1 <> f2

      slices =
        stream_bytes
        |> :binary.bin_to_list()
        |> Enum.chunk_every(2)
        |> Enum.map(&:binary.list_to_bin/1)

      {final_engine, actions} =
        Enum.reduce(slices, {engine, []}, fn chunk, {eng, acc} ->
          {next_eng, acts} = SessionEngine.handle_in(eng, 0, chunk)
          {next_eng, acc ++ acts}
        end)

      assert actions == [{:push, 0, {:text, "pong"}}]
      assert final_engine.in_buf_bytes == 0
      assert final_engine.socket_state.in_msgs == [String.duplicate("x", 60)]

      # Oversized 4-byte length split across 2+2 bytes is rejected immediately at byte 4.
      <<hi::binary-size(2), lo::binary-size(2)>> = <<200::32>>
      {eng1, []} = SessionEngine.handle_in(engine, 0, hi)
      {eng2, err_actions} = SessionEngine.handle_in(eng1, 0, lo)
      assert eng2.closing
      assert err_actions == [{:close_session, 1009, "frame too large"}]

      # Invalid frame type arriving on byte 5 after 4-byte length is rejected immediately.
      {eng3, []} = SessionEngine.handle_in(engine, 0, <<10::32>>)
      {eng4, bad_type_actions} = SessionEngine.handle_in(eng3, 0, <<99, "abcdef">>)
      assert eng4.closing
      assert bad_type_actions == [{:close_session, 1002, "protocol error"}]
    end
  end
end
