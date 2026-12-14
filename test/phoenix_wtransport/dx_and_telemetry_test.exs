defmodule PhoenixWebTransport.DxAndTelemetryTest do
  use ExUnit.Case, async: true

  alias PhoenixWebTransport.{LiveView, Telemetry, Token}

  defmodule FakeEndpoint do
    def config(:secret_key_base), do: String.duplicate("a", 64)
    def config(_), do: nil

    def __sockets__ do
      [{"/live", PhoenixWebTransport.DxAndTelemetryTest.FakeSocket, []}]
    end
  end

  defmodule FakeSocket do
    @behaviour Phoenix.Socket.Transport
    def child_spec(_opts), do: :ignore
    def connect(_config), do: {:ok, %{}}
    def init(state), do: {:ok, state}
    def handle_in(_msg, state), do: {:ok, state}
    def handle_info(_msg, state), do: {:ok, state}
    def terminate(_reason, _state), do: :ok
  end

  describe "PhoenixWebTransport.webtransport?/1" do
    test "identifies Phoenix.Socket transports and non-session processes" do
      wt_socket = %Phoenix.Socket{transport: :webtransport}
      ws_socket = %Phoenix.Socket{transport: :websocket}
      lp_socket = %Phoenix.Socket{transport: :longpoll}

      assert PhoenixWebTransport.webtransport?(wt_socket)
      refute PhoenixWebTransport.webtransport?(ws_socket)
      refute PhoenixWebTransport.webtransport?(lp_socket)
      refute PhoenixWebTransport.webtransport?(%{transport_pid: nil})
      refute PhoenixWebTransport.webtransport?(%{transport_pid: self()})
      refute PhoenixWebTransport.webtransport?(self())
      refute PhoenixWebTransport.webtransport?(nil)
    end
  end

  describe "PhoenixWebTransport.push_datagram/4" do
    test "encodes Phoenix V2 JSON and sends datagram to transport_pid on WebTransport sockets" do
      socket = %Phoenix.Socket{
        transport: :webtransport,
        transport_pid: self(),
        topic: "room:lobby",
        join_ref: "7"
      }

      assert :ok ==
               PhoenixWebTransport.push_datagram(socket, "cursor", %{x: 10, y: 20})

      assert_receive {:phoenix_wt_datagram, :text, json}
      assert Jason.decode!(json) == ["7", nil, "room:lobby", "cursor", %{"x" => 10, "y" => 20}]
    end

    test "falls back to Phoenix.Channel.push/3 on non-WebTransport sockets by default" do
      socket = %Phoenix.Socket{
        transport: :websocket,
        transport_pid: self(),
        serializer: Phoenix.Socket.V2.JSONSerializer,
        topic: "room:lobby",
        join_ref: "3",
        joined: true
      }

      assert :ok == PhoenixWebTransport.push_datagram(socket, "cursor", %{x: 1})

      assert_receive {:socket_push, :text, iodata}

      assert Jason.decode!(IO.iodata_to_binary(iodata)) == [
               "3",
               nil,
               "room:lobby",
               "cursor",
               %{"x" => 1}
             ]
    end

    test "drops message without pushing when fallback: false on non-WebTransport sockets" do
      socket = %Phoenix.Socket{
        transport: :websocket,
        transport_pid: self(),
        serializer: Phoenix.Socket.V2.JSONSerializer,
        topic: "room:lobby",
        join_ref: "3",
        joined: true
      }

      assert :ok ==
               PhoenixWebTransport.push_datagram(socket, "cursor", %{x: 1}, fallback: false)

      refute_receive {:socket_push, _, _}
      refute_receive {:phoenix_wt_datagram, _, _}
    end
  end

  describe "PhoenixWebTransport.LiveView on_mount hook & token verification" do
    test "skips token requirement on disconnected dead render and assigns defaults" do
      dead_socket = %{endpoint: FakeEndpoint, transport_pid: nil, assigns: %{}, private: %{}}

      assert {:cont, updated} = LiveView.on_mount(:verify_token, %{}, %{}, dead_socket)
      assert updated.assigns[:webtransport?] == false
      assert updated.assigns[:wt_claims] == nil
      assert {:error, :disconnected} == LiveView.verify_connect_token(dead_socket)
    end

    test "verifies signed connect_params token on connected mount" do
      token = Token.sign(FakeEndpoint, %{"user_id" => 99})

      connected_socket = %{
        endpoint: FakeEndpoint,
        transport_pid: self(),
        assigns: %{},
        private: %{connect_params: %{"wt_token" => token}}
      }

      assert {:ok, %{"user_id" => 99}} == LiveView.verify_connect_token(connected_socket)
      assert {:cont, updated} = LiveView.on_mount(:verify_token, %{}, %{}, connected_socket)
      assert updated.assigns[:wt_claims] == %{"user_id" => 99}
      assert updated.assigns[:webtransport?] == false
    end

    test "halts when required?: :always and token is missing or invalid" do
      bad_socket = %{
        endpoint: FakeEndpoint,
        transport_pid: self(),
        assigns: %{},
        private: %{connect_params: %{"wt_token" => "tampered"}}
      }

      assert {:halt, halted} =
               LiveView.on_mount([required?: :always], %{}, %{}, bad_socket)

      assert halted.assigns[:wt_claims] == nil
      assert halted.assigns[:wt_auth_error] == :invalid

      custom_error = fn sock, reason ->
        put_in(sock, [:assigns, :custom_reason], reason)
      end

      assert {:halt, custom_halted} =
               LiveView.on_mount(
                 [required?: :always, on_error: custom_error],
                 %{},
                 %{},
                 put_in(bad_socket, [:private, :connect_params], %{})
               )

      assert custom_halted.assigns[:custom_reason] == :missing
    end
  end

  describe "PhoenixWebTransport.Telemetry" do
    test "periodic_measurements/1 and dispatch_stats/1 emit active sessions and memory budget" do
      assert [{Telemetry, :dispatch_stats, [:my_sup]}] = Telemetry.periodic_measurements(:my_sup)

      # Non-running supervisor returns :ok silently without raising.
      assert :ok == Telemetry.dispatch_stats(:nonexistent_wt_supervisor_for_test)
    end

    @tag :tmp_dir
    test "dispatches live supervisor session count and memory budget telemetry", %{tmp_dir: dir} do
      sup_name = :"wt_telemetry_sup_#{System.unique_integer([:positive])}"

      {:ok, _sup} =
        start_supervised(
          {PhoenixWebTransport.Supervisor,
           name: sup_name,
           endpoint: FakeEndpoint,
           port: 0,
           cert_dir: dir,
           register: false,
           cert_reload_interval_ms: false,
           max_total_parked_bytes: 1_048_576}
        )

      parent = self()
      handler_id = :"wt_poller_test_#{System.unique_integer([:positive])}"

      :telemetry.attach_many(
        handler_id,
        [[:phoenix_wtransport, :sessions], [:phoenix_wtransport, :memory_budget]],
        fn event, measurements, metadata, _cfg ->
          send(parent, {:poller_event, event, measurements, metadata})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler_id) end)

      assert :ok == Telemetry.dispatch_stats(sup_name)

      assert_receive {:poller_event, [:phoenix_wtransport, :sessions], %{active: 0},
                      %{supervisor: ^sup_name}}

      assert_receive {:poller_event, [:phoenix_wtransport, :memory_budget],
                      %{used_bytes: 0, limit_bytes: 1_048_576}, %{supervisor: ^sup_name}}

      assert {:ok, %{cert_hash: hash, changed?: false}} =
               PhoenixWebTransport.reload_certs(sup_name)

      assert is_binary(hash) and byte_size(hash) == 64
    end
  end
end
