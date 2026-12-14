defmodule PhoenixWebTransport.ConnectInfoAndAuthTest do
  use ExUnit.Case, async: false

  import Plug.Conn
  import Plug.Test

  alias Elixir.Plug.CSRFProtection
  alias PhoenixWebTransport.{ConnectInfo, Frame, Plug, SessionEngine, Token}

  @secret String.duplicate("s", 64)

  defmodule SecretEndpoint do
    def config(:secret_key_base), do: String.duplicate("s", 64)
    def config(:check_origin), do: false
    def config(:code_reloader), do: false
    def config(_), do: nil
  end

  defmodule AuthSocket do
    @behaviour Phoenix.Socket.Transport

    def child_spec(_opts), do: :ignore

    def connect(config) do
      if test_pid = Application.get_env(:phoenix_wtransport, :auth_test_pid) do
        send(test_pid, {:auth_connect, config})
      end

      case config.connect_info[:auth_token] do
        "reject-me" -> :error
        _ -> {:ok, %{config: config}}
      end
    end

    def init(state), do: {:ok, state}

    def handle_in({payload, opcode: opcode}, state) do
      {:reply, :ok, {opcode, payload}, state}
    end

    def handle_info(_msg, state), do: {:ok, state}
    def terminate(_reason, _state), do: :ok
  end

  describe "ConnectInfo" do
    test "extracts full Phoenix.Socket.Transport connect_info fields" do
      req = %{
        path: "/live/webtransport?vsn=2.0.0",
        headers: [
          {":authority", "[::1]:4433"},
          {"user-agent", "TestBrowser/1.0"},
          {"x-forwarded-for", "203.0.113.5"},
          {"X-Custom", "v1"},
          {"traceparent", "00-abc-def-01"},
          {"tracestate", "rojo=1"},
          {"sec-websocket-protocol", "phoenix"}
        ],
        peer_data: %{address: {127, 0, 0, 1}, port: 51_234, ssl_cert: nil}
      }

      socket_opts = [
        auth_token: true,
        connect_info: [
          :peer_data,
          :uri,
          :user_agent,
          :x_headers,
          :trace_context_headers,
          {:session, []},
          {:tenant, "acme"}
        ]
      ]

      info = ConnectInfo.build(req, socket_opts, "decoded-jwt")

      assert info.peer_data == %{address: {127, 0, 0, 1}, port: 51_234, ssl_cert: nil}
      assert info.uri.scheme == "https"
      assert info.uri.host == "::1"
      assert info.uri.port == 4433
      assert info.uri.path == "/live/webtransport"
      assert info.uri.query == "vsn=2.0.0"
      assert info.user_agent == "TestBrowser/1.0"
      assert info.x_headers == [{"x-forwarded-for", "203.0.113.5"}, {"x-custom", "v1"}]

      assert info.trace_context_headers == [
               {"traceparent", "00-abc-def-01"},
               {"tracestate", "rojo=1"}
             ]

      assert info.auth_token == "decoded-jwt"
      assert info.session == %{}
      assert info.tenant == "acme"
    end

    test "decodes standard and url-safe base64url.bearer.phx tokens safely" do
      raw = "user:123?role=admin+mod/+"
      std = "base64url.bearer.phx." <> Base.encode64(raw)
      url = "base64url.bearer.phx." <> Base.url_encode64(raw, padding: false)

      assert {:ok, ^raw} =
               ConnectInfo.extract_header_auth_token([{"wt-protocol", "phoenix, #{std}"}])

      assert {:ok, ^raw} = ConnectInfo.decode_auth_token(url)
      assert :error == ConnectInfo.decode_auth_token("base64url.bearer.phx.!!!bad!!!")
    end
  end

  describe "Token and Plug" do
    test "signs and verifies short-lived session bridge tokens" do
      token = Token.sign(@secret, %{"user_id" => 7, "live_socket_id" => "users_socket:7"})

      assert {:ok, %{"user_id" => 7, "live_socket_id" => "users_socket:7"}} =
               Token.verify(@secret, token)

      assert {:error, :missing} = Token.verify(@secret, nil)
      assert {:error, :missing} = Token.verify(@secret, "")
      assert {:error, :invalid} = Token.verify(@secret, "tampered.token")
      assert {:error, :expired} = Token.verify(@secret, token, max_age: -1)
    end

    test "Plug adds Alt-Svc header and mints token on POST /_wt/token" do
      plug_opts =
        Plug.init(
          alt_svc: 4433,
          require_auth: true,
          claims: fn conn ->
            case get_session_fallback(conn, "user_id") do
              nil -> {:error, :unauthorized}
              uid -> {:ok, %{"user_id" => uid}}
            end
          end
        )

      {raw_csrf, masked_csrf} = generate_csrf_pair()

      authed_conn =
        :post
        |> conn("/_wt/token")
        |> put_req_header("origin", "http://www.example.com")
        |> put_req_header("sec-fetch-site", "same-origin")
        |> put_req_header("x-csrf-token", masked_csrf)
        |> put_private(:phoenix_endpoint, SecretEndpoint)
        |> put_private(:plug_session, %{"user_id" => 99, "_csrf_token" => raw_csrf})
        |> Plug.call(plug_opts)

      assert authed_conn.halted
      assert authed_conn.status == 200
      assert get_resp_header(authed_conn, "alt-svc") == [~s(h3=":4433"; ma=86400)]
      assert get_resp_header(authed_conn, "cache-control") == ["no-store"]

      %{"token" => minted, "expires_in" => 60} = Jason.decode!(authed_conn.resp_body)
      assert {:ok, %{"user_id" => 99}} = Token.verify(@secret, minted)

      unauthed_conn =
        :post
        |> conn("/_wt/token")
        |> put_req_header("origin", "http://www.example.com")
        |> put_req_header("x-csrf-token", masked_csrf)
        |> put_private(:phoenix_endpoint, SecretEndpoint)
        |> put_private(:plug_session, %{"_csrf_token" => raw_csrf})
        |> Plug.call(plug_opts)

      assert unauthed_conn.halted
      assert unauthed_conn.status == 401

      wrong_method_conn =
        :get
        |> conn("/_wt/token")
        |> Plug.call(plug_opts)

      assert wrong_method_conn.halted
      assert wrong_method_conn.status == 405

      passthrough_conn = :get |> conn("/") |> Plug.call(plug_opts)
      refute passthrough_conn.halted
      assert get_resp_header(passthrough_conn, "alt-svc") == [~s(h3=":4433"; ma=86400)]
    end

    test "Plug rejects cross-site, mismatched origin, missing origin, and invalid CSRF with 403" do
      plug_opts = Plug.init(alt_svc: false)
      {raw_csrf, masked_csrf} = generate_csrf_pair()

      # 1. Cross-site Sec-Fetch-Site rejected even with valid CSRF
      cross_site =
        :post
        |> conn("/_wt/token")
        |> put_req_header("origin", "http://www.example.com")
        |> put_req_header("sec-fetch-site", "cross-site")
        |> put_req_header("x-csrf-token", masked_csrf)
        |> put_private(:phoenix_endpoint, SecretEndpoint)
        |> put_private(:plug_session, %{"_csrf_token" => raw_csrf})
        |> Plug.call(plug_opts)

      assert cross_site.halted
      assert cross_site.status == 403
      assert get_resp_header(cross_site, "cache-control") == ["no-store"]

      # 2. Mismatched Origin rejected
      bad_origin =
        :post
        |> conn("/_wt/token")
        |> put_req_header("origin", "https://evil.example.test")
        |> put_req_header("x-csrf-token", masked_csrf)
        |> put_private(:phoenix_endpoint, SecretEndpoint)
        |> put_private(:plug_session, %{"_csrf_token" => raw_csrf})
        |> Plug.call(plug_opts)

      assert bad_origin.halted
      assert bad_origin.status == 403

      # 3. Missing both Origin and Sec-Fetch-Site rejected
      missing_origin =
        :post
        |> conn("/_wt/token")
        |> put_req_header("x-csrf-token", masked_csrf)
        |> put_private(:phoenix_endpoint, SecretEndpoint)
        |> put_private(:plug_session, %{"_csrf_token" => raw_csrf})
        |> Plug.call(plug_opts)

      assert missing_origin.halted
      assert missing_origin.status == 403

      # 4. Missing or invalid CSRF token rejected
      missing_csrf =
        :post
        |> conn("/_wt/token")
        |> put_req_header("origin", "http://www.example.com")
        |> put_private(:phoenix_endpoint, SecretEndpoint)
        |> put_private(:plug_session, %{"_csrf_token" => raw_csrf})
        |> Plug.call(plug_opts)

      assert missing_csrf.halted
      assert missing_csrf.status == 403

      # 5. Explicit opt-out allows non-browser callers
      opt_out = Plug.init(alt_svc: false, check_origin: false, verify_csrf: false)

      allowed =
        :post
        |> conn("/_wt/token")
        |> put_private(:phoenix_endpoint, SecretEndpoint)
        |> put_private(:plug_session, %{"user_id" => 12})
        |> Plug.call(opt_out)

      assert allowed.halted
      assert allowed.status == 200
    end

    test "Plug fetches lazy Plug.Session before reading CSRF and claims" do
      plug_opts = Plug.init(alt_svc: false, require_auth: true)
      {raw_csrf, masked_csrf} = generate_csrf_pair()

      conn_with_lazy_session =
        :post
        |> conn("/_wt/token")
        |> put_req_header("origin", "http://www.example.com")
        |> put_req_header("x-csrf-token", masked_csrf)
        |> put_private(:phoenix_endpoint, SecretEndpoint)
        |> put_private(:plug_session_fetch, fn c ->
          put_private(c, :plug_session, %{"user_id" => 55, "_csrf_token" => raw_csrf})
        end)
        |> Plug.call(plug_opts)

      assert conn_with_lazy_session.halted
      assert conn_with_lazy_session.status == 200
      %{"token" => minted} = Jason.decode!(conn_with_lazy_session.resp_body)
      assert {:ok, %{"user_id" => 55}} = Token.verify(@secret, minted)
    end
  end

  describe "SessionEngine pre-join auth frame" do
    test "defers socket.connect until :auth frame and closes 1008 when rejected or missing" do
      Application.put_env(:phoenix_wtransport, :auth_test_pid, self())
      on_exit(fn -> Application.delete_env(:phoenix_wtransport, :auth_test_pid) end)

      engine =
        SessionEngine.new(
          endpoint: SecretEndpoint,
          socket: AuthSocket,
          path: "/live",
          auth_token: :required,
          check_origin: false
        )

      {:ok, connected} =
        SessionEngine.connect(engine, %{
          path: "/live?wt_auth=1",
          headers: [{":protocol", "webtransport"}]
        })

      assert SessionEngine.awaiting_auth?(connected)
      {:ok, initialized} = SessionEngine.init_socket(connected)
      assert SessionEngine.awaiting_auth?(initialized)
      refute_received {:auth_connect, _}

      # Valid :auth frame followed by a text frame connects and dispatches in order
      stream = SessionEngine.open_stream(initialized, 0)

      payload =
        IO.iodata_to_binary([
          Frame.encode(:auth, "base64url.bearer.phx." <> Base.encode64("valid-token")),
          Frame.encode(:text, "ping")
        ])

      {authed_engine, actions} = SessionEngine.handle_in(stream, 0, payload)

      refute SessionEngine.awaiting_auth?(authed_engine)
      assert_received {:auth_connect, %{connect_info: %{auth_token: "valid-token"}}}
      assert actions == [{:push, 0, {:text, "ping"}}]

      # Sending data before :auth under auth_token: :required closes with 1008
      {closed_missing, actions_missing} =
        stream |> SessionEngine.handle_in(0, IO.iodata_to_binary(Frame.encode(:text, "early")))

      assert closed_missing.closing
      assert actions_missing == [{:close_session, 1008, "auth token required"}]

      # Rejected token in socket.connect closes with 1008
      {closed_bad, actions_bad} =
        stream
        |> SessionEngine.handle_in(
          0,
          IO.iodata_to_binary(
            Frame.encode(:auth, "base64url.bearer.phx." <> Base.encode64("reject-me"))
          )
        )

      assert closed_bad.closing
      assert actions_bad == [{:close_session, 1008, "authentication failed"}]
    end
  end

  defp get_session_fallback(conn, key) do
    conn.private |> Map.get(:plug_session, %{}) |> Map.get(key)
  end

  defp generate_csrf_pair do
    CSRFProtection.delete_csrf_token()
    masked = CSRFProtection.get_csrf_token()
    raw = CSRFProtection.dump_state()
    CSRFProtection.delete_csrf_token()
    {raw, masked}
  end
end
