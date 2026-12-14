defmodule PhoenixWebTransport.RouterTest do
  use ExUnit.Case, async: true

  alias PhoenixWebTransport.{LaneSerializer, Router}
  alias PhoenixWebTransport.LaneSerializer.ComponentsOnly

  defmodule FakeEndpoint do
    def __sockets__ do
      [
        {"/phoenix/live_reload/socket", Phoenix.LiveReloader.Socket, [websocket: true]},
        {"/live", LiveSocketMod,
         [
           websocket: [
             check_origin: ["https://live.example.com"],
             connect_info: [:user_agent]
           ],
           longpoll: false
         ]},
        {"/tenant/:org/socket", TenantSocketMod,
         [
           auth_token: true,
           websocket: [connect_info: [:x_headers]],
           webtransport: [max_lanes: 8, subpath: "/wt"]
         ]},
        {"/disabled", DisabledSocketMod, [webtransport: false]},
        {"/files/*rest", GlobSocketMod, []}
      ]
    end

    def config(:code_reloader), do: false
    def config(_), do: nil
  end

  test "introspects Endpoint.__sockets__/0 and skips live reloader and webtransport: false" do
    routes = Router.compile(endpoint: FakeEndpoint)
    sockets = Enum.map(routes, & &1.socket)

    assert LiveSocketMod in sockets
    assert TenantSocketMod in sockets
    assert GlobSocketMod in sockets
    refute DisabledSocketMod in sockets
    refute Phoenix.LiveReloader.Socket in sockets
  end

  test "matches exact, param, and glob paths in specificity order" do
    routes = Router.compile(endpoint: FakeEndpoint)

    assert {:ok, %{socket: LiveSocketMod} = live_route, %{}} =
             Router.match(routes, "/live/webtransport?vsn=2.0.0")

    assert {:ok, %{socket: LiveSocketMod}, %{}} = Router.match(routes, "/live")

    assert live_route.socket_opts[:check_origin] == ["https://live.example.com"]
    assert live_route.socket_opts[:connect_info] == [:user_agent]
    assert live_route.socket_opts[:serializer] == [{LaneSerializer, "~> 2.0.0"}]

    assert {:ok, %{socket: TenantSocketMod} = tenant_route, %{"org" => "acme"}} =
             Router.match(routes, "/tenant/acme/socket/wt")

    assert tenant_route.max_lanes == 8
    assert tenant_route.socket_opts[:auth_token] == true
    assert tenant_route.socket_opts[:connect_info] == [:x_headers]

    assert {:ok, %{socket: GlobSocketMod}, %{"rest" => ["a", "b"]}} =
             Router.match(routes, "/files/a/b/webtransport")

    assert :error == Router.match(routes, "/unknown")
  end

  test "supports explicit :sockets overrides while inheriting endpoint metadata" do
    routes =
      Router.compile(
        endpoint: FakeEndpoint,
        sockets: [
          LiveSocketMod,
          {"/custom/:id", CustomSocketMod, [check_origin: false, max_lanes: 4]}
        ]
      )

    assert {:ok, %{socket: LiveSocketMod}, %{}} = Router.match(routes, "/live")

    assert {:ok, %{socket: CustomSocketMod, max_lanes: 4} = route, %{"id" => "99"}} =
             Router.match(routes, "/custom/99/webtransport")

    assert route.socket_opts[:check_origin] == false
  end

  test "invokes configured dev code_reloader callback" do
    parent = self()

    assert :ok ==
             Router.maybe_code_reload(FakeEndpoint,
               code_reloader: fn endpoint -> send(parent, {:reloaded, endpoint}) end
             )

    assert_received {:reloaded, FakeEndpoint}
    assert :ok == Router.maybe_code_reload(FakeEndpoint, code_reloader: false)
  end

  test "selects ComponentsOnly serializer when split_streams: false is configured" do
    routes =
      Router.compile(
        endpoint: FakeEndpoint,
        sockets: [
          {"/live", LiveSocketMod, [split_streams: false]},
          {"/tenant/:org/socket", TenantSocketMod, []}
        ]
      )

    assert {:ok, live_route, %{}} = Router.match(routes, "/live")
    assert live_route.socket_opts[:serializer] == [{ComponentsOnly, "~> 2.0.0"}]

    assert {:ok, tenant_route, %{"org" => "acme"}} =
             Router.match(routes, "/tenant/acme/socket/wt")

    assert tenant_route.socket_opts[:serializer] == [{LaneSerializer, "~> 2.0.0"}]

    base_disabled = Router.compile(endpoint: FakeEndpoint, split_streams: false)
    assert {:ok, route, %{}} = Router.match(base_disabled, "/live")
    assert route.socket_opts[:serializer] == [{ComponentsOnly, "~> 2.0.0"}]
  end
end
