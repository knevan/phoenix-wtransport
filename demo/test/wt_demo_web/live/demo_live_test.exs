defmodule WtDemoWeb.DemoLiveTest do
  use WtDemoWeb.ConnCase, async: true

  import Phoenix.LiveViewTest

  test "renders both components and honours the scenario params", %{conn: conn} do
    {:ok, view, html} = live(conn, "/demo?transport=wt&rows=5&heavy_ms=100&pulse_ms=50")

    assert html =~ "WebTransport · one QUIC stream per component"
    assert has_element?(view, "#pulse[phx-hook=LatencyMeter]")
    assert has_element?(view, "#heavy[phx-hook=HeavyMeter]")
    assert render(view) =~ "5 rows"
  end

  test "ticks update the components", %{conn: conn} do
    {:ok, view, _html} = live(conn, "/demo?rows=3&heavy_ms=50&pulse_ms=50")
    send(view.pid, :pulse)
    send(view.pid, :heavy)
    html = render(view)
    assert html =~ ~r/data-seq="[1-9]/
    assert html =~ ~r/data-tick="[1-9]/
  end

  test "compare page embeds one frame per transport", %{conn: conn} do
    {:ok, _view, html} = live(conn, "/?rows=100")
    assert html =~ "/demo?transport=ws&amp;"
    assert html =~ "/demo?transport=wt&amp;"
  end

  test "mints short-lived WebTransport session token via POST /_wt/token", %{conn: conn} do
    conn = post(conn, "/_wt/token")
    assert %{"token" => token, "expires_in" => 60} = json_response(conn, 200)
    assert {:ok, %{}} = PhoenixWebTransport.Token.verify(WtDemoWeb.Endpoint, token)
  end
end
