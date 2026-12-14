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
    _ = :sys.get_state(view.pid)
    html = render(view)
    assert html =~ ~r/data-seq="[1-9]/
    assert html =~ ~r/data-tick="[1-9]/
  end

  test "stream mode renders Phoenix 1.8 stream/3 rows without LiveComponents", %{conn: conn} do
    {:ok, view, html} =
      live(conn, "/demo?transport=wt&mode=stream&rows=4&heavy_ms=100&pulse_ms=50")

    assert html =~ "WebTransport · dedicated QUIC lane per stream/3"
    assert has_element?(view, "#pulse[phx-hook=LatencyMeter]")
    assert has_element?(view, "#heavy-stream-rows[phx-update=stream][phx-hook=HeavyMeter]")
    assert has_element?(view, "#rows-1")
    assert has_element?(view, "#rows-4")

    send(view.pid, :pulse)
    send(view.pid, :heavy)
    updated_html = render(view)
    assert updated_html =~ ~r/data-seq="[1-9]/
    assert has_element?(view, "#rows-1")
  end

  test "compare page embeds one frame per transport", %{conn: conn} do
    {:ok, _view, html} = live(conn, "/?rows=100")
    assert html =~ "/demo?transport=ws&amp;"
    assert html =~ "/demo?transport=wt&amp;"
  end

  test "mints short-lived WebTransport session token via POST /_wt/token", %{conn: conn} do
    # Missing Origin / Sec-Fetch-Site is rejected by default same-origin protection.
    assert json_response(post(conn, "/_wt/token"), 403) == %{"error" => "forbidden"}

    conn =
      conn
      |> put_req_header("origin", "http://www.example.com")
      |> put_req_header("sec-fetch-site", "same-origin")
      |> post("/_wt/token")

    assert %{"token" => token, "expires_in" => 60} = json_response(conn, 200)
    assert {:ok, %{}} = PhoenixWebTransport.Token.verify(WtDemoWeb.Endpoint, token)
  end
end
