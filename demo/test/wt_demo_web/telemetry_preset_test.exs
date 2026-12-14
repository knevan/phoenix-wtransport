defmodule WtDemoWeb.TelemetryPresetTest do
  use ExUnit.Case, async: true

  alias PhoenixWebTransport.{LiveView, Token}
  alias PhoenixWebTransport.Telemetry, as: WtTelemetry

  test "PhoenixWebTransport.Telemetry.metrics/0 builds valid Telemetry.Metrics definitions" do
    metrics = WtTelemetry.metrics()
    assert is_list(metrics)
    assert length(metrics) >= 15

    assert Enum.all?(metrics, fn m ->
             match?(%Telemetry.Metrics.Counter{}, m) or
               match?(%Telemetry.Metrics.Summary{}, m) or
               match?(%Telemetry.Metrics.Sum{}, m) or
               match?(%Telemetry.Metrics.LastValue{}, m)
           end)

    names = Enum.map(metrics, & &1.event_name)
    assert [:phoenix_wtransport, :session, :connect] in names
    assert [:phoenix_wtransport, :lane, :send] in names
    assert [:phoenix_wtransport, :listener, :cert_reloaded] in names
    assert [:phoenix_wtransport, :sessions] in names
    assert [:phoenix_wtransport, :memory_budget] in names
  end

  test "PhoenixWebTransport.LiveView.on_mount/4 integrates with real Phoenix.LiveView.Socket" do
    token = Token.sign(WtDemoWeb.Endpoint, %{user_id: 7})

    socket = %Phoenix.LiveView.Socket{
      endpoint: WtDemoWeb.Endpoint,
      id: "phx-on-mount-test",
      transport_pid: self(),
      assigns: %{__changed__: %{}, flash: %{}},
      private: %{connect_params: %{"wt_token" => token}}
    }

    assert {:cont, mounted} = LiveView.on_mount(:verify_token, %{}, %{}, socket)
    assert mounted.assigns.wt_claims == %{user_id: 7}
    assert mounted.assigns.webtransport? == false
  end
end
