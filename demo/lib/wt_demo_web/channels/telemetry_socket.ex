defmodule WtDemoWeb.TelemetrySocket do
  @moduledoc """
  Secondary Phoenix.Socket mounted at `/socket` alongside LiveView's `/live`
  to demonstrate multi-socket routing and `PhoenixWebTransport.Token` auth
  bridging over a single WebTransport UDP listener.
  """

  use Phoenix.Socket

  channel "telemetry:*", WtDemoWeb.TelemetryChannel

  @impl true
  def connect(_params, socket, connect_info) do
    token = Map.get(connect_info, :auth_token)

    verified_claims =
      case PhoenixWebTransport.Token.verify(WtDemoWeb.Endpoint, token) do
        {:ok, claims} -> claims
        _ -> nil
      end

    socket =
      socket
      |> assign(:auth_token_present, token != nil)
      |> assign(:verified_claims, verified_claims)

    {:ok, socket}
  end

  @impl true
  def id(_socket), do: nil
end
