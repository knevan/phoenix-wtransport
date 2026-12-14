defmodule WtDemoWeb.TelemetryChannel do
  @moduledoc false

  use Phoenix.Channel

  @impl true
  def join("telemetry:lobby", _payload, socket) do
    if PhoenixWebTransport.enabled?() do
      Process.send_after(self(), :emit_dgram_tick, 1_000)
    end

    reply = %{
      auth_token_present: socket.assigns[:auth_token_present] == true,
      token_verified: socket.assigns[:verified_claims] != nil
    }

    {:ok, reply, socket}
  end

  @impl true
  def handle_info(:emit_dgram_tick, socket) do
    Process.send_after(self(), :emit_dgram_tick, 1_000)

    PhoenixWebTransport.push_datagram(
      socket,
      "dgram_tick",
      %{"ts" => System.system_time(:millisecond)},
      fallback: false
    )

    {:noreply, socket}
  end

  @impl true
  def handle_in("ping", payload, socket) do
    {:reply, {:ok, payload}, socket}
  end
end
