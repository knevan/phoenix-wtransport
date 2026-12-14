defmodule WtDemoWeb.DemoLive do
  @moduledoc """
  One LiveView, two components, one transport.

  `HeavyComponent` re-renders a large table on every heavy tick, producing a
  diff of hundreds of kilobytes. `PulseComponent` updates a tiny counter on
  every pulse tick and stamps it with the server clock. A client hook measures
  how long each pulse took to reach the DOM.

  Over WebSocket both diffs share one ordered TCP stream, so a pulse queued
  behind a heavy diff waits for the whole heavy diff to arrive. Over
  WebTransport each component has its own QUIC stream and the pulse is
  delivered as soon as its packet lands.

  Query parameters: `transport` (`ws` or `wt`), `rows`, `heavy_ms`, `pulse_ms`.
  """

  use WtDemoWeb, :live_view

  alias WtDemoWeb.{HeavyComponent, PulseComponent}

  @defaults %{transport: "ws", mode: "components", rows: 3000, heavy_ms: 400, pulse_ms: 100}
  @max_rows 20_000
  @cols 8

  @impl true
  def mount(params, _session, socket) do
    settings = settings(params)
    sent_at = now()

    socket =
      socket
      |> assign(settings)
      |> assign(
        page_title: "Demo (#{settings.transport} · #{settings.mode})",
        tick: 0,
        seq: 0,
        pulse_sent_at: sent_at,
        running: false
      )
      |> maybe_init_stream(settings, sent_at)

    {:ok, socket}
  end

  @impl true
  def handle_params(params, _uri, socket) do
    settings = settings(params)
    socket = assign(socket, settings)

    if connected?(socket) and not socket.assigns.running do
      Process.send_after(self(), :heavy, settings.heavy_ms)
      Process.send_after(self(), :pulse, settings.pulse_ms)
      {:noreply, assign(socket, running: true)}
    else
      {:noreply, socket}
    end
  end

  @impl true
  def handle_info(:heavy, %{assigns: %{mode: "stream"}} = socket) do
    Process.send_after(self(), :heavy, socket.assigns.heavy_ms)
    tick = socket.assigns.tick + 1
    rows = build_stream_rows(tick, socket.assigns.rows, socket.assigns.pad, now())

    # Pure stream/3 update without touching root assigns so LaneSerializer routes
    # the heavy table onto its own bulk QUIC stream, leaving control lane 0 clear
    # for root pulse updates.
    {:noreply, stream(socket, :rows, rows, reset: true)}
  end

  def handle_info(:heavy, socket) do
    Process.send_after(self(), :heavy, socket.assigns.heavy_ms)
    tick = socket.assigns.tick + 1

    send_update(HeavyComponent,
      id: "heavy",
      tick: tick,
      rows: socket.assigns.rows,
      sent_at: now(),
      pad: socket.assigns.pad
    )

    {:noreply, assign(socket, tick: tick)}
  end

  def handle_info(:pulse, %{assigns: %{mode: "stream"}} = socket) do
    Process.send_after(self(), :pulse, socket.assigns.pulse_ms)
    seq = socket.assigns.seq + 1
    {:noreply, assign(socket, seq: seq, pulse_sent_at: now())}
  end

  def handle_info(:pulse, socket) do
    Process.send_after(self(), :pulse, socket.assigns.pulse_ms)
    seq = socket.assigns.seq + 1
    send_update(PulseComponent, id: "pulse", seq: seq, sent_at: now())
    {:noreply, assign(socket, seq: seq)}
  end

  @impl true
  def render(assigns) do
    ~H"""
    <Layouts.app flash={@flash}>
      <div class="p-4 space-y-4" data-transport={@transport} data-mode={@mode}>
        <header class="flex items-baseline justify-between gap-4">
          <h1 class="text-xl font-semibold">
            {transport_name(@transport, @mode)}
          </h1>

          <p class="text-sm opacity-70">
            {@rows} rows every {@heavy_ms} ms · pulse every {@pulse_ms} ms
          </p>
        </header>

        <div
          id="stats"
          phx-hook="StatsPanel"
          phx-update="ignore"
          class="font-mono text-sm grid grid-cols-2 gap-x-6 gap-y-1"
        >
          <span class="opacity-60">pulse latency, lower is better (last / p50 / p95 / max)</span>
          <span data-stat="pulse">–</span>
          <span class="opacity-60">heavy table latency (last / p50 / max)</span>
          <span data-stat="heavy">–</span> <span class="opacity-60">pulses received</span>
          <span data-stat="pulses">0</span> <span class="opacity-60">bytes received</span>
          <span data-stat="bytes">0</span>
          <span class="opacity-60">streams (lane: frames / bytes)</span>
          <span data-stat="lanes">–</span>
          <span class="opacity-60">active mode / fallback</span>
          <span data-stat="mode">–</span>
          <span class="opacity-60">multi-socket / datagrams</span>
          <span data-stat="aux">–</span>
        </div>
        <img :if={@hold_ms > 0} src={"/hold?ms=#{@hold_ms}"} alt="" width="1" height="1" />
        <%= if @mode == "stream" do %>
          <div
            id="pulse"
            phx-hook="LatencyMeter"
            data-seq={@seq}
            data-sent-at={@pulse_sent_at}
            class="flex items-baseline gap-3"
          >
            <span class="text-base font-semibold">pulse</span>
            <span class="font-mono text-2xl tabular-nums">{@seq}</span>
          </div>

          <div id="heavy" class="text-xs font-mono">
            <div class="flex items-baseline gap-3 mb-2">
              <span class="text-base font-semibold">heavy (stream/3)</span>
              <span class="opacity-70">{@rows} streamed rows · zero LiveComponents</span>
            </div>

            <div class="max-h-64 overflow-auto border border-base-300 rounded">
              <table class="table table-xs">
                <tbody id="heavy-stream-rows" phx-update="stream" phx-hook="HeavyMeter">
                  <tr :for={{id, row} <- @streams.rows} id={id} data-sent-at={row.sent_at}>
                    <td class="opacity-50">{row.id}</td>
                    <td :for={cell <- row.cells}>{cell}</td>
                  </tr>
                </tbody>
              </table>
            </div>
          </div>
        <% else %>
          <.live_component module={PulseComponent} id="pulse" seq={0} sent_at={now()} />
          <.live_component
            module={HeavyComponent}
            id="heavy"
            tick={0}
            rows={@rows}
            pad={@pad}
            sent_at={now()}
          />
        <% end %>
      </div>
    </Layouts.app>
    """
  end

  defp maybe_init_stream(socket, %{mode: "stream", rows: rows, pad: pad}, sent_at) do
    stream(socket, :rows, build_stream_rows(0, rows, pad, sent_at))
  end

  defp maybe_init_stream(socket, _settings, _sent_at), do: socket

  defp build_stream_rows(tick, count, pad, sent_at) do
    for i <- 1..count do
      %{
        id: i,
        sent_at: sent_at,
        cells: for(c <- 1..@cols, do: stream_token(tick, i, c, pad))
      }
    end
  end

  defp stream_token(tick, i, c, 0), do: :erlang.phash2({tick, i, c}) |> Integer.to_string(36)

  defp stream_token(tick, i, c, pad),
    do: stream_token(tick, i, c, 0) <> String.duplicate("x", pad)

  defp settings(params) do
    %{
      transport: if(params["transport"] == "wt", do: "wt", else: "ws"),
      mode: if(params["mode"] == "stream", do: "stream", else: "components"),
      rows: int(params["rows"], @defaults.rows) |> min(@max_rows) |> max(1),
      heavy_ms: int(params["heavy_ms"], @defaults.heavy_ms) |> max(50),
      pulse_ms: int(params["pulse_ms"], @defaults.pulse_ms) |> max(20),
      hold_ms: int(params["hold"], 0),
      # bytes of filler per table cell; rows=20000&pad=250 is a ~40 MB diff
      pad: int(params["pad"], 0) |> min(4_096) |> max(0)
    }
  end

  defp int(nil, default), do: default

  defp int(value, default) do
    case Integer.parse(value) do
      {n, ""} -> n
      _ -> default
    end
  end

  defp now, do: System.system_time(:millisecond)

  defp transport_name("wt", "stream"), do: "WebTransport · dedicated QUIC lane per stream/3"
  defp transport_name("wt", _), do: "WebTransport · one QUIC stream per component"
  defp transport_name(_, "stream"), do: "WebSocket · one TCP stream (stream/3)"
  defp transport_name(_, _), do: "WebSocket · one TCP stream"
end
