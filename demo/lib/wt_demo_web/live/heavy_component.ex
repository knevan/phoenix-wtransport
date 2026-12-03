defmodule WtDemoWeb.HeavyComponent do
  @moduledoc """
  A table whose every cell changes on every tick, so each update produces a
  diff proportional to `rows * 8` short tokens.
  """

  use WtDemoWeb, :live_component

  @cols 8

  @impl true
  def update(assigns, socket) do
    pad = Map.get(assigns, :pad, 0)

    rows =
      for i <- 1..assigns.rows,
          do: {i, for(c <- 1..@cols, do: token(assigns.tick, i, c, pad))}

    {:ok, socket |> assign(assigns) |> assign(rows: rows)}
  end

  @impl true
  def render(assigns) do
    ~H"""
    <div
      id={@id}
      phx-hook="HeavyMeter"
      data-tick={@tick}
      data-sent-at={@sent_at}
      class="text-xs font-mono"
    >
      <div class="flex items-baseline gap-3 mb-2">
        <span class="text-base font-semibold">heavy</span>
        <span class="opacity-70">tick {@tick} · {length(@rows)} rows</span>
      </div>

      <div class="max-h-64 overflow-auto border border-base-300 rounded">
        <table class="table table-xs">
          <tbody>
            <tr :for={{i, cells} <- @rows}>
              <td class="opacity-50">{i}</td>

              <td :for={cell <- cells}>{cell}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>
    """
  end

  # `pad` bytes of filler per cell turn the diff into a large-payload test
  # (base64 images, big JSON) without changing the row count.
  defp token(tick, i, c, 0), do: :erlang.phash2({tick, i, c}) |> Integer.to_string(36)
  defp token(tick, i, c, pad), do: token(tick, i, c, 0) <> String.duplicate("x", pad)
end
