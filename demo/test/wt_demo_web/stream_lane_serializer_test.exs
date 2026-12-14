defmodule WtDemoWeb.StreamLaneSerializerTest do
  use ExUnit.Case, async: true

  import Phoenix.Component
  import Phoenix.LiveView, only: [stream: 3, stream: 4, stream_insert: 3, stream_delete: 3]

  alias Phoenix.LiveView.{Diff, Lifecycle, Socket, Utils}
  alias Phoenix.Socket.Message
  alias PhoenixWebTransport.{Lanes, LaneSerializer}

  defp new_socket(assigns) do
    %Socket{
      endpoint: WtDemoWeb.Endpoint,
      id: "phx-stream-test",
      view: __MODULE__,
      private: %{lifecycle: %Lifecycle{}, live_temp: %{}}
    }
    |> Map.put(:assigns, Map.merge(%{__changed__: %{}, flash: %{}}, assigns))
  end

  defp render_template(assigns) do
    ~H"""
    <WtDemoWeb.Layouts.app flash={@flash}>
      <div id="pulse">{@seq}</div>
      <table>
        <tbody id="rows" phx-update="stream">
          <tr :for={{id, row} <- @streams.rows} id={id}>
            <td>{row.label}</td>
          </tr>
        </tbody>
      </table>
      <ul id="alerts" phx-update="stream">
        <li :for={{id, alert} <- @streams.alerts} id={id}>{alert.msg}</li>
      </ul>
    </WtDemoWeb.Layouts.app>
    """
  end

  defp render_step(socket, fingerprints, components) do
    rendered = render_template(socket.assigns)
    {diff, fingerprints, components} = Diff.render(socket, rendered, fingerprints, components)

    diff =
      case Utils.get_push_events(socket) do
        [] -> diff
        events -> Map.put(diff, :e, events)
      end

    pruned_socket =
      socket
      |> Lifecycle.after_render()
      |> Utils.clear_changed()

    {diff, pruned_socket, fingerprints, components}
  end

  defp encode_diff(diff) do
    msg = %Message{
      topic: "lv:phx-stream-test",
      event: "diff",
      payload: diff,
      join_ref: "1",
      ref: nil
    }

    LaneSerializer.encode!(msg)
  end

  # Mirrors `Rendered.mutableMerge` / `doMutableMerge` / `mergeKeyed` on decoded
  # JSON maps so we can prove split frames converge identically to the unsplit
  # WebSocket diff regardless of stream arrival order.
  defp merge_diff(target, source) when is_map(target) and is_map(source) do
    if Map.has_key?(source, "s") do
      source
    else
      do_mutable_merge(target, source)
    end
  end

  defp do_mutable_merge(target, %{"k" => src_k} = source) when is_map(src_k) do
    target_k = Map.get(target, "k", %{})

    merged_k =
      Enum.reduce(src_k, target_k, fn
        {k, _v}, acc when k in ["kc", "km"] ->
          acc

        {idx, entry}, acc when is_map(entry) ->
          prev = Map.get(acc, idx, %{})
          Map.put(acc, idx, do_mutable_merge(prev, entry))

        {idx, val}, acc ->
          Map.put(acc, idx, val)
      end)

    src_kc = Map.fetch!(src_k, "kc")

    pruned_k =
      merged_k
      |> Enum.reject(fn {k, _} ->
        case Integer.parse(k) do
          {i, ""} -> i >= src_kc
          _ -> false
        end
      end)
      |> Map.new()
      |> Map.put("kc", src_kc)

    target
    |> Map.put("k", pruned_k)
    |> maybe_copy(source, "stream")
    |> maybe_copy(source, "p")
  end

  defp do_mutable_merge(target, source) do
    Enum.reduce(source, target, fn {key, val}, acc ->
      target_val = Map.get(acc, key)

      if is_map(val) and not Map.has_key?(val, "s") and is_map(target_val) do
        Map.put(acc, key, do_mutable_merge(target_val, val))
      else
        Map.put(acc, key, val)
      end
    end)
  end

  defp maybe_copy(target, source, key) do
    case Map.fetch(source, key) do
      {:ok, val} -> Map.put(target, key, val)
      :error -> target
    end
  end

  test "real Phoenix.LiveView.Diff stream/3 diffs split cleanly and merge identically in any order" do
    socket =
      new_socket(%{seq: 0})
      |> stream(:rows, [%{id: 1, label: "init-1"}])
      |> stream(:alerts, [%{id: 1, msg: "hello"}])

    # 1) Initial mount carries statics (:s) -> MUST stay on control lane 0 as plain V2 JSON.
    {mount_diff, socket, fingerprints, components} =
      render_step(socket, Diff.new_fingerprints(), Diff.new_components())

    assert {:socket_push, :text, mount_iodata} = encode_diff(mount_diff)
    [_, _, _, "diff", mount_tree] = Jason.decode!(IO.iodata_to_binary(mount_iodata))

    # 2) Subsequent update touches root `@seq` AND both `@streams.rows` and `@streams.alerts`.
    socket =
      socket
      |> assign(:seq, 42)
      |> stream_insert(:rows, %{id: 2, label: "row-2"})
      |> stream_delete(:alerts, %{id: 1, msg: "hello"})

    {update_diff, socket, fingerprints, components} =
      render_step(socket, fingerprints, components)

    {:socket_push, :binary, split_iodata} = encode_diff(update_diff)
    assert <<"L", 3::16, _::binary>> = IO.iodata_to_binary(split_iodata)

    frames = Lanes.frames_for_push({:binary, split_iodata})
    assert length(frames) == 3

    decoded_frames =
      Enum.map(frames, fn {lane, {:text, json}} ->
        [_, _, _, "diff", diff_map] = Jason.decode!(json)
        {lane, diff_map}
      end)

    lanes = Enum.map(decoded_frames, &elem(&1, 0))
    assert 0 in lanes
    assert Enum.count(lanes, &(&1 >= 0x4000_0000 and &1 <= 0x7FFF_FFFF)) == 2

    # Unsplit baseline merge (what WebSocket does)
    unsplit_json = Jason.encode!(update_diff) |> Jason.decode!()
    expected_tree = merge_diff(mount_tree, unsplit_json)

    # Split merge in forward order [control, stream1, stream2]
    merged_forward =
      Enum.reduce(decoded_frames, mount_tree, fn {_lane, partial}, tree ->
        merge_diff(tree, partial)
      end)

    # Split merge in reverse order [stream2, stream1, control]
    merged_reverse =
      decoded_frames
      |> Enum.reverse()
      |> Enum.reduce(mount_tree, fn {_lane, partial}, tree ->
        merge_diff(tree, partial)
      end)

    assert merged_forward == expected_tree
    assert merged_reverse == expected_tree

    # 3) Pure stream reset + push_event triggers causal barrier "B" on lane 0,
    #    and reuses the exact same deterministic stream lane id for :rows.
    socket =
      socket
      |> stream(:rows, [%{id: 10, label: "reset-10"}], reset: true)
      |> Phoenix.LiveView.push_event("rows_reset", %{count: 1})

    {reset_diff, _socket, _fingerprints, _components} =
      render_step(socket, fingerprints, components)

    {:socket_push, :binary, barrier_iodata} = encode_diff(reset_diff)
    assert <<"B", 2::16, _::binary>> = IO.iodata_to_binary(barrier_iodata)

    [{rows_lane_2, {:text, _}}, {:barrier, 0, {:text, ctrl_json}, [rows_lane_2]}] =
      Lanes.frames_for_push({:binary, barrier_iodata})

    assert rows_lane_2 in lanes

    assert [_, _, _, "diff", %{"e" => [["rows_reset", %{"count" => 1}]]}] =
             Jason.decode!(ctrl_json)
  end
end
