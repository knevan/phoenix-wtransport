defmodule PhoenixWebTransport.LaneSerializer do
  @moduledoc """
  `Phoenix.Socket.Serializer` that splits a LiveView `diff` push into
  independently deliverable frames — one per updated `LiveComponent` and (by
  default) one per pure Phoenix 1.8 `stream/3` container update.

  Each emitted frame keeps the standard Phoenix V2 JSON payload, so `phoenix.js`
  and `LiveSocket` require zero patches. Only the outer packaging changes: when
  a diff can be split, `encode!/1` emits a binary lane container (`"L"` or
  causal-barrier `"B"`) that the WebTransport session routes onto separate QUIC
  streams.

  ## Configuration

  `PhoenixWebTransport.Supervisor` automatically installs this serializer for
  WebTransport sockets without affecting your normal WebSocket serializer. To
  keep `stream/3` updates on control lane `0` while still splitting
  `LiveComponent` deltas, pass `split_streams: false` to
  `PhoenixWebTransport.Supervisor` or use
  `PhoenixWebTransport.LaneSerializer.ComponentsOnly`.

  ## Which Parts of a Diff Travel Alone

  1. **LiveComponent deltas**: a component diff in `c` carrying no `s` (statics)
     key is a pure delta to a component the client already knows. It travels on
     lane `cid`.
  2. **Pure `stream/3` container updates** (disable via `split_streams: false`):
     a comprehension node carrying `:k`/`"k"` and `:stream`/`"stream"` without
     `:s`/`"s"` (statics) — at the root or nested under plain dynamic slot maps
     without ancestor `:s`, `:p`, `:k`, or `:r` — is wrapped into its minimal
     valid path diff and routed to a deterministic lane id in
     `0x4000_0000..0x7FFF_FFFF` (disjoint from component `cid`s). If the same
     diff also introduces new/revived components (`c` entries with `s`), any
     stream referencing a component `cid` stays on lane `0`.

  Everything else stays on lane `0` (control): root assigns, new or reset
  components, shared-statics components, newly mounted stream containers,
  events, title updates, replies, joins, and heartbeats.
  """

  @behaviour Phoenix.Socket.Serializer

  alias Phoenix.Socket.{Broadcast, Message, Reply}
  alias Phoenix.Socket.V2.JSONSerializer, as: V2

  @control 0
  # Disjoint high 31-bit namespace for `stream/3` containers so deterministic
  # stream lane ids never collide with LiveComponent `cid`s (`1, 2, ...`) and
  # still fit cleanly inside unsigned 32-bit wire headers and `LaneScheduler`.
  @stream_lane_base 0x4000_0000
  @stream_lane_span 0x3FFF_FFFF

  @impl true
  def fastlane!(%Broadcast{} = msg), do: V2.fastlane!(msg)

  @impl true
  def decode!(raw, opts), do: V2.decode!(raw, opts)

  @impl true
  def encode!(msg), do: encode!(msg, [])

  @doc """
  Encodes a socket `Message` or `Reply`, optionally disabling `stream/3` lane
  splitting via `split_streams: false`.
  """
  @spec encode!(Message.t() | Reply.t(), keyword()) :: {:socket_push, :text | :binary, iodata()}
  def encode!(message_or_reply, opts)
  def encode!(%Reply{} = reply, _opts), do: V2.encode!(reply)

  def encode!(%Message{event: "diff", payload: %{} = payload} = msg, opts) when is_list(opts) do
    case split_diff(payload, opts) do
      {_control, []} ->
        V2.encode!(msg)

      {control, lane_payloads} ->
        control_frames =
          if map_size(control) == 0 and is_nil(msg.ref),
            do: [],
            else: [{@control, encode_json([msg.join_ref, msg.ref, msg.topic, "diff", control])}]

        lane_frames =
          for {lane, lane_payload} <- lane_payloads do
            {lane, encode_json([msg.join_ref, nil, msg.topic, "diff", lane_payload])}
          end

        tag = if barrier_needed?(control) and control_frames != [], do: "B", else: "L"
        {:socket_push, :binary, container(tag, control_frames ++ lane_frames)}
    end
  end

  def encode!(%Message{} = msg, _opts), do: V2.encode!(msg)

  @doc """
  Splits a LiveView diff payload into `{control_payload, [{lane_id, diff_payload}]}`.

  ## Options

    * `:split_streams` — when `true` (default), extracts pure `stream/3`
      container updates onto deterministic stream lanes in addition to
      independent `LiveComponent` deltas.

  ## Examples

      {control, lanes} =
        PhoenixWebTransport.LaneSerializer.split_diff(%{
          0 => "root",
          c: %{1 => %{0 => "counter"}, 2 => %{s: ["<div>", "</div>"], 0 => "new"}}
        })
      # control => %{0 => "root", c: %{2 => %{s: ["<div>", "</div>"], 0 => "new"}}}
      # lanes   => [{1, %{c: %{1 => %{0 => "counter"}}}}]
  """
  @spec split_diff(map(), keyword()) :: {map(), [{pos_integer(), map()}]}
  def split_diff(payload, opts \\ []) when is_map(payload) and is_list(opts) do
    {control_after_components, independent_components, has_dependent_components?} =
      do_split_components(payload)

    component_lanes =
      for {cid, cdiff} <- independent_components do
        {lane_int(cid), %{c: %{cid => cdiff}}}
      end

    {control, stream_lanes} =
      if Keyword.get(opts, :split_streams, true) do
        extract_streams(control_after_components, has_dependent_components?)
      else
        {control_after_components, []}
      end

    {control, component_lanes ++ stream_lanes}
  end

  @doc """
  Splits independent `LiveComponent` deltas out of a diff payload, returning
  `{control_payload, [{cid, component_diff}]}`.
  """
  @spec split_components(map()) :: {map(), [{integer() | binary(), map()}]}
  def split_components(payload) when is_map(payload) do
    {control, independent, _has_dependent?} = do_split_components(payload)
    {control, independent}
  end

  @doc """
  Computes the deterministic lane id in `0x4000_0000..0x7FFF_FFFF` for a
  `stream/3` container at `path` (dynamic slot index list) with LiveView
  stream reference `stream_ref`.

  ## Examples

      lane_id = PhoenixWebTransport.LaneSerializer.stream_lane_id([2], "items")
  """
  @spec stream_lane_id([non_neg_integer()], term()) :: pos_integer()
  def stream_lane_id(path, stream_ref) when is_list(path) do
    @stream_lane_base + :erlang.phash2({path, to_string(stream_ref)}, @stream_lane_span)
  end

  # -- Component splitting ---------------------------------------------------

  defp do_split_components(payload) do
    {ckey, components} = fetch_components(payload)

    {independent, dependent} =
      Enum.split_with(components, fn {cid, cdiff} -> independent?(cid, cdiff) end)

    control =
      case dependent do
        [] -> Map.delete(payload, ckey)
        deps -> Map.put(payload, ckey, Map.new(deps))
      end

    {control, independent, dependent != []}
  end

  defp fetch_components(payload) do
    cond do
      is_map(payload[:c]) -> {:c, payload[:c]}
      is_map(payload["c"]) -> {"c", payload["c"]}
      true -> {:c, %{}}
    end
  end

  defp independent?(cid, cdiff) when is_map(cdiff) do
    lane_id?(cid) and not has_static_key?(cdiff)
  end

  defp independent?(_cid, _cdiff), do: false

  defp lane_id?(cid) when is_integer(cid) and cid > 0, do: true
  defp lane_id?(cid) when is_binary(cid), do: match?({n, ""} when n > 0, Integer.parse(cid))
  defp lane_id?(_), do: false

  # -- Stream splitting (Level 1: per-stream container isolation) ------------

  defp extract_streams(payload, has_dependent_components?) do
    if safe_root_ancestor?(payload) do
      {remaining, streams_rev} =
        walk_slot_map(payload, [], [], has_dependent_components?, [])

      {remaining, Enum.reverse(streams_rev)}
    else
      {payload, []}
    end
  end

  defp walk_slot_map(map, raw_path_rev, int_path_rev, has_dep_comps?, acc) do
    Enum.reduce(map, {map, acc}, fn {key, value}, {cur_map, cur_acc} ->
      case parse_slot_key(key) do
        {:ok, slot_int} when is_map(value) ->
          process_slot_child(
            cur_map,
            key,
            slot_int,
            value,
            raw_path_rev,
            int_path_rev,
            has_dep_comps?,
            cur_acc
          )

        _ ->
          {cur_map, cur_acc}
      end
    end)
  end

  defp process_slot_child(
         cur_map,
         key,
         slot_int,
         value,
         raw_path_rev,
         int_path_rev,
         has_dep_comps?,
         acc
       ) do
    next_raw = [key | raw_path_rev]
    next_int = [slot_int | int_path_rev]

    cond do
      pure_stream_node?(value, has_dep_comps?) ->
        stream_ref = extract_stream_ref(value)
        lane = stream_lane_id(Enum.reverse(next_int), stream_ref)
        wrapped = wrap_path(next_raw, value)
        {Map.delete(cur_map, key), [{lane, wrapped} | acc]}

      safe_child_ancestor?(value) ->
        descend_slot_child(cur_map, key, value, next_raw, next_int, has_dep_comps?, acc)

      true ->
        {cur_map, acc}
    end
  end

  defp descend_slot_child(cur_map, key, value, next_raw, next_int, has_dep_comps?, acc) do
    {child_remaining, next_acc} =
      walk_slot_map(value, next_raw, next_int, has_dep_comps?, acc)

    cond do
      next_acc === acc -> {cur_map, acc}
      map_size(child_remaining) == 0 -> {Map.delete(cur_map, key), next_acc}
      true -> {Map.put(cur_map, key, child_remaining), next_acc}
    end
  end

  # Only descend through plain dynamic slot maps. An ancestor carrying:
  #   * `:s` / `"s"` replaces a rendered subtree with new statics
  #   * `:p` / `"p"` defines shared templates that child nodes may reference by index
  #   * `:k` / `"k"` is a keyed comprehension whose partial merge would drop siblings
  #   * `:r` / `"r"` on a child node is a root/new-render marker (top-level `:r` is
  #     a reply map, which is allowed and triggers causal barrier `"B"`).
  defp safe_root_ancestor?(map) when is_map(map) do
    not has_static_key?(map) and
      not has_template_key?(map) and
      not has_keyed_key?(map)
  end

  defp safe_child_ancestor?(map) when is_map(map) do
    safe_root_ancestor?(map) and not has_root_key?(map)
  end

  defp pure_stream_node?(map, has_dep_comps?) when is_map(map) do
    with false <- has_static_key?(map),
         {:ok, keyed} <- fetch_keyed(map),
         {:ok, _stream_ref} <- fetch_stream_ref(map) do
      not has_dep_comps? or not contains_cid_ref?(keyed)
    else
      _ -> false
    end
  end

  defp fetch_keyed(%{k: keyed}) when is_map(keyed), do: {:ok, keyed}
  defp fetch_keyed(%{"k" => keyed}) when is_map(keyed), do: {:ok, keyed}
  defp fetch_keyed(_), do: :error

  defp fetch_stream_ref(%{stream: [ref, inserts, deletes | rest]})
       when is_list(inserts) and is_list(deletes) and (rest == [] or rest == [true]) do
    {:ok, ref}
  end

  defp fetch_stream_ref(%{"stream" => [ref, inserts, deletes | rest]})
       when is_list(inserts) and is_list(deletes) and (rest == [] or rest == [true]) do
    {:ok, ref}
  end

  defp fetch_stream_ref(_), do: :error

  defp extract_stream_ref(%{stream: [ref | _]}), do: ref
  defp extract_stream_ref(%{"stream" => [ref | _]}), do: ref

  # In LiveView diffs, an integer value at a numeric dynamic slot is a
  # LiveComponent `cid` reference (`rendered.js`: `typeof rendered === "number"`).
  # Metadata keys (`:s`, `:r`, `:kc`, `:km`, `:p`, `:stream`) are non-numeric so
  # template static indices (`s: 0`) and root markers (`r: 1`) are not treated as
  # component references.
  defp contains_cid_ref?(map) when is_map(map) do
    Enum.any?(map, fn {key, val} ->
      case parse_slot_key(key) do
        {:ok, _slot} -> value_has_cid_ref?(val)
        :error when key in [:k, "k"] and is_map(val) -> contains_cid_ref?(val)
        :error -> false
      end
    end)
  end

  defp value_has_cid_ref?(val) when is_integer(val), do: true
  defp value_has_cid_ref?(val) when is_map(val), do: contains_cid_ref?(val)
  defp value_has_cid_ref?(_val), do: false

  defp wrap_path(raw_path_rev, value) do
    Enum.reduce(raw_path_rev, value, fn key, inner -> %{key => inner} end)
  end

  defp parse_slot_key(key) when is_integer(key) and key >= 0, do: {:ok, key}

  defp parse_slot_key(key) when is_binary(key) do
    case Integer.parse(key) do
      {n, ""} when n >= 0 -> {:ok, n}
      _ -> :error
    end
  end

  defp parse_slot_key(_), do: :error

  defp has_static_key?(map), do: Map.has_key?(map, :s) or Map.has_key?(map, "s")
  defp has_template_key?(map), do: Map.has_key?(map, :p) or Map.has_key?(map, "p")
  defp has_keyed_key?(map), do: Map.has_key?(map, :k) or Map.has_key?(map, "k")
  defp has_root_key?(map), do: Map.has_key?(map, :r) or Map.has_key?(map, "r")

  # -- Barrier & wire framing ------------------------------------------------

  defp barrier_needed?(control) when map_size(control) == 0, do: false

  defp barrier_needed?(control) do
    Enum.any?([:e, "e", :r, "r", :k, "k", :km, "km", :kc, "kc"], &Map.has_key?(control, &1))
  end

  defp container(tag, frames) do
    [
      <<tag::binary-size(1), length(frames)::16>>
      | Enum.map(frames, fn {lane, json} ->
          [<<lane_int(lane)::32, byte_size(json)::32>>, json]
        end)
    ]
  end

  defp lane_int(lane) when is_integer(lane), do: lane
  defp lane_int(lane) when is_binary(lane), do: String.to_integer(lane)

  defp encode_json(data), do: Phoenix.json_library().encode!(data)
end
