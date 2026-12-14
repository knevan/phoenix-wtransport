defmodule PhoenixWebTransport.Lanes do
  @moduledoc """
  Lane bookkeeping shared between `LaneSerializer`, `SessionEngine`, and
  `Quic.Session`.

  A push from the Phoenix socket is one of:
    * `{:text | :binary, iodata}` (or list of pushes) routed to control lane `0`
    * A lane container (`"L"` or causal-barrier `"B"`) produced by
      `PhoenixWebTransport.LaneSerializer`
    * `{:datagram, iodata}` or `{:datagram, :text | :binary, iodata}` for
      opt-in RFC 9297 unreliable datagrams
  """

  @control 0

  @type urgency :: 1..7
  @type push ::
          {:text | :binary, iodata()}
          | {:datagram, iodata()}
          | {:datagram, :text | :binary, iodata()}
  @type lane_frame ::
          {non_neg_integer(), {:text | :binary, binary()}}
          | {:barrier, 0, {:text, binary()}, [pos_integer()]}
          | {:datagram, {:text | :binary, binary()}}

  @doc "The control lane id."
  @spec control() :: non_neg_integer()
  def control, do: @control

  @doc "Turns one push or a list of pushes into normalized lane frames."
  @spec frames_for_pushes(push() | [push()]) :: [lane_frame()]
  def frames_for_pushes(pushes) when is_list(pushes) do
    Enum.flat_map(pushes, &frames_for_push/1)
  end

  def frames_for_pushes(push), do: frames_for_push(push)

  @doc "Turns a single socket push into normalized lane frames."
  @spec frames_for_push(push()) :: [lane_frame()]
  def frames_for_push({:text, iodata}), do: [{@control, {:text, IO.iodata_to_binary(iodata)}}]

  def frames_for_push({:datagram, iodata}) do
    [{:datagram, {:binary, IO.iodata_to_binary(iodata)}}]
  end

  def frames_for_push({:datagram, type, iodata}) when type in [:text, :binary] do
    [{:datagram, {type, IO.iodata_to_binary(iodata)}}]
  end

  def frames_for_push({:binary, [<<tag, count::16>> | entries] = iodata})
      when tag in [?L, ?B] do
    case unpack_iodata_entries(entries, count, []) do
      {:ok, frames} ->
        if tag == ?B, do: split_barrier_frames(frames), else: frames

      :fallback ->
        frames_for_binary(IO.iodata_to_binary(iodata))
    end
  end

  def frames_for_push({:binary, iodata}) do
    frames_for_binary(IO.iodata_to_binary(iodata))
  end

  defp frames_for_binary(<<"L", count::16, rest::binary>>), do: lane_frames(rest, count)

  defp frames_for_binary(<<"B", count::16, rest::binary>>) do
    rest
    |> lane_frames(count)
    |> split_barrier_frames()
  end

  defp frames_for_binary(bin), do: [{@control, {:binary, bin}}]

  defp unpack_iodata_entries([], 0, acc), do: {:ok, Enum.reverse(acc)}

  defp unpack_iodata_entries([[<<lane::32, len::32>>, json] | rest], n, acc)
       when n > 0 and is_binary(json) and byte_size(json) == len do
    unpack_iodata_entries(rest, n - 1, [{lane, {:text, json}} | acc])
  end

  defp unpack_iodata_entries([[<<lane::32, len::32>>, json] | rest], n, acc) when n > 0 do
    bin = IO.iodata_to_binary(json)

    if byte_size(bin) == len do
      unpack_iodata_entries(rest, n - 1, [{lane, {:text, bin}} | acc])
    else
      :fallback
    end
  end

  defp unpack_iodata_entries(_other, _n, _acc), do: :fallback

  @doc """
  Wraps a control lane JSON payload with a causal barrier wait map
  `%{slot => expected_seq}` as `["__wt_barrier", wait_map, original_json]`.
  """
  @spec encode_barrier(%{optional(non_neg_integer()) => pos_integer()}, binary()) :: binary()
  def encode_barrier(wait_map, control_json)
      when is_map(wait_map) and map_size(wait_map) > 0 and is_binary(control_json) do
    string_keys = Map.new(wait_map, fn {slot, seq} -> {Integer.to_string(slot), seq} end)
    wait_json = Phoenix.json_library().encode_to_iodata!(string_keys)
    IO.iodata_to_binary([<<"[\"__wt_barrier\",">>, wait_json, <<",">>, control_json, <<"]">>])
  end

  @doc """
  Encodes a typed datagram payload with a 1-byte type tag (`0` text, `1` binary).
  """
  @spec encode_datagram(:text | :binary, binary()) :: binary()
  def encode_datagram(:text, payload) when is_binary(payload), do: <<0, payload::binary>>
  def encode_datagram(:binary, payload) when is_binary(payload), do: <<1, payload::binary>>

  @doc "Decodes a typed datagram payload."
  @spec decode_datagram(binary()) :: {:text | :binary, binary()}
  def decode_datagram(<<0, payload::binary>>), do: {:text, payload}
  def decode_datagram(<<1, payload::binary>>), do: {:binary, payload}
  def decode_datagram(payload) when is_binary(payload), do: {:binary, payload}

  defp lane_frames(<<>>, 0), do: []

  defp lane_frames(<<lane::32, len::32, json::binary-size(len), rest::binary>>, n) when n > 0 do
    [{lane, {:text, json}} | lane_frames(rest, n - 1)]
  end

  defp split_barrier_frames(frames) do
    {control_frames, sibling_frames} =
      Enum.split_with(frames, fn {lane, _} -> lane == @control end)

    wait_lanes = sibling_frames |> Enum.map(&elem(&1, 0)) |> Enum.uniq()

    case {control_frames, wait_lanes} do
      {[{0, {:text, control_json}}], [_ | _]} ->
        barrier = {:barrier, 0, {:text, control_json}, wait_lanes}
        Enum.reverse([barrier | Enum.reverse(sibling_frames)])

      _ ->
        frames
    end
  end

  @doc """
  Maps a lane onto one of `max_lanes` stream slots. Lane 0 keeps its own
  stream; component lanes share the remaining slots round-robin.
  """
  @spec slot_for(non_neg_integer(), pos_integer()) :: non_neg_integer()
  def slot_for(@control, _max), do: @control
  def slot_for(_lane, max) when max <= 1, do: @control
  def slot_for(lane, max), do: rem(lane - 1, max - 1) + 1

  @doc """
  Shortest message first on the RFC 9218 urgency scale (0 most urgent, 7
  least; erlang_quic reserves 0 for its own control streams).
  """
  @spec urgency(non_neg_integer()) :: 1..7
  def urgency(size) when size < 4_096, do: 1
  def urgency(size) when size < 65_536, do: 3
  def urgency(_size), do: 5
end
