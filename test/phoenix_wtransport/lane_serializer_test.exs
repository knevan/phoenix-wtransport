defmodule PhoenixWebTransport.LaneSerializerTest do
  use ExUnit.Case, async: true

  alias Phoenix.Socket.Message
  alias Phoenix.Socket.V2.JSONSerializer
  alias PhoenixWebTransport.LaneSerializer
  alias PhoenixWebTransport.LaneSerializer.ComponentsOnly

  defp diff(payload, opts \\ []) do
    %Message{
      topic: "lv:phx-1",
      event: "diff",
      payload: payload,
      join_ref: "1",
      ref: Keyword.get(opts, :ref)
    }
  end

  defp lanes({:socket_push, :binary, iodata}) do
    <<_tag::binary-size(1), count::16, rest::binary>> = IO.iodata_to_binary(iodata)
    parse_lanes(rest, count)
  end

  defp parse_lanes(<<>>, 0), do: []

  defp parse_lanes(<<lane::32, len::32, json::binary-size(len), rest::binary>>, n) do
    [{lane, Jason.decode!(json)} | parse_lanes(rest, n - 1)]
  end

  test "component updates without statics travel on their own lanes" do
    payload = %{0 => "root changed", c: %{1 => %{0 => "pulse"}, 2 => %{0 => "heavy"}}}

    assert [{0, control}, {1, lane1}, {2, lane2}] = lanes(LaneSerializer.encode!(diff(payload)))

    assert control == ["1", nil, "lv:phx-1", "diff", %{"0" => "root changed"}]
    assert lane1 == ["1", nil, "lv:phx-1", "diff", %{"c" => %{"1" => %{"0" => "pulse"}}}]
    assert lane2 == ["1", nil, "lv:phx-1", "diff", %{"c" => %{"2" => %{"0" => "heavy"}}}]
  end

  test "new components (with statics) stay with the root on the control lane" do
    payload = %{c: %{1 => %{0 => "delta"}, 3 => %{0 => "x", s: ["<b>", "</b>"]}}}

    assert [{0, control}, {1, _}] = lanes(LaneSerializer.encode!(diff(payload)))
    assert %{"c" => %{"3" => %{"s" => _}}} = List.last(control)
    refute Map.has_key?(List.last(control)["c"], "1")
  end

  test "a diff with only independent components sends no control frame" do
    payload = %{c: %{7 => %{0 => "only"}}}
    assert [{7, _}] = lanes(LaneSerializer.encode!(diff(payload)))
  end

  test "a diff with nothing to split is plain V2 JSON" do
    payload = %{0 => "root only"}
    assert {:socket_push, :text, _} = LaneSerializer.encode!(diff(payload))

    reset = %{c: %{1 => %{0 => "x", s: 2}}}
    assert {:socket_push, :text, _} = LaneSerializer.encode!(diff(reset))
  end

  test "string keys from already-encoded diffs are handled" do
    payload = %{"c" => %{"4" => %{"0" => "v"}}, "t" => "title"}
    assert [{0, control}, {4, _}] = lanes(LaneSerializer.encode!(diff(payload)))
    assert List.last(control) == %{"t" => "title"}
  end

  test "non-diff messages and decoding are unchanged from V2" do
    msg = %Message{topic: "phoenix", event: "heartbeat", payload: %{}, join_ref: nil, ref: "9"}
    assert LaneSerializer.encode!(msg) == JSONSerializer.encode!(msg)

    raw = Jason.encode!(["1", "2", "lv:phx-1", "event", %{"type" => "click"}])
    assert %Message{event: "event"} = LaneSerializer.decode!(raw, opcode: :text)
  end

  test "tags mixed push_event + component diffs with causal barrier container B" do
    payload = %{e: [["highlight", %{id: 1}]], c: %{3 => %{0 => "updated"}}}
    {:socket_push, :binary, iodata} = LaneSerializer.encode!(diff(payload))
    assert <<"B", 2::16, _rest::binary>> = IO.iodata_to_binary(iodata)
    assert [{0, control}, {3, comp}] = lanes({:socket_push, :binary, iodata})
    assert List.last(control) == %{"e" => [["highlight", %{"id" => 1}]]}
    assert List.last(comp) == %{"c" => %{"3" => %{"0" => "updated"}}}

    # Reply (:r) and keyed reorder/removal (:k) also trigger barrier container "B"
    assert <<"B", 2::16, _::binary>> =
             IO.iodata_to_binary(
               elem(LaneSerializer.encode!(diff(%{r: %{ok: 1}, c: %{2 => %{0 => "x"}}})), 2)
             )

    assert <<"B", 2::16, _::binary>> =
             IO.iodata_to_binary(
               elem(LaneSerializer.encode!(diff(%{k: %{kc: 1}, c: %{2 => %{0 => "x"}}})), 2)
             )
  end

  describe "Phoenix 1.8 stream/3 container lane splitting" do
    defp stream_node(ref, opts \\ []) do
      inserts = Keyword.get(opts, :inserts, [["rows-1", -1, nil, nil]])
      deletes = Keyword.get(opts, :deletes, [])
      reset? = Keyword.get(opts, :reset?, false)
      k = Keyword.get(opts, :k, %{0 => %{0 => "rows-1", 1 => "cell"}, kc: length(inserts)})

      stream =
        if reset?,
          do: [ref, inserts, deletes, true],
          else: [ref, inserts, deletes]

      base = %{k: k, stream: stream}

      case Keyword.get(opts, :extra) do
        nil -> base
        extra -> Map.merge(base, extra)
      end
    end

    test "splits a pure top-level stream/3 update onto a deterministic high lane" do
      node = stream_node("0")
      payload = %{0 => "pulse 42", 1 => node}
      expected_lane = LaneSerializer.stream_lane_id([1], "0")

      assert expected_lane >= 0x4000_0000 and expected_lane <= 0x7FFF_FFFF

      {:socket_push, :binary, iodata} = LaneSerializer.encode!(diff(payload))
      assert <<"L", 2::16, _::binary>> = IO.iodata_to_binary(iodata)

      assert [{0, control}, {^expected_lane, stream_frame}] =
               lanes({:socket_push, :binary, iodata})

      assert control == ["1", nil, "lv:phx-1", "diff", %{"0" => "pulse 42"}]

      assert stream_frame == [
               "1",
               nil,
               "lv:phx-1",
               "diff",
               %{
                 "1" => %{
                   "k" => %{"0" => %{"0" => "rows-1", "1" => "cell"}, "kc" => 1},
                   "stream" => ["0", [["rows-1", -1, nil, nil]], []]
                 }
               }
             ]
    end

    test "splits nested stream/3 inside function component slots and prunes empty parents" do
      node = stream_node("0")
      payload = %{0 => %{0 => "header", 1 => %{2 => node}}}
      expected_lane = LaneSerializer.stream_lane_id([0, 1, 2], "0")

      assert [{0, control}, {^expected_lane, stream_frame}] =
               lanes(LaneSerializer.encode!(diff(payload)))

      # Empty intermediate map at slot 1 must be pruned from control payload.
      assert List.last(control) == %{"0" => %{"0" => "header"}}
      assert %{"0" => %{"1" => %{"2" => %{"stream" => ["0", _, []]}}}} = List.last(stream_frame)
    end

    test "a diff containing only a nested stream/3 update sends no control frame" do
      node = stream_node("0")
      payload = %{0 => %{2 => node}}
      expected_lane = LaneSerializer.stream_lane_id([0, 2], "0")

      assert [{^expected_lane, stream_frame}] = lanes(LaneSerializer.encode!(diff(payload)))
      assert %{"0" => %{"2" => %{"stream" => ["0", _, []]}}} = List.last(stream_frame)
    end

    test "splits multiple streams and independent LiveComponents onto distinct lanes" do
      rows = stream_node("0")
      alerts = stream_node("1", inserts: [["alerts-1", 0, nil, nil]])

      payload = %{
        0 => %{1 => rows, 2 => alerts},
        c: %{3 => %{0 => "pulse"}}
      }

      rows_lane = LaneSerializer.stream_lane_id([0, 1], "0")
      alerts_lane = LaneSerializer.stream_lane_id([0, 2], "1")
      assert rows_lane != alerts_lane

      frames = lanes(LaneSerializer.encode!(diff(payload)))
      by_lane = Map.new(frames)

      refute Map.has_key?(by_lane, 0)
      assert Map.has_key?(by_lane, 3)
      assert Map.has_key?(by_lane, rows_lane)
      assert Map.has_key?(by_lane, alerts_lane)
      assert %{"c" => %{"3" => %{"0" => "pulse"}}} = List.last(by_lane[3])
      assert %{"0" => %{"1" => %{"stream" => ["0", _, []]}}} = List.last(by_lane[rows_lane])
      assert %{"0" => %{"2" => %{"stream" => ["1", _, []]}}} = List.last(by_lane[alerts_lane])
    end

    test "supports pure stream deletes, resets, and self-contained stream :p templates" do
      delete_only = stream_node("0", inserts: [], deletes: ["rows-1"], k: %{kc: 0})
      reset_node = stream_node("1", inserts: [], deletes: [], reset?: true, k: %{kc: 0})

      templated_node =
        stream_node("2",
          extra: %{p: %{0 => ["<b>", "</b>"]}},
          k: %{0 => %{0 => %{0 => "rows-1", s: 0}}, kc: 1}
        )

      for {slot, node, ref} <- [
            {0, delete_only, "0"},
            {1, reset_node, "1"},
            {2, templated_node, "2"}
          ] do
        lane = LaneSerializer.stream_lane_id([slot], ref)
        assert [{^lane, frame}] = lanes(LaneSerializer.encode!(diff(%{slot => node})))
        assert Map.has_key?(List.last(frame), Integer.to_string(slot))
      end
    end

    test "tags stream/3 + push_event or reply diffs with causal barrier container B" do
      node = stream_node("0")
      lane = LaneSerializer.stream_lane_id([1], "0")

      {:socket_push, :binary, iodata_e} =
        LaneSerializer.encode!(diff(%{1 => node, e: [["scroll", %{to: "bottom"}]]}))

      assert <<"B", 2::16, _::binary>> = IO.iodata_to_binary(iodata_e)
      assert [{0, control_e}, {^lane, _}] = lanes({:socket_push, :binary, iodata_e})
      assert List.last(control_e) == %{"e" => [["scroll", %{"to" => "bottom"}]]}

      # Top-level :r is a reply (not a child root marker) so stream still splits with barrier B.
      {:socket_push, :binary, iodata_r} =
        LaneSerializer.encode!(diff(%{1 => node, r: %{saved: true}}))

      assert <<"B", 2::16, _::binary>> = IO.iodata_to_binary(iodata_r)
      assert [{0, control_r}, {^lane, _}] = lanes({:socket_push, :binary, iodata_r})
      assert List.last(control_r) == %{"r" => %{"saved" => true}}
    end

    test "keeps stream on lane 0 when stream or ancestor carries statics, templates, or keyed parent" do
      # Stream itself carries :s (initial mount / fingerprint change)
      initial_stream = stream_node("0", extra: %{s: ["<tr>", "</tr>"]})
      assert {:socket_push, :text, _} = LaneSerializer.encode!(diff(%{0 => initial_stream}))

      # Ancestor carries :s (conditional branch newly rendered)
      branch = %{0 => stream_node("0"), s: ["<div>", "</div>"]}
      assert {:socket_push, :text, _} = LaneSerializer.encode!(diff(%{1 => branch}))

      # Root carries :p (shared templates that stream items might index)
      root_templates = %{0 => stream_node("0"), p: %{0 => ["<span>", "</span>"]}}
      assert {:socket_push, :text, _} = LaneSerializer.encode!(diff(root_templates))

      # Ancestor carries :k (stream nested inside a regular keyed comprehension)
      inside_keyed = %{0 => %{k: %{0 => %{0 => stream_node("0")}, kc: 1}}}
      assert {:socket_push, :text, _} = LaneSerializer.encode!(diff(inside_keyed))

      # Child ancestor carries :r (root marker)
      child_root = %{0 => %{0 => stream_node("0"), r: 1}}
      assert {:socket_push, :text, _} = LaneSerializer.encode!(diff(child_root))
    end

    test "keeps stream on lane 0 if it references a LiveComponent cid alongside new components" do
      # Stream item slot 1 holds integer cid 5, while c[5] has :s (new component on lane 0).
      node_with_cid =
        stream_node("0", k: %{0 => %{0 => "rows-1", 1 => 5}, kc: 1})

      payload = %{
        0 => node_with_cid,
        c: %{5 => %{0 => "new comp", s: ["<div>", "</div>"]}}
      }

      assert {:socket_push, :text, _} = LaneSerializer.encode!(diff(payload))

      # A stream whose items use template index `s: 0` and root marker `r: 1` (not cid refs)
      # STILL splits even when an unrelated new LiveComponent is in `c`.
      safe_stream =
        stream_node("0",
          extra: %{p: %{0 => ["<b>", "</b>"]}},
          k: %{0 => %{0 => %{0 => "ok", s: 0, r: 1}}, kc: 1}
        )

      safe_payload = %{
        0 => safe_stream,
        c: %{5 => %{0 => "new comp", s: ["<div>", "</div>"]}}
      }

      lane = LaneSerializer.stream_lane_id([0], "0")
      assert [{0, control}, {^lane, _}] = lanes(LaneSerializer.encode!(diff(safe_payload)))
      assert %{"c" => %{"5" => %{"s" => _}}} = List.last(control)
    end

    test "handles string-keyed JSON diffs identically to atom/int keys" do
      str_payload = %{
        "0" => %{
          "2" => %{
            "k" => %{"0" => %{"0" => "rows-1"}, "kc" => 1},
            "stream" => ["0", [["rows-1", -1, nil, nil]], []]
          }
        },
        "1" => "root"
      }

      expected_lane = LaneSerializer.stream_lane_id([0, 2], "0")

      assert [{0, control}, {^expected_lane, stream_frame}] =
               lanes(LaneSerializer.encode!(diff(str_payload)))

      assert List.last(control) == %{"1" => "root"}
      assert %{"0" => %{"2" => %{"stream" => ["0", _, []]}}} = List.last(stream_frame)
    end

    test "supports opting out via split_streams: false and ComponentsOnly serializer" do
      node = stream_node("0")
      payload = %{0 => "pulse", 1 => node}

      assert {:socket_push, :text, _} =
               LaneSerializer.encode!(diff(payload), split_streams: false)

      assert {:socket_push, :text, _} = ComponentsOnly.encode!(diff(payload))

      # ComponentsOnly still splits independent LiveComponents.
      mixed = %{1 => node, c: %{4 => %{0 => "comp"}}}
      assert [{0, control}, {4, comp}] = lanes(ComponentsOnly.encode!(diff(mixed)))
      assert %{"1" => %{"stream" => _}} = List.last(control)
      assert List.last(comp) == %{"c" => %{"4" => %{"0" => "comp"}}}
    end
  end
end
