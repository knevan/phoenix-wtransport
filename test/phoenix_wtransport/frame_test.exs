defmodule PhoenixWebTransport.FrameTest do
  use ExUnit.Case, async: true

  alias PhoenixWebTransport.Frame

  test "round trips text, binary, and auth frames" do
    bin =
      IO.iodata_to_binary([
        Frame.encode(:text, "hi"),
        Frame.encode(:binary, <<1, 2, 3>>),
        Frame.encode(:auth, "base64url.bearer.phx.dG9rZW4=")
      ])

    assert Frame.decode(bin) ==
             {:ok,
              [{:text, "hi"}, {:binary, <<1, 2, 3>>}, {:auth, "base64url.bearer.phx.dG9rZW4="}],
              <<>>}

    assert Frame.decode!(bin) ==
             {[{:text, "hi"}, {:binary, <<1, 2, 3>>}, {:auth, "base64url.bearer.phx.dG9rZW4="}],
              <<>>}
  end

  test "keeps an incomplete trailing frame in the buffer" do
    full = IO.iodata_to_binary(Frame.encode(:text, "hello"))
    {head, tail} = String.split_at(full, 6)

    assert {:ok, [], ^head} = Frame.decode(head)
    assert {:ok, [{:text, "hello"}], <<>>} = Frame.decode(head <> tail)
  end

  test "decodes several frames arriving in one chunk with a partial next frame" do
    bin = IO.iodata_to_binary([Frame.encode(:text, "a"), Frame.encode(:text, "b"), <<0, 0, 0>>])
    assert {:ok, [{:text, "a"}, {:text, "b"}], <<0, 0, 0>>} = Frame.decode(bin)
  end

  test "rejects zero-length frames immediately" do
    assert Frame.decode(<<0::32>>) == {:error, :invalid_frame_length}
    assert Frame.decode(<<0::32, 0, "abc">>) == {:error, :invalid_frame_length}
  end

  test "rejects frames exceeding max_frame_size as soon as header arrives" do
    # len = 101 -> payload = 100 bytes (allowed); len = 102 -> payload = 101 bytes (rejected).
    assert {:ok, [], <<101::32>>} = Frame.decode(<<101::32>>, max_frame_size: 100)

    assert Frame.decode(<<102::32>>, max_frame_size: 100) ==
             {:error, {:frame_too_large, 101, 100}}

    assert {:ok, [{:text, "ok"}], <<>>} =
             Frame.decode(IO.iodata_to_binary(Frame.encode(:text, "ok")), max_frame_size: 2)
  end

  test "rejects invalid frame type bytes immediately" do
    assert Frame.decode(<<5::32, 99::8>>) == {:error, {:invalid_frame_type, 99}}
  end

  test "encodes nested iodata and raises ArgumentError in decode!/2 on invalid input" do
    encoded = Frame.encode(:text, ["hel", ["lo"]]) |> IO.iodata_to_binary()
    assert {[{:text, "hello"}], <<>>} = Frame.decode!(encoded)

    assert_raise ArgumentError, fn ->
      Frame.decode!(<<0::32>>)
    end
  end

  test "encode_chunks/3 matches encode/2 across small and multi-chunk payloads" do
    assert [single] = Frame.encode_chunks(:text, "hello", 64)
    assert single == IO.iodata_to_binary(Frame.encode(:text, "hello"))

    payload = :binary.copy(<<"abcdef0123">>, 25)
    chunks = Frame.encode_chunks(:binary, payload, 32)
    assert Enum.all?(chunks, &(byte_size(&1) <= 32))
    assert IO.iodata_to_binary(chunks) == IO.iodata_to_binary(Frame.encode(:binary, payload))
    assert {:ok, [{:binary, ^payload}], <<>>} = Frame.decode(IO.iodata_to_binary(chunks))
  end

  test "validate_header/2 checks partial, valid, oversized, and invalid headers" do
    assert Frame.validate_header(<<>>, 100) == :more
    assert Frame.validate_header(<<1, 2, 3>>, 100) == :more
    assert Frame.validate_header(<<10::32>>, 100) == :more
    assert Frame.validate_header(<<0::32>>, 100) == {:error, :invalid_frame_length}
    assert Frame.validate_header(<<102::32>>, 100) == {:error, {:frame_too_large, 101, 100}}
    assert Frame.validate_header(<<5::32, 99>>, 100) == {:error, {:invalid_frame_type, 99}}
    assert Frame.validate_header(<<10::32, 0>>, 100) == {:ok, 14}
  end
end
