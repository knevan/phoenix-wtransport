defmodule PhoenixWebTransport.Frame do
  @moduledoc """
  Wire framing shared by the server session layer and the browser transport.

  QUIC streams are byte streams, so every channel message is framed as

      <<length::32, type::8, payload::binary-size(length - 1)>>

  where `type` is `0` for a text (JSON) message, `1` for a binary one, and `2`
  for a pre-join `:auth` frame (`base64url.bearer.phx.<token>`).
  The 32-bit length covers the type byte and the payload.

  Each server-initiated unidirectional stream starts with a 4-byte lane id
  before its first frame; see `PhoenixWebTransport.Lanes`.
  """

  @text 0
  @binary 1
  @auth 2
  @valid_types [@text, @binary, @auth]
  @default_max_frame_size 16_777_216

  @type frame_type :: :text | :binary | :auth
  @type frame :: {frame_type(), binary()}
  @type decode_error ::
          :invalid_frame_length
          | {:frame_too_large, non_neg_integer(), non_neg_integer()}
          | {:invalid_frame_type, byte()}

  @doc "Default maximum frame payload size in bytes (16 MiB)."
  @spec default_max_frame_size() :: pos_integer()
  def default_max_frame_size, do: @default_max_frame_size

  @doc "Encodes a text, binary, or auth payload into a length-prefixed frame iodata."
  @spec encode(frame_type(), iodata()) :: iodata()
  def encode(type, payload) when type in [:text, :binary, :auth] and is_binary(payload) do
    [<<byte_size(payload) + 1::32, type_byte(type)>>, payload]
  end

  def encode(type, payload) when type in [:text, :binary, :auth] do
    [<<IO.iodata_length(payload) + 1::32, type_byte(type)>>, payload]
  end

  @doc """
  Decodes complete frames from `buffer`, returning `{:ok, frames, rest}` or
  `{:error, reason}`.

  Validates frame lengths (`len >= 1` and `len - 1 <= max_frame_size`) and type
  bytes as soon as their header bytes arrive, before buffering oversized payloads.

  Options:
    * `:max_frame_size` - maximum allowed payload bytes (default `16_777_216`).
  """
  @spec decode(binary(), keyword()) :: {:ok, [frame()], binary()} | {:error, decode_error()}
  def decode(buffer, opts \\ []) when is_binary(buffer) and is_list(opts) do
    max_size = Keyword.get(opts, :max_frame_size, @default_max_frame_size)

    unless is_integer(max_size) and max_size >= 0 do
      raise ArgumentError,
            "max_frame_size must be a non-negative integer, got: #{inspect(max_size)}"
    end

    do_decode(buffer, max_size, [])
  end

  @doc """
  Bang variant of `decode/2` returning `{frames, rest}` or raising `ArgumentError`.
  """
  @spec decode!(binary(), keyword()) :: {[frame()], binary()}
  def decode!(buffer, opts \\ []) do
    case decode(buffer, opts) do
      {:ok, frames, rest} -> {frames, rest}
      {:error, reason} -> raise ArgumentError, "invalid frame: #{inspect(reason)}"
    end
  end

  defp do_decode(<<0::32, _rest::binary>>, _max_size, _acc) do
    {:error, :invalid_frame_length}
  end

  defp do_decode(<<len::32, _rest::binary>>, max_size, _acc) when len - 1 > max_size do
    {:error, {:frame_too_large, len - 1, max_size}}
  end

  defp do_decode(<<_len::32, type::8, _rest::binary>>, _max_size, _acc)
       when type not in @valid_types do
    {:error, {:invalid_frame_type, type}}
  end

  defp do_decode(<<len::32, type::8, rest::binary>> = buffer, max_size, acc) do
    payload_size = len - 1

    if byte_size(rest) >= payload_size do
      <<payload::binary-size(^payload_size), tail::binary>> = rest
      do_decode(tail, max_size, [{type_of(type), payload} | acc])
    else
      {:ok, Enum.reverse(acc), buffer}
    end
  end

  defp do_decode(buffer, _max_size, acc), do: {:ok, Enum.reverse(acc), buffer}

  defp type_byte(:text), do: @text
  defp type_byte(:binary), do: @binary
  defp type_byte(:auth), do: @auth

  defp type_of(@text), do: :text
  defp type_of(@binary), do: :binary
  defp type_of(@auth), do: :auth
end
