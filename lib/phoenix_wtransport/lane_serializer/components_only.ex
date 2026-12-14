defmodule PhoenixWebTransport.LaneSerializer.ComponentsOnly do
  @moduledoc """
  `Phoenix.Socket.Serializer` variant of `PhoenixWebTransport.LaneSerializer`
  that splits independent `LiveComponent` deltas onto per-component lanes while
  keeping all `stream/3` updates on control lane `0`.

  Selected automatically when `split_streams: false` is configured on
  `PhoenixWebTransport.Supervisor` or an individual entry in `:sockets`.
  """

  @behaviour Phoenix.Socket.Serializer

  alias PhoenixWebTransport.LaneSerializer

  @impl true
  def fastlane!(msg), do: LaneSerializer.fastlane!(msg)

  @impl true
  def decode!(raw, opts), do: LaneSerializer.decode!(raw, opts)

  @impl true
  def encode!(msg), do: LaneSerializer.encode!(msg, split_streams: false)
end
