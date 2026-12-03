defmodule PhoenixWebTransport.Backend do
  @moduledoc """
  Contract for WebTransport server listener backends.

  Defaults to `PhoenixWebTransport.Quic.Listener` (`erlang_quic`).
  """

  alias PhoenixWebTransport.Quic.Listener

  @type backend_name :: :quic | :auto

  @doc "Starts the backend listener process."
  @callback start_link(keyword()) :: GenServer.on_start()

  @doc "Returns whether this backend's runtime dependencies are available."
  @callback available?() :: boolean()

  @doc "Describes backend transport capabilities."
  @callback capabilities() :: %{
              required(:native_build) => boolean(),
              required(:datagrams) => boolean(),
              required(:stream_priority) => atom()
            }

  @doc """
  Resolves the listener module for `:quic` or `:auto`.
  """
  @spec resolve(backend_name()) :: {:ok, module()} | {:error, term()}
  def resolve(backend) when backend in [:quic, :auto] do
    if Listener.available?() do
      {:ok, Listener}
    else
      {:error, :quic_backend_unavailable}
    end
  end
end
