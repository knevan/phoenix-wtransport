defmodule PhoenixWebTransport.Token do
  @moduledoc """
  Signs and verifies short-lived `Phoenix.Token` credentials for bridging
  HTTP session state into cookie-less WebTransport connections.

  Because browsers send WebTransport `CONNECT` requests with
  `credentials: "omit"`, Plug session cookies are not attached to the HTTP/3
  handshake. Applications mint a signed token on the normal HTTPS/HTTP endpoint
  (see `PhoenixWebTransport.Plug`) and verify it in `socket.connect/1` or a
  LiveView `on_mount` hook.
  """

  @default_salt "phoenix_wtransport_connect"
  @default_max_age 60

  @doc "Default token lifetime in seconds."
  @spec default_max_age() :: pos_integer()
  def default_max_age, do: @default_max_age

  @doc """
  Signs `claims` using `Phoenix.Token.sign/4`.

  `context` may be a `Phoenix.Endpoint`, a `Plug.Conn`, or a `secret_key_base`
  binary. Options: `:salt` (default `"phoenix_wtransport_connect"`), `:max_age`.
  """
  @spec sign(module() | Plug.Conn.t() | binary(), term(), keyword()) :: String.t()
  def sign(context, claims, opts \\ []) when is_list(opts) do
    salt = Keyword.get(opts, :salt, @default_salt)
    Phoenix.Token.sign(context, salt, claims, Keyword.drop(opts, [:salt]))
  end

  @doc """
  Verifies a token minted by `sign/3`.

  Options: `:salt` (default `"phoenix_wtransport_connect"`), `:max_age`
  (default `60` seconds).
  """
  @spec verify(module() | Plug.Conn.t() | binary(), String.t() | nil, keyword()) ::
          {:ok, term()} | {:error, :missing | :invalid | :expired}
  def verify(context, token, opts \\ [])

  def verify(_context, token, _opts) when not is_binary(token) or token == "" do
    {:error, :missing}
  end

  def verify(context, token, opts) when is_list(opts) do
    salt = Keyword.get(opts, :salt, @default_salt)
    max_age = Keyword.get(opts, :max_age, @default_max_age)

    Phoenix.Token.verify(context, salt, token, max_age: max_age)
  end
end
