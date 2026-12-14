defmodule PhoenixWebTransport.Token do
  @moduledoc """
  Signs and verifies short-lived `Phoenix.Token` credentials for bridging
  HTTP session state into cookie-less WebTransport connections.

  Because browsers send WebTransport `CONNECT` requests with
  `credentials: "omit"`, Plug session cookies are not attached to the HTTP/3
  handshake. Applications mint a signed token on the normal HTTP/HTTPS endpoint
  (see `PhoenixWebTransport.Plug`) and verify it in `c:Phoenix.Socket.connect/3`
  or a LiveView `on_mount` hook (see `PhoenixWebTransport.LiveView`).

  ## Example

      # Mint a token during an authenticated HTTP request
      token = PhoenixWebTransport.Token.sign(MyAppWeb.Endpoint, %{user_id: user.id})

      # Verify in a Phoenix.Socket or LiveView hook
      case PhoenixWebTransport.Token.verify(MyAppWeb.Endpoint, token) do
        {:ok, %{user_id: user_id}} -> {:ok, assign(socket, :user_id, user_id)}
        {:error, _reason} -> :error
      end
  """

  @default_salt "phoenix_wtransport_connect"
  @default_max_age 60

  @typedoc "Signing context accepted by `Phoenix.Token`."
  @type context :: module() | Plug.Conn.t() | binary()

  @typedoc "Failure reason returned by `verify/3`."
  @type verify_error :: :missing | :invalid | :expired

  @doc "Returns the default token lifetime in seconds (`60`)."
  @spec default_max_age() :: pos_integer()
  def default_max_age, do: @default_max_age

  @doc """
  Signs `claims` into a short-lived `Phoenix.Token` string.

  `context` may be a `Phoenix.Endpoint`, a `Plug.Conn`, or a `secret_key_base`
  binary.

  ## Options

    * `:salt` — signing salt (default `"phoenix_wtransport_connect"`).
    * Any additional options supported by `Phoenix.Token.sign/4` (such as
      `:max_age` or `:key_iterations`).

  ## Examples

      token = PhoenixWebTransport.Token.sign(MyAppWeb.Endpoint, %{user_id: 42})

      token =
        PhoenixWebTransport.Token.sign(conn, %{user_id: 42},
          salt: "custom_salt",
          max_age: 120
        )
  """
  @spec sign(context(), term(), keyword()) :: String.t()
  def sign(context, claims, opts \\ []) when is_list(opts) do
    salt = Keyword.get(opts, :salt, @default_salt)
    Phoenix.Token.sign(context, salt, claims, Keyword.drop(opts, [:salt]))
  end

  @doc """
  Verifies a token previously minted by `sign/3`.

  Returns `{:ok, claims}` on success, `{:error, :missing}` when `token` is
  `nil` or empty, `{:error, :expired}` when older than `:max_age`, or
  `{:error, :invalid}` when tampered or signed with a different salt/context.

  ## Options

    * `:salt` — signing salt (default `"phoenix_wtransport_connect"`).
    * `:max_age` — maximum token age in seconds (default `60`).

  ## Examples

      {:ok, %{user_id: 42}} = PhoenixWebTransport.Token.verify(MyAppWeb.Endpoint, token)
      {:error, :missing} = PhoenixWebTransport.Token.verify(MyAppWeb.Endpoint, nil)
  """
  @spec verify(context(), String.t() | nil, keyword()) :: {:ok, term()} | {:error, verify_error()}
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
