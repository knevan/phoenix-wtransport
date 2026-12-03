defmodule PhoenixWebTransport.Plug do
  @moduledoc """
  Optional Phoenix Endpoint / Router `Plug` for HTTP/3 discovery and
  cookie-less WebTransport session token minting.

  Features:
    * Advertises the active WebTransport/HTTP3 port via `Alt-Svc` headers
    * Serves `POST /_wt/token` (configurable) using the browser's normal Plug
      session cookie to mint a short-lived signed `PhoenixWebTransport.Token`
      without exposing raw cookies or tokens in query strings

  ## Example

      # In MyAppWeb.Endpoint (after Plug.Session, before MyAppWeb.Router)
      plug PhoenixWebTransport.Plug,
        token_path: "/_wt/token",
        claims: fn conn ->
          case Plug.Conn.get_session(conn, :current_user_id) do
            nil -> {:error, :unauthorized}
            user_id -> {:ok, %{"user_id" => user_id, "live_socket_id" => Plug.Conn.get_session(conn, "live_socket_id")}}
          end
        end
  """

  @behaviour Plug

  import Plug.Conn

  alias PhoenixWebTransport.Token

  @default_token_path "/_wt/token"
  @default_alt_svc_max_age 86_400

  @impl Plug
  @spec init(keyword()) :: map()
  def init(opts) when is_list(opts) do
    %{
      token_path: Keyword.get(opts, :token_path, @default_token_path),
      alt_svc: Keyword.get(opts, :alt_svc, true),
      alt_svc_max_age: Keyword.get(opts, :alt_svc_max_age, @default_alt_svc_max_age),
      token_max_age: Keyword.get(opts, :token_max_age, Token.default_max_age()),
      token_salt: Keyword.get(opts, :token_salt, "phoenix_wtransport_connect"),
      methods: Keyword.get(opts, :methods, ["POST"]),
      claims: Keyword.get(opts, :claims),
      require_auth: Keyword.get(opts, :require_auth, false)
    }
  end

  @impl Plug
  @spec call(Plug.Conn.t(), map()) :: Plug.Conn.t()
  def call(%Plug.Conn{} = conn, config) do
    conn = maybe_put_alt_svc(conn, config)

    if config.token_path && conn.request_path == config.token_path do
      handle_token_request(conn, config)
    else
      conn
    end
  end

  defp handle_token_request(%Plug.Conn{method: method} = conn, %{methods: methods} = config) do
    if method in methods do
      mint_token_response(conn, config)
    else
      conn
      |> put_resp_header("cache-control", "no-store")
      |> send_resp(405, "")
      |> halt()
    end
  end

  defp mint_token_response(conn, config) do
    case extract_claims(conn, config) do
      {:ok, claims} ->
        token =
          Token.sign(token_context(conn), claims,
            salt: config.token_salt,
            max_age: config.token_max_age
          )

        body = Phoenix.json_library().encode!(%{token: token, expires_in: config.token_max_age})

        conn
        |> put_resp_header("cache-control", "no-store")
        |> put_resp_content_type("application/json")
        |> send_resp(200, body)
        |> halt()

      {:error, _reason} ->
        conn
        |> put_resp_header("cache-control", "no-store")
        |> put_resp_content_type("application/json")
        |> send_resp(401, Phoenix.json_library().encode!(%{error: "unauthorized"}))
        |> halt()
    end
  end

  defp extract_claims(conn, %{claims: fun}) when is_function(fun, 1) do
    normalize_claims_result(fun.(conn))
  end

  defp extract_claims(conn, %{claims: {mod, fun, args}}) do
    # credo:disable-for-next-line Credo.Check.Refactor.Apply
    normalize_claims_result(apply(mod, fun, [conn | args]))
  end

  defp extract_claims(conn, %{require_auth: require_auth}) do
    session = Map.get(conn.private, :plug_session, %{}) |> Map.delete("_csrf_token")

    if require_auth and map_size(session) == 0 do
      {:error, :unauthorized}
    else
      {:ok, session}
    end
  end

  defp normalize_claims_result({:ok, claims}) when is_map(claims), do: {:ok, claims}
  defp normalize_claims_result(%{} = claims), do: {:ok, claims}
  defp normalize_claims_result({:error, _} = err), do: err
  defp normalize_claims_result(_other), do: {:error, :unauthorized}

  defp token_context(%Plug.Conn{private: %{phoenix_endpoint: endpoint}}), do: endpoint
  defp token_context(%Plug.Conn{} = conn), do: conn

  defp maybe_put_alt_svc(conn, %{alt_svc: false}), do: conn

  defp maybe_put_alt_svc(conn, %{alt_svc: header}) when is_binary(header) do
    put_resp_header(conn, "alt-svc", header)
  end

  defp maybe_put_alt_svc(conn, %{alt_svc: port, alt_svc_max_age: max_age})
       when is_integer(port) and port > 0 do
    put_resp_header(conn, "alt-svc", ~s(h3=":#{port}"; ma=#{max_age}))
  end

  defp maybe_put_alt_svc(conn, %{alt_svc: true, alt_svc_max_age: max_age}) do
    case PhoenixWebTransport.port() do
      port when is_integer(port) and port > 0 ->
        put_resp_header(conn, "alt-svc", ~s(h3=":#{port}"; ma=#{max_age}))

      _ ->
        conn
    end
  end

  defp maybe_put_alt_svc(conn, _config), do: conn
end
