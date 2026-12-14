defmodule PhoenixWebTransport.Plug do
  @moduledoc """
  Optional Phoenix Endpoint or Router `Plug` for HTTP/3 `Alt-Svc` discovery and
  cookie-less WebTransport session token minting.

  Browsers open WebTransport connections with `credentials: "omit"`, so Plug
  session cookies are not sent on the HTTP/3 handshake. Mounting this plug:

    * advertises the active WebTransport/HTTP3 port via `Alt-Svc` response headers
    * serves `POST /_wt/token` (configurable) using the browser's normal HTTP
      session cookie to mint a short-lived signed `PhoenixWebTransport.Token`
    * enforces same-origin (`Sec-Fetch-Site` / `Origin`) and CSRF
      (`x-csrf-token` header or `_csrf_token` param) checks by default, returning
      `403` with `cache-control: no-store` on failure

  ## Options

    * `:token_path` — path serving token minting (default `"/_wt/token"`; pass
      `false` or `nil` to disable).
    * `:alt_svc` — `true` (default, uses `PhoenixWebTransport.port/0`), integer
      port, raw header string, or `false`.
    * `:alt_svc_max_age` — `Alt-Svc` `ma` directive in seconds (default `86_400`).
    * `:token_max_age` — minted `PhoenixWebTransport.Token` lifetime in seconds
      (default `60`).
    * `:token_salt` — salt passed to `PhoenixWebTransport.Token.sign/3` (default
      `"phoenix_wtransport_connect"`).
    * `:methods` — allowed HTTP methods for `:token_path` (default `["POST"]`).
    * `:claims` — `fn conn -> {:ok, map} | {:error, reason} end` or `{mod, fun, args}`
      extracting the claims map to sign from `conn`.
    * `:require_auth` — rejects empty Plug sessions with `401` when `:claims` is
      not provided (default `false`).
    * `:check_origin` — `:same_origin` (default, validates `Sec-Fetch-Site` and
      `Origin` against `conn` or `endpoint.config(:url)`), `false` to disable, or
      any Phoenix `:check_origin` policy (`true`, list of origin patterns, `:conn`,
      or `{mod, fun, args}` MFA).
    * `:verify_csrf` — `true` (default) validates `x-csrf-token` header or
      `_csrf_token` param via `Plug.CSRFProtection`; `false` disables CSRF checks.

  ## Example

      # In lib/my_app_web/endpoint.ex (after Plug.Session, before MyAppWeb.Router)
      plug PhoenixWebTransport.Plug,
        token_path: "/_wt/token",
        claims: fn conn ->
          case Plug.Conn.get_session(conn, :current_user_id) do
            nil ->
              {:error, :unauthorized}

            user_id ->
              {:ok, %{"user_id" => user_id}}
          end
        end
  """

  @behaviour Plug

  import Plug.Conn

  alias PhoenixWebTransport.{Origin, Token}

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
      require_auth: Keyword.get(opts, :require_auth, false),
      check_origin: Keyword.get(opts, :check_origin, :same_origin),
      verify_csrf: Keyword.get(opts, :verify_csrf, true)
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
      conn = maybe_fetch_session(conn)

      with :ok <- check_origin(conn, config.check_origin),
           :ok <- check_csrf(conn, config.verify_csrf) do
        mint_token_response(conn, config)
      else
        {:error, _reason} ->
          reject_forbidden(conn)
      end
    else
      conn
      |> put_resp_header("cache-control", "no-store")
      |> send_resp(405, "")
      |> halt()
    end
  end

  defp maybe_fetch_session(%Plug.Conn{private: %{plug_session: _}} = conn), do: conn

  defp maybe_fetch_session(%Plug.Conn{private: %{plug_session_fetch: _}} = conn) do
    fetch_session(conn)
  end

  defp maybe_fetch_session(conn), do: conn

  defp check_origin(_conn, false), do: :ok

  defp check_origin(conn, :same_origin) do
    sec_fetch_site = first_req_header(conn, "sec-fetch-site")
    origin = first_req_header(conn, "origin")

    cond do
      sec_fetch_site != nil and sec_fetch_site not in ["same-origin", "none"] ->
        {:error, :cross_site}

      is_binary(origin) ->
        if same_origin_conn?(conn, origin) or endpoint_origin_allowed?(conn, origin) do
          :ok
        else
          {:error, :origin_not_allowed}
        end

      sec_fetch_site == "same-origin" ->
        :ok

      true ->
        {:error, :origin_missing}
    end
  end

  defp check_origin(conn, policy) do
    origin = first_req_header(conn, "origin")
    endpoint = Map.get(conn.private, :phoenix_endpoint)

    case Origin.check(origin, endpoint, [check_origin: policy], conn_req_meta(conn)) do
      :ok -> :ok
      {:error, _status, reason} -> {:error, reason}
    end
  end

  defp same_origin_conn?(conn, origin) do
    case URI.parse(origin) do
      %URI{scheme: scheme, host: host, port: port}
      when is_binary(scheme) and is_binary(host) ->
        scheme == Atom.to_string(conn.scheme) and host == conn.host and
          (port || default_port(scheme)) == conn.port

      _ ->
        false
    end
  end

  defp endpoint_origin_allowed?(conn, origin) do
    case Map.get(conn.private, :phoenix_endpoint) do
      endpoint when is_atom(endpoint) and not is_nil(endpoint) ->
        Origin.check(origin, endpoint, check_origin: true) == :ok

      _ ->
        false
    end
  end

  defp conn_req_meta(conn) do
    %{
      host: conn.host,
      port: conn.port,
      headers: conn.req_headers
    }
  end

  defp default_port("https"), do: 443
  defp default_port("http"), do: 80
  defp default_port(_), do: nil

  defp check_csrf(_conn, false), do: :ok

  defp check_csrf(%Plug.Conn{private: %{plug_skip_csrf_protection: true}}, _verify), do: :ok

  defp check_csrf(conn, true) do
    session_token = conn.private |> Map.get(:plug_session, %{}) |> Map.get("_csrf_token")
    req_token = first_req_header(conn, "x-csrf-token") || param_csrf_token(conn)

    with state when is_binary(state) <- Plug.CSRFProtection.dump_state_from_session(session_token),
         true <-
           is_binary(req_token) and
             Plug.CSRFProtection.valid_state_and_csrf_token?(state, req_token) do
      :ok
    else
      _ -> {:error, :invalid_csrf}
    end
  end

  defp first_req_header(conn, name) do
    case get_req_header(conn, name) do
      [value | _] -> value
      [] -> nil
    end
  end

  defp param_csrf_token(%Plug.Conn{body_params: %{"_csrf_token" => token}})
       when is_binary(token),
       do: token

  defp param_csrf_token(%Plug.Conn{params: %{"_csrf_token" => token}})
       when is_binary(token),
       do: token

  defp param_csrf_token(_conn), do: nil

  defp reject_forbidden(conn) do
    conn
    |> put_resp_header("cache-control", "no-store")
    |> put_resp_content_type("application/json")
    |> send_resp(403, Phoenix.json_library().encode!(%{error: "forbidden"}))
    |> halt()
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
