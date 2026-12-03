defmodule PhoenixWebTransport.ConnectInfo do
  @moduledoc """
  Extracts `connect_info` and `auth_token` credentials for `Phoenix.Socket.Transport`
  with full parity for non-cookie HTTP/3 WebTransport `CONNECT` upgrades.

  Supported `:connect_info` keys:
    * `:peer_data` - `%{address: ip, port: port, ssl_cert: ...}`
    * `:uri` - `%URI{scheme: "https", ...}` built from path, query, and `:authority`
    * `:user_agent` - value of `"user-agent"` header
    * `:x_headers` - all request headers starting with `"x-"` (lowercased names)
    * `:trace_context_headers` - `"traceparent"` / `"tracestate"` headers
    * `:auth_token` - decoded token from `wt-protocol` / `sec-websocket-protocol`
      header or a pre-join `:auth` frame (`base64url.bearer.phx.<token>`)
    * `{:session, _}` - always `%{}` on WebTransport (`credentials: "omit"` omits
      cookies, and `Phoenix.LiveView.Channel` rejects `%{session: nil}` as stale;
      use `PhoenixWebTransport.Token` + `PhoenixWebTransport.Plug` for session claims)
    * `{key, val}` - arbitrary custom key/value pairs passed through unchanged
  """

  @auth_token_prefix "base64url.bearer.phx."

  @type headers :: [{binary(), binary()}]

  @doc """
  Extracts an optional Phoenix `auth_token` from `CONNECT` subprotocol headers
  (`"wt-protocol"` or `"sec-websocket-protocol"`).
  """
  @spec extract_header_auth_token(headers()) :: {:ok, binary()} | :none | :error
  def extract_header_auth_token(headers) when is_list(headers) do
    raw =
      header_value(headers, "wt-protocol") ||
        header_value(headers, "sec-websocket-protocol")

    case raw do
      nil -> :none
      header -> extract_from_subprotocols(header)
    end
  end

  @doc """
  Decodes an `auth_token` credential from either a `"base64url.bearer.phx.<b64>"`
  string (as emitted by `phoenix.js`) or a raw token binary when explicitly
  sent in a pre-join `:auth` frame.
  """
  @spec decode_auth_token(binary(), keyword()) :: {:ok, binary()} | :error
  def decode_auth_token(raw, opts \\ [])

  def decode_auth_token(@auth_token_prefix <> encoded, _opts) when is_binary(encoded) do
    trimmed = String.trim(encoded)

    case decode_b64_variant(trimmed, :standard) do
      {:ok, _token} = ok -> ok
      :error -> decode_b64_variant(trimmed, :url)
    end
  end

  def decode_auth_token(raw, opts) when is_binary(raw) and byte_size(raw) > 0 do
    if Keyword.get(opts, :allow_raw, false), do: {:ok, raw}, else: :error
  end

  def decode_auth_token(_raw, _opts), do: :error

  @doc """
  Builds the `connect_info` map for `socket.connect/1` based on configured keys.
  """
  @spec build(map(), keyword(), binary() | nil) :: map()
  def build(req, socket_opts, auth_token \\ nil) when is_map(req) and is_list(socket_opts) do
    keys = effective_keys(socket_opts)
    headers = Map.get(req, :headers, [])

    Enum.reduce(keys, %{}, fn key, acc ->
      {out_key, out_val} = resolve_key(key, req, headers, auth_token)
      Map.put(acc, out_key, out_val)
    end)
  end

  @doc "Finds the first header value matching lowercase `name`."
  @spec header_value(headers(), binary()) :: binary() | nil
  def header_value(headers, name) when is_list(headers) and is_binary(name) do
    Enum.find_value(headers, fn
      {key, val} -> if String.downcase(key) == name, do: val
      _ -> nil
    end)
  end

  defp effective_keys(socket_opts) do
    base = Keyword.get(socket_opts, :connect_info, [:peer_data, :uri])
    auth_enabled? = Keyword.get(socket_opts, :auth_token, false) in [true, :required]

    if auth_enabled? and :auth_token not in base do
      [:auth_token | base]
    else
      base
    end
  end

  defp resolve_key(:peer_data, req, _headers, _auth_token),
    do: {:peer_data, Map.get(req, :peer_data)}

  defp resolve_key(:uri, req, headers, _auth_token),
    do: {:uri, build_uri(req, headers)}

  defp resolve_key(:user_agent, _req, headers, _auth_token),
    do: {:user_agent, header_value(headers, "user-agent")}

  defp resolve_key(:x_headers, _req, headers, _auth_token),
    do: {:x_headers, filter_headers(headers, &String.starts_with?(&1, "x-"))}

  defp resolve_key(:trace_context_headers, _req, headers, _auth_token),
    do: {:trace_context_headers, filter_headers(headers, &(&1 in ["traceparent", "tracestate"]))}

  defp resolve_key(:sec_websocket_headers, _req, headers, _auth_token),
    do:
      {:sec_websocket_headers,
       filter_headers(headers, &String.starts_with?(&1, "sec-websocket-"))}

  defp resolve_key(:auth_token, _req, _headers, auth_token),
    do: {:auth_token, auth_token}

  defp resolve_key({:session, _config}, _req, _headers, _auth_token),
    do: {:session, %{}}

  defp resolve_key({key, val}, _req, _headers, _auth_token),
    do: {key, val}

  defp build_uri(req, headers) do
    raw_path = Map.get(req, :path, "/")
    parsed_path = URI.parse(raw_path)
    clean_path = parsed_path.path || "/"
    query = non_empty(Map.get(req, :query)) || non_empty(parsed_path.query)
    {host, port} = host_and_port(req, headers)

    %URI{
      scheme: "https",
      host: host,
      port: port,
      authority: host,
      path: clean_path,
      query: query
    }
  end

  defp host_and_port(req, headers) do
    authority = header_value(headers, ":authority")

    parsed =
      if is_binary(authority) and authority != "" do
        URI.parse("https://" <> authority)
      else
        %URI{}
      end

    {Map.get(req, :host) || parsed.host, Map.get(req, :port) || parsed.port}
  end

  defp filter_headers(headers, pred) do
    Enum.flat_map(headers, fn
      {key, val} ->
        down = String.downcase(key)
        if pred.(down), do: [{down, val}], else: []

      _ ->
        []
    end)
  end

  defp extract_from_subprotocols(header) do
    header
    |> String.split(",")
    |> Enum.map(&String.trim/1)
    |> Enum.find(&String.starts_with?(&1, @auth_token_prefix))
    |> case do
      nil -> :none
      prefixed -> decode_auth_token(prefixed)
    end
  end

  defp decode_b64_variant(encoded, :standard) do
    case Base.decode64(encoded, padding: false) do
      {:ok, token} -> {:ok, token}
      :error -> Base.decode64(encoded)
    end
  end

  defp decode_b64_variant(encoded, :url) do
    case Base.url_decode64(encoded, padding: false) do
      {:ok, token} -> {:ok, token}
      :error -> Base.url_decode64(encoded)
    end
  end

  defp non_empty(""), do: nil
  defp non_empty(val) when is_binary(val), do: val
  defp non_empty(_other), do: nil
end
