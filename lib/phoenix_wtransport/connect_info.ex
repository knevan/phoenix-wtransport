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

    extract_header_auth_value(raw)
  end

  @doc false
  @spec extract_normalized_header_auth_token(headers()) :: {:ok, binary()} | :none | :error
  def extract_normalized_header_auth_token(headers) when is_list(headers) do
    raw =
      normalized_header_value(headers, "wt-protocol") ||
        normalized_header_value(headers, "sec-websocket-protocol")

    extract_header_auth_value(raw)
  end

  defp extract_header_auth_value(nil), do: :none
  defp extract_header_auth_value(header), do: extract_from_subprotocols(header)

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

    headers =
      if Map.get(req, :normalized_headers?, false) do
        Map.get(req, :headers, [])
      else
        normalize_headers(Map.get(req, :headers, []))
      end

    Enum.reduce(keys, %{}, fn key, acc ->
      {out_key, out_val} = resolve_key(key, req, headers, auth_token)
      Map.put(acc, out_key, out_val)
    end)
  end

  @doc "Normalizes header names to lowercase in a single pass."
  @spec normalize_headers(headers()) :: headers()
  def normalize_headers(headers) when is_list(headers) do
    Enum.flat_map(headers, fn
      {key, val} when is_binary(key) -> [{String.downcase(key), val}]
      _ -> []
    end)
  end

  @doc "Finds the first header value matching lowercase `name` on pre-normalized headers."
  @spec normalized_header_value(headers(), binary()) :: binary() | nil
  def normalized_header_value(headers, name) when is_list(headers) and is_binary(name) do
    case List.keyfind(headers, name, 0) do
      {^name, val} -> val
      nil -> nil
    end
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
    do: {:user_agent, normalized_header_value(headers, "user-agent")}

  defp resolve_key(:x_headers, _req, headers, _auth_token),
    do: {:x_headers, filter_normalized_headers(headers, &String.starts_with?(&1, "x-"))}

  defp resolve_key(:trace_context_headers, _req, headers, _auth_token),
    do:
      {:trace_context_headers,
       filter_normalized_headers(headers, &(&1 in ["traceparent", "tracestate"]))}

  defp resolve_key(:sec_websocket_headers, _req, headers, _auth_token),
    do:
      {:sec_websocket_headers,
       filter_normalized_headers(headers, &String.starts_with?(&1, "sec-websocket-"))}

  defp resolve_key(:auth_token, _req, _headers, auth_token),
    do: {:auth_token, auth_token}

  defp resolve_key({:session, _config}, _req, _headers, _auth_token),
    do: {:session, %{}}

  defp resolve_key({key, val}, _req, _headers, _auth_token),
    do: {key, val}

  defp build_uri(req, headers) do
    parsed_path =
      case Map.get(req, :parsed_uri) do
        %URI{} = uri -> uri
        _ -> URI.parse(Map.get(req, :path, "/"))
      end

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
    authority = normalized_header_value(headers, ":authority")

    parsed =
      if is_binary(authority) and authority != "" do
        URI.parse("https://" <> authority)
      else
        %URI{}
      end

    {Map.get(req, :host) || parsed.host, Map.get(req, :port) || parsed.port}
  end

  defp filter_normalized_headers(headers, pred) do
    Enum.filter(headers, fn {key, _val} -> pred.(key) end)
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
