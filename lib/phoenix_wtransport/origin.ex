defmodule PhoenixWebTransport.Origin do
  @moduledoc """
  Origin validation for WebTransport `CONNECT` upgrades, matching
  `Phoenix.Socket.Transport.check_origin/5` semantics.

  Supports:
    * `false` - disables origin checking (useful for non-browser tests or CLI clients)
    * `true` - checks against `endpoint.config(:url)[:host]`
    * `list` of origin patterns (e.g. `["https://example.com", "//*.example.com:8443"]`)
    * `:conn` - compares origin scheme/host/port against the request `:authority`
    * `{module, function, args}` MFA tuple invoked as `apply(module, function, [origin_uri | args])`

  When `opts[:check_origin]` is `nil` or omitted, defaults to
  `endpoint.config(:check_origin)` if `endpoint` defines `config/1`, or `false`.
  """

  alias PhoenixWebTransport.ConnectInfo

  @type policy :: boolean() | [String.t()] | :conn | {module(), atom(), list()}
  @type compiled_policy :: {:compiled, term()} | :dynamic

  @doc """
  Precompiles static `:check_origin` policies (explicit origin lists, `false`,
  `:conn`, or MFA tuples) at route compilation time while keeping `nil` and
  `true` dynamic so runtime `Endpoint.config_change/3` updates still apply.
  """
  @spec compile_static_policy(keyword()) :: compiled_policy()
  def compile_static_policy(opts) when is_list(opts) do
    case Keyword.get(opts, :check_origin) do
      nil -> :dynamic
      true -> :dynamic
      configured -> {:compiled, normalize_policy!(configured)}
    end
  end

  @doc """
  Validates an `Origin` header using a precompiled policy from
  `compile_static_policy/1`, falling back to `check/4` for dynamic policies.
  """
  @spec check_compiled(compiled_policy(), binary() | nil, module(), keyword(), map()) ::
          :ok | {:error, 403, :origin_missing | {:origin_not_allowed, binary()}}
  def check_compiled({:compiled, policy}, origin, endpoint, _opts, req_meta) do
    do_check(policy, origin, endpoint, req_meta)
  end

  def check_compiled(:dynamic, origin, endpoint, opts, req_meta) do
    check(origin, endpoint, opts, req_meta)
  end

  @doc """
  Validates an `Origin` header binary against the resolved policy.

  Unlike HTTP/WebSocket where non-browser clients may omit `Origin`, WebTransport
  rejects a missing `Origin` header with `{:error, 403, :origin_missing}` whenever
  origin checking is enabled (`policy != false`).
  """
  @spec check(binary() | nil, module(), keyword(), map()) ::
          :ok | {:error, 403, :origin_missing | {:origin_not_allowed, binary()}}
  def check(origin, endpoint, opts, req_meta \\ %{}) do
    policy = resolve_policy(endpoint, opts)
    do_check(policy, origin, endpoint, req_meta)
  end

  defp do_check(false, _origin, _endpoint, _req_meta), do: :ok
  defp do_check(_policy, nil, _endpoint, _req_meta), do: {:error, 403, :origin_missing}

  defp do_check(policy, origin, endpoint, req_meta) when is_binary(origin) do
    uri = URI.parse(origin)

    if origin_allowed?(policy, uri, endpoint, req_meta) do
      :ok
    else
      {:error, 403, {:origin_not_allowed, origin}}
    end
  end

  @doc "Resolves and validates the effective `:check_origin` policy."
  @spec resolve_policy(module(), keyword()) :: policy()
  def resolve_policy(endpoint, opts) do
    raw =
      case Keyword.get(opts, :check_origin) do
        nil -> endpoint_config(endpoint, :check_origin, false)
        configured -> configured
      end

    normalize_policy!(raw)
  end

  defp normalize_policy!(origins) when is_list(origins), do: Enum.map(origins, &parse_origin!/1)
  defp normalize_policy!(boolean) when is_boolean(boolean), do: boolean
  defp normalize_policy!(:conn), do: :conn

  defp normalize_policy!({mod, fun, args}) when is_atom(mod) and is_atom(fun) and is_list(args),
    do: {mod, fun, args}

  defp normalize_policy!(invalid) do
    raise ArgumentError,
          ":check_origin expects a boolean, list of origins, :conn, or MFA tuple, got: #{inspect(invalid)}"
  end

  defp parse_origin!(origin) when is_binary(origin) do
    case URI.parse(origin) do
      %{host: nil} ->
        raise ArgumentError,
              "invalid :check_origin option: #{inspect(origin)}. " <>
                "Expected an origin with a host parsable by URI.parse/1."

      %{scheme: scheme, host: host, port: port} ->
        {scheme, host, port}
    end
  end

  defp origin_allowed?({mod, fun, args}, %URI{} = uri, _endpoint, _req_meta) do
    # credo:disable-for-next-line Credo.Check.Refactor.Apply
    apply(mod, fun, [uri | args]) == true
  end

  defp origin_allowed?(_policy, %URI{host: nil}, _endpoint, _req_meta), do: false

  defp origin_allowed?(:conn, %URI{} = uri, _endpoint, req_meta) do
    {req_host, req_port} = request_host_port(req_meta)

    uri.scheme == "https" and req_host != nil and uri.host == req_host and
      (uri.port || 443) == (req_port || 443)
  end

  defp origin_allowed?(true, %URI{} = uri, endpoint, _req_meta) do
    url_conf = endpoint_config(endpoint, :url, [])

    allowed_host =
      if is_list(url_conf) do
        url_conf |> Keyword.get(:host) |> host_to_binary()
      else
        nil
      end

    allowed_host != nil and uri.host == allowed_host
  end

  defp origin_allowed?(allowed, %URI{} = uri, _endpoint, _req_meta) when is_list(allowed) do
    %{scheme: scheme, host: host, port: port} = uri

    Enum.any?(allowed, fn {allowed_scheme, allowed_host, allowed_port} ->
      compare_field?(scheme, allowed_scheme) and
        compare_field?(port, allowed_port) and
        compare_host?(host, allowed_host)
    end)
  end

  defp compare_field?(_actual, nil), do: true
  defp compare_field?(actual, expected), do: actual == expected

  defp compare_host?(_actual, nil), do: true

  defp compare_host?(actual, "*." <> allowed_domain) do
    actual == allowed_domain or String.ends_with?(actual, "." <> allowed_domain)
  end

  defp compare_host?(actual, expected), do: actual == expected

  defp request_host_port(req_meta) do
    authority =
      Map.get(req_meta, :authority) ||
        find_authority(req_meta)

    parsed =
      case authority do
        bin when is_binary(bin) and bin != "" -> URI.parse("https://" <> bin)
        _ -> %URI{}
      end

    {Map.get(req_meta, :host) || parsed.host, Map.get(req_meta, :port) || parsed.port}
  end

  defp find_authority(%{normalized_headers?: true, headers: headers}) do
    ConnectInfo.normalized_header_value(headers, ":authority")
  end

  defp find_authority(req_meta) do
    ConnectInfo.header_value(Map.get(req_meta, :headers, []), ":authority")
  end

  defp endpoint_config(endpoint, key, default) do
    if Code.ensure_loaded?(endpoint) and function_exported?(endpoint, :config, 1) do
      endpoint.config(key)
    else
      default
    end
  end

  defp host_to_binary(nil), do: nil
  defp host_to_binary(host) when is_binary(host), do: host
  defp host_to_binary(host) when is_list(host), do: List.to_string(host)

  defp host_to_binary(tuple) when is_tuple(tuple) do
    case :inet.ntoa(tuple) do
      {:error, _} -> nil
      charlist -> List.to_string(charlist)
    end
  end
end
