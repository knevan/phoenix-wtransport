defmodule PhoenixWebTransport.Router do
  @moduledoc """
  Introspects `Endpoint.__sockets__/0` (plus explicit `:sockets` / `:socket`
  configuration) and routes incoming WebTransport `CONNECT` requests across one
  or more Phoenix sockets sharing a single UDP listener.

  Features:
    * `Endpoint.__sockets__/0` introspection (`websocket` and optional `webtransport`
      options, skipping `Phoenix.LiveReloader.Socket` by default)
    * Multi-socket mounting on one listener (e.g. `"/live"` and `"/socket"`)
    * Exact, parameter (`"/tenant/:org/live"`), and glob (`"/room/*rest"`) path
      matching matching `Plug.Router` semantics while accepting both the mount
      path (`/live`) and the transport suffix (`/live/webtransport`)
    * Dev `Phoenix.CodeReloader.reload/1` execution parity on upgrade
  """

  alias PhoenixWebTransport.{LaneSerializer, Origin}
  alias PhoenixWebTransport.LaneSerializer.ComponentsOnly

  @default_serializer [{LaneSerializer, "~> 2.0.0"}]
  @components_only_serializer [{ComponentsOnly, "~> 2.0.0"}]
  @default_subpath "/webtransport"

  defmodule Route do
    @moduledoc false
    defstruct endpoint: nil,
              socket: nil,
              mount_path: "/live",
              subpath: "/webtransport",
              pattern: [],
              subpath_segments: ["webtransport"],
              socket_opts: [],
              compiled_origin: :dynamic,
              max_lanes: 16,
              max_frame_size: nil,
              max_in_buf_bytes: nil
  end

  @type route :: %Route{}

  @doc """
  Compiles a list of routes from listener or engine options.
  """
  @spec compile(keyword()) :: [route()]
  def compile(opts) when is_list(opts) do
    cond do
      is_list(opts[:routes]) -> opts[:routes]
      is_list(opts[:sockets]) -> compile_explicit_sockets(opts[:sockets], opts)
      opts[:socket] -> [build_single_route(opts[:path] || "/live", opts[:socket], [], opts)]
      opts[:endpoint] -> discover_endpoint_sockets(opts[:endpoint], opts)
      true -> raise ArgumentError, "expected :endpoint + :socket, :sockets, or :routes"
    end
  end

  @doc """
  Matches an incoming request path (binary or pre-parsed `%URI{}`) against
  compiled routes, returning `{:ok, route, path_params}` or `:error`.
  """
  @spec match([route()], binary() | URI.t()) :: {:ok, route(), map()} | :error
  def match(routes, %URI{path: parsed_path}) when is_list(routes) do
    match_parsed_path(routes, parsed_path || "/")
  end

  def match(routes, raw_path) when is_list(routes) and is_binary(raw_path) do
    %URI{path: parsed_path} = URI.parse(raw_path)
    match_parsed_path(routes, parsed_path || "/")
  end

  defp match_parsed_path(routes, path) do
    segments = split_segments(path)

    Enum.find_value(routes, :error, fn route ->
      case match_route(route, segments) do
        {:ok, params} -> {:ok, route, params}
        :error -> nil
      end
    end)
  end

  @doc """
  Triggers code reloading when `:code_reloader` is enabled in route options or
  on `endpoint.config(:code_reloader)`.
  """
  @spec maybe_code_reload(module(), keyword()) :: :ok
  def maybe_code_reload(endpoint, opts) when is_atom(endpoint) and is_list(opts) do
    reload_setting =
      case Keyword.get(opts, :code_reloader) do
        nil -> endpoint_config(endpoint, :code_reloader, false)
        configured -> configured
      end

    invoke_reloader(reload_setting, endpoint)
  end

  defp invoke_reloader(fun, endpoint) when is_function(fun, 1) do
    _ = fun.(endpoint)
    :ok
  end

  defp invoke_reloader(true, endpoint) do
    if Code.ensure_loaded?(Phoenix.CodeReloader) and
         Process.whereis(Phoenix.CodeReloader.Server) != nil do
      _ = Phoenix.CodeReloader.reload(endpoint)
    end

    :ok
  end

  defp invoke_reloader(_other, _endpoint), do: :ok

  # -- Route compilation -----------------------------------------------------

  defp compile_explicit_sockets(entries, base_opts) do
    endpoint = Keyword.fetch!(base_opts, :endpoint)
    discovered = endpoint_sockets_map(endpoint)

    entries
    |> Enum.map(&normalize_explicit_entry(&1, discovered, base_opts))
    |> Enum.sort_by(&specificity_key/1)
  end

  defp normalize_explicit_entry(socket_mod, discovered, base_opts) when is_atom(socket_mod) do
    case find_discovered_by_socket(discovered, socket_mod) do
      {mount, ep_opts} ->
        build_route(mount, socket_mod, ep_opts, [], base_opts)

      nil ->
        raise ArgumentError,
              "socket #{inspect(socket_mod)} is not mounted in #{inspect(base_opts[:endpoint])}.__sockets__/0; pass {path, #{inspect(socket_mod)}}"
    end
  end

  defp normalize_explicit_entry({mount, socket_mod}, discovered, base_opts)
       when is_binary(mount) and is_atom(socket_mod) do
    normalize_explicit_entry({mount, socket_mod, []}, discovered, base_opts)
  end

  defp normalize_explicit_entry({mount, socket_mod, route_opts}, discovered, base_opts)
       when is_binary(mount) and is_atom(socket_mod) and is_list(route_opts) do
    build_single_route(mount, socket_mod, route_opts, base_opts, discovered)
  end

  defp build_single_route(mount, socket_mod, route_opts, base_opts, discovered \\ nil) do
    endpoint = Keyword.fetch!(base_opts, :endpoint)
    discovered_map = discovered || endpoint_sockets_map(endpoint)
    norm_mount = normalize_mount(mount)
    ep_opts = Map.get(discovered_map, {norm_mount, socket_mod}, [])

    build_route(norm_mount, socket_mod, ep_opts, route_opts, base_opts)
  end

  defp discover_endpoint_sockets(endpoint, base_opts) do
    routes =
      endpoint
      |> endpoint_sockets_list()
      |> Enum.reject(&skip_discovered_socket?/1)
      |> Enum.map(fn {mount, socket_mod, ep_opts} ->
        build_route(normalize_mount(mount), socket_mod, ep_opts, [], base_opts)
      end)
      |> Enum.sort_by(&specificity_key/1)

    if routes == [] do
      raise ArgumentError,
            "no WebTransport-compatible sockets found in #{inspect(endpoint)}.__sockets__/0"
    end

    routes
  end

  defp skip_discovered_socket?({_mount, socket_mod, ep_opts}) do
    wt_opt = Keyword.get(ep_opts, :webtransport)
    wt_opt == false or (socket_mod == Phoenix.LiveReloader.Socket and wt_opt == nil)
  end

  defp build_route(mount_path, socket_mod, ep_opts, route_opts, base_opts) do
    endpoint = Keyword.get(route_opts, :endpoint) || Keyword.fetch!(base_opts, :endpoint)
    wt_ep_opts = keyword_or_empty(Keyword.get(ep_opts, :webtransport))
    ws_ep_opts = keyword_or_empty(Keyword.get(ep_opts, :websocket))
    inherited_opts = merge_inherited_opts(ws_ep_opts, ep_opts, wt_ep_opts)

    explicit_overrides =
      base_opts
      |> Keyword.merge(route_opts)
      |> Keyword.take([
        :check_origin,
        :connect_info,
        :auth_token,
        :code_reloader,
        :transport_log,
        :log,
        :serializer,
        :error_handler
      ])

    split_streams? = pick_opt_bool(:split_streams, route_opts, wt_ep_opts, base_opts, true)

    default_serializer =
      if split_streams?, do: @default_serializer, else: @components_only_serializer

    merged_socket_opts =
      [serializer: default_serializer]
      |> Keyword.merge(inherited_opts)
      |> Keyword.merge(Keyword.get(base_opts, :socket_opts, []))
      |> Keyword.merge(Keyword.get(route_opts, :socket_opts, []))
      |> Keyword.merge(explicit_overrides)

    subpath =
      Keyword.get(wt_ep_opts, :subpath) ||
        Keyword.get(wt_ep_opts, :path) ||
        Keyword.get(route_opts, :subpath) ||
        Keyword.get(route_opts, :path) ||
        @default_subpath

    %Route{
      endpoint: endpoint,
      socket: socket_mod,
      mount_path: mount_path,
      subpath: normalize_subpath(subpath),
      pattern: compile_pattern(mount_path),
      subpath_segments: split_segments(subpath),
      socket_opts: merged_socket_opts,
      compiled_origin: Origin.compile_static_policy(merged_socket_opts),
      max_lanes: pick_opt(:max_lanes, route_opts, wt_ep_opts, base_opts, 16),
      max_frame_size: pick_opt(:max_frame_size, route_opts, wt_ep_opts, base_opts, nil),
      max_in_buf_bytes: pick_opt(:max_in_buf_bytes, route_opts, wt_ep_opts, base_opts, nil)
    }
  end

  defp pick_opt(key, route_opts, wt_ep_opts, base_opts, default) do
    Keyword.get(route_opts, key) ||
      Keyword.get(wt_ep_opts, key) ||
      Keyword.get(base_opts, key, default)
  end

  defp pick_opt_bool(key, route_opts, wt_ep_opts, base_opts, default) do
    cond do
      Keyword.has_key?(route_opts, key) -> Keyword.fetch!(route_opts, key)
      Keyword.has_key?(wt_ep_opts, key) -> Keyword.fetch!(wt_ep_opts, key)
      Keyword.has_key?(base_opts, key) -> Keyword.fetch!(base_opts, key)
      true -> default
    end
  end

  defp merge_inherited_opts(ws_opts, ep_opts, wt_opts) do
    ws_filtered = Keyword.drop(ws_opts, [:path, :serializer])

    top_filtered = Keyword.take(ep_opts, [:auth_token, :check_origin, :connect_info, :log])
    wt_filtered = Keyword.drop(wt_opts, [:path, :split_streams])

    ws_filtered
    |> Keyword.merge(top_filtered)
    |> Keyword.merge(wt_filtered)
  end

  # -- Path matching ---------------------------------------------------------

  defp compile_pattern("/"), do: []

  defp compile_pattern(mount_path) do
    mount_path
    |> split_segments()
    |> Enum.map(&compile_segment/1)
  end

  defp compile_segment(":" <> name), do: {:param, name}
  defp compile_segment("*" <> name), do: {:glob, name}
  defp compile_segment(literal), do: {:lit, literal}

  defp match_route(%Route{pattern: [], subpath_segments: sub}, segments) do
    cond do
      segments == [] -> {:ok, %{}}
      segments == sub -> {:ok, %{}}
      true -> :error
    end
  end

  defp match_route(%Route{pattern: pattern, subpath_segments: sub}, segments) do
    case maybe_match_without_subpath(pattern, sub, segments) do
      {:ok, params} -> {:ok, params}
      :error -> match_segments(pattern, segments, %{})
    end
  end

  defp maybe_match_without_subpath(_pattern, [], _segments), do: :error

  defp maybe_match_without_subpath(pattern, sub, segments) do
    case strip_trailing_subpath(segments, sub) do
      {:ok, stripped} -> match_segments(pattern, stripped, %{})
      :error -> :error
    end
  end

  defp strip_trailing_subpath(segments, sub) do
    sub_len = length(sub)
    seg_len = length(segments)

    if seg_len >= sub_len and Enum.slice(segments, (seg_len - sub_len)..-1//1) == sub do
      {:ok, Enum.slice(segments, 0, seg_len - sub_len)}
    else
      :error
    end
  end

  defp match_segments([], [], params), do: {:ok, params}
  defp match_segments([{:glob, name}], rest, params), do: {:ok, Map.put(params, name, rest)}

  defp match_segments([{:lit, seg} | p_rest], [seg | s_rest], params),
    do: match_segments(p_rest, s_rest, params)

  defp match_segments([{:param, name} | p_rest], [seg | s_rest], params),
    do: match_segments(p_rest, s_rest, Map.put(params, name, seg))

  defp match_segments(_pattern, _segments, _params), do: :error

  # Rank static routes ahead of parameterized routes ahead of globs.
  defp specificity_key(%Route{pattern: pattern}) do
    {
      Enum.any?(pattern, &match?({:glob, _}, &1)),
      Enum.count(pattern, &match?({:param, _}, &1)),
      -length(pattern)
    }
  end

  defp endpoint_sockets_list(endpoint) do
    if Code.ensure_loaded?(endpoint) and function_exported?(endpoint, :__sockets__, 0) do
      endpoint.__sockets__()
    else
      []
    end
  end

  defp endpoint_sockets_map(endpoint) do
    endpoint
    |> endpoint_sockets_list()
    |> Map.new(fn {mount, socket_mod, ep_opts} ->
      {{normalize_mount(mount), socket_mod}, ep_opts}
    end)
  end

  defp find_discovered_by_socket(discovered, socket_mod) do
    Enum.find_value(discovered, fn
      {{mount, ^socket_mod}, ep_opts} -> {mount, ep_opts}
      _ -> nil
    end)
  end

  defp endpoint_config(endpoint, key, default) do
    if Code.ensure_loaded?(endpoint) and function_exported?(endpoint, :config, 1) do
      endpoint.config(key)
    else
      default
    end
  end

  defp keyword_or_empty(opts) when is_list(opts), do: opts
  defp keyword_or_empty(_), do: []

  defp normalize_mount("/"), do: "/"
  defp normalize_mount(path), do: "/" <> (path |> split_segments() |> Enum.join("/"))

  defp normalize_subpath(""), do: ""
  defp normalize_subpath(sub), do: "/" <> (sub |> split_segments() |> Enum.join("/"))

  defp split_segments(path), do: String.split(path, "/", trim: true)
end
