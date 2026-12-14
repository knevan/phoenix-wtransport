defmodule PhoenixWebTransport.SessionEngine do
  @moduledoc """
  Backend-agnostic WebTransport session state machine driving a
  `Phoenix.Socket.Transport`.

  `PhoenixWebTransport.Quic.Session` delegates routing, origin validation, dev
  code reloading, `connect_info` & `auth_token` bridging, inbound frame
  decoding, and outbound push/close normalization to this module.

  Functions return `{engine, actions}` (or `{:ok | :error, ...}` on connect)
  where `actions` are backend-neutral effect tuples:

    * `{:push, lane, {:text | :binary, binary()}}`
    * `{:push_barrier, 0, {:text, binary()}, [pos_integer()]}`
    * `{:push_datagram, {:text | :binary, binary()}}`
    * `:drain_session`
    * `{:close_session, close_code :: non_neg_integer(), reason :: binary()}`
  """

  alias PhoenixWebTransport.{ConnectInfo, Frame, Lanes, Origin, Router}

  @default_max_lanes 16
  @default_max_frame_size Frame.default_max_frame_size()
  @default_max_in_buf_bytes 33_554_432
  @default_max_client_streams 64
  @empty_stream_buf {[], 0, nil}

  defstruct endpoint: nil,
            socket: nil,
            path: "/live",
            socket_opts: [],
            routes: [],
            max_lanes: @default_max_lanes,
            max_frame_size: @default_max_frame_size,
            max_in_buf_bytes: @default_max_in_buf_bytes,
            max_client_streams: @default_max_client_streams,
            socket_state: nil,
            pending_connect: nil,
            in_buf: %{},
            in_buf_bytes: 0,
            closing: false,
            terminated?: false

  @type close_code :: non_neg_integer()
  @type action ::
          {:push, non_neg_integer(), {:text | :binary, binary()}}
          | {:push_barrier, 0, {:text, binary()}, [pos_integer()]}
          | {:push_datagram, {:text | :binary, binary()}}
          | :drain_session
          | {:close_session, close_code(), binary()}

  @type stream_buf :: {[binary()], non_neg_integer(), pos_integer() | nil}

  @type t :: %__MODULE__{
          endpoint: module() | nil,
          socket: module() | nil,
          path: String.t(),
          socket_opts: keyword(),
          routes: [Router.route()],
          max_lanes: pos_integer(),
          max_frame_size: non_neg_integer(),
          max_in_buf_bytes: non_neg_integer(),
          max_client_streams: pos_integer(),
          socket_state: term() | nil,
          pending_connect: map() | nil,
          in_buf: %{optional(term()) => stream_buf()},
          in_buf_bytes: non_neg_integer(),
          closing: boolean(),
          terminated?: boolean()
        }

  @type connect_request :: %{
          optional(:protocol) => binary() | nil,
          required(:path) => binary(),
          optional(:query) => binary() | nil,
          optional(:headers) => [{binary(), binary()}],
          optional(:peer_data) => map() | nil,
          optional(:host) => binary() | nil,
          optional(:port) => :inet.port_number() | nil
        }

  @doc "Builds a new session engine from listener or router options."
  @spec new(keyword()) :: t()
  def new(opts) when is_list(opts) do
    routes = Router.compile(opts)
    first_route = List.first(routes)

    %__MODULE__{
      endpoint: (first_route && first_route.endpoint) || Keyword.get(opts, :endpoint),
      socket: (first_route && first_route.socket) || Keyword.get(opts, :socket),
      path: (first_route && first_route.mount_path) || Keyword.get(opts, :path, "/live"),
      socket_opts: (first_route && first_route.socket_opts) || [],
      routes: routes,
      max_lanes: Keyword.get(opts, :max_lanes, @default_max_lanes),
      max_frame_size: Keyword.get(opts, :max_frame_size, @default_max_frame_size),
      max_in_buf_bytes: Keyword.get(opts, :max_in_buf_bytes, @default_max_in_buf_bytes),
      max_client_streams: Keyword.get(opts, :max_client_streams, @default_max_client_streams)
    }
  end

  @doc "Returns true when `socket.connect/1` succeeded or a pre-join `:auth` frame is pending."
  @spec accepted?(t()) :: boolean()
  def accepted?(%__MODULE__{socket_state: s, pending_connect: p}), do: s != nil or p != nil

  @doc "Returns true while awaiting a pre-join `:auth` frame before `socket.connect/1`."
  @spec awaiting_auth?(t()) :: boolean()
  def awaiting_auth?(%__MODULE__{pending_connect: pending}), do: pending != nil

  @doc """
  Returns true when a new inbound client stream can be admitted without
  exceeding `max_client_streams` (including `pending_headers` streams whose
  session-id varint has not finished arriving yet).
  """
  @spec admit_stream?(t(), term(), non_neg_integer()) :: boolean()
  def admit_stream?(
        %__MODULE__{in_buf: in_buf, max_client_streams: max},
        stream_id,
        pending_headers \\ 0
      ) do
    Map.has_key?(in_buf, stream_id) or map_size(in_buf) + pending_headers < max
  end

  @doc """
  Validates an incoming WebTransport `CONNECT` request against `routes`, checks
  origin, runs dev code reloading if configured, and either invokes
  `socket.connect/1` or defers until the client sends its pre-join `:auth` frame.
  """
  @spec connect(t(), connect_request()) :: {:ok, t()} | {:error, pos_integer(), term()}
  def connect(%__MODULE__{} = engine, req) when is_map(req) do
    headers = ConnectInfo.normalize_headers(Map.get(req, :headers, []))
    protocol = Map.get(req, :protocol, ConnectInfo.normalized_header_value(headers, ":protocol"))
    raw_path = Map.fetch!(req, :path)
    %URI{query: parsed_query} = parsed_uri = URI.parse(raw_path)
    query = Map.get(req, :query) || parsed_query || ""

    req =
      req
      |> Map.put(:headers, headers)
      |> Map.put(:normalized_headers?, true)
      |> Map.put(:parsed_uri, parsed_uri)

    with :ok <- check_protocol(protocol),
         {:ok, route, path_params} <- match_route(engine.routes, parsed_uri),
         engine = apply_route(engine, route),
         :ok <- Router.maybe_code_reload(route.endpoint, route.socket_opts),
         :ok <-
           Origin.check_compiled(
             route.compiled_origin,
             ConnectInfo.normalized_header_value(headers, "origin"),
             route.endpoint,
             route.socket_opts,
             req
           ),
         params = Map.merge(URI.decode_query(query), path_params),
         {:ok, auth_resolution} <- resolve_header_auth(headers, params, route.socket_opts) do
      case complete_or_defer_connect(engine, req, params, auth_resolution) do
        {:ok, next_engine} = ok ->
          emit_connect_telemetry(:ok, 200, next_engine.path)
          ok

        {:error, status, _reason} = err ->
          emit_connect_telemetry(:error, status, engine.path)
          err
      end
    else
      {:error, status, _reason} = err ->
        emit_connect_telemetry(:error, status, engine.path)
        err
    end
  end

  @doc """
  Initializes the Phoenix socket inside the session-owning process.

  If pre-join auth is still pending, returns `{:ok, engine}` and initializes
  automatically as soon as the `:auth` frame arrives.
  """
  @spec init_socket(t()) :: {:ok, t()}
  def init_socket(%__MODULE__{pending_connect: pending} = engine) when pending != nil,
    do: {:ok, engine}

  def init_socket(%__MODULE__{socket: socket, socket_state: socket_state} = engine)
      when socket_state != nil do
    {:ok, next_socket_state} = socket.init(socket_state)
    {:ok, %{engine | socket_state: next_socket_state}}
  end

  @doc "Registers an inbound client stream."
  @spec open_stream(t(), term()) :: t()
  def open_stream(%__MODULE__{} = engine, stream_id) do
    if Map.has_key?(engine.in_buf, stream_id) do
      engine
    else
      %{engine | in_buf: Map.put(engine.in_buf, stream_id, @empty_stream_buf)}
    end
  end

  @doc "Drops state and byte accounting for a closed inbound stream."
  @spec close_stream(t(), term()) :: t()
  def close_stream(%__MODULE__{} = engine, stream_id) do
    case Map.pop(engine.in_buf, stream_id) do
      {nil, _bufs} ->
        engine

      {{_chunks, size, _needed}, rest_bufs} ->
        %{engine | in_buf: rest_bufs, in_buf_bytes: max(0, engine.in_buf_bytes - size)}
    end
  end

  @doc """
  Decodes inbound stream bytes into Phoenix frames (handling any pre-join
  `:auth` frame first) and dispatches them through `socket.handle_in/2`.
  """
  @spec handle_in(t(), term(), binary()) :: {t(), [action()]}
  def handle_in(%__MODULE__{closing: true} = engine, _stream_id, _data), do: {engine, []}

  def handle_in(%__MODULE__{socket_state: nil, pending_connect: nil} = engine, _stream_id, _data),
    do: {engine, []}

  def handle_in(%__MODULE__{} = engine, _stream_id, <<>>), do: {engine, []}

  def handle_in(%__MODULE__{} = engine, stream_id, data) when is_binary(data) do
    {prev_chunks, prev_size, prev_needed} = Map.get(engine.in_buf, stream_id, @empty_stream_buf)
    data_size = byte_size(data)

    if engine.in_buf_bytes + data_size > engine.max_in_buf_bytes do
      fail_inbound(engine, stream_id, prev_size, 1009, "inbound buffer exceeded")
    else
      accumulate_and_decode(
        engine,
        stream_id,
        prev_chunks,
        prev_size,
        prev_needed,
        data,
        data_size
      )
    end
  end

  @doc """
  Routes an inbound RFC 9297 WebTransport datagram through `socket.handle_in/2`.
  """
  @spec handle_datagram(t(), binary()) :: {t(), [action()]}
  def handle_datagram(%__MODULE__{closing: true} = engine, _data), do: {engine, []}
  def handle_datagram(%__MODULE__{socket_state: nil} = engine, _data), do: {engine, []}

  def handle_datagram(%__MODULE__{} = engine, data) when is_binary(data) do
    if byte_size(data) > engine.max_frame_size do
      {%{engine | closing: true}, [{:close_session, 1009, "datagram too large"}]}
    else
      frame = Lanes.decode_datagram(data)
      dispatch_frames(engine, [frame], [])
    end
  end

  @doc """
  Routes an Erlang message through `socket.handle_info/2` and normalizes
  pushes and 3/4/5-tuple `:stop` returns.
  """
  @spec handle_info(t(), term()) :: {t(), [action()]}
  def handle_info(%__MODULE__{closing: true} = engine, _message), do: {engine, []}

  def handle_info(%__MODULE__{socket_state: nil} = engine, _message), do: {engine, []}

  def handle_info(%__MODULE__{socket: socket, socket_state: socket_state} = engine, message) do
    case socket.handle_info(message, socket_state) do
      {:ok, next_socket_state} ->
        {%{engine | socket_state: next_socket_state}, []}

      {:push, push, next_socket_state} ->
        {%{engine | socket_state: next_socket_state}, push_actions(push)}

      stop_tuple ->
        handle_stop_result(engine, stop_tuple)
    end
  end

  @doc """
  Initiates a graceful shutdown drain (`1012` + `:drain_session`), invoking
  `socket.handle_info(:socket_drain, ...)` when initialized.
  """
  @spec drain(t()) :: {t(), [action()]}
  def drain(%__MODULE__{closing: true} = engine), do: {engine, []}

  def drain(%__MODULE__{socket_state: nil} = engine) do
    {%{engine | closing: true, pending_connect: nil},
     [:drain_session, {:close_session, 1012, "service restart"}]}
  end

  def drain(%__MODULE__{} = engine) do
    case handle_info(engine, :socket_drain) do
      {%__MODULE__{closing: true} = next_engine, actions} ->
        {next_engine, actions}

      {next_engine, actions} ->
        {%{next_engine | closing: true},
         actions ++ [:drain_session, {:close_session, 1012, "service restart"}]}
    end
  end

  @doc "Calls `socket.terminate/2` idempotently when the session stops."
  @spec terminate(t(), term()) :: t()
  def terminate(%__MODULE__{terminated?: true} = engine, _reason), do: engine

  def terminate(%__MODULE__{socket_state: nil} = engine, _reason),
    do: %{engine | terminated?: true, pending_connect: nil}

  def terminate(%__MODULE__{socket: socket, socket_state: socket_state} = engine, reason) do
    socket.terminate(normalize_reason(reason), socket_state)

    %{
      engine
      | socket_state: nil,
        pending_connect: nil,
        terminated?: true,
        in_buf: %{},
        in_buf_bytes: 0
    }
  end

  # -- Connect & auth helpers ------------------------------------------------

  defp apply_route(engine, route) do
    %{
      engine
      | endpoint: route.endpoint,
        socket: route.socket,
        path: route.mount_path,
        socket_opts: route.socket_opts,
        max_lanes: route.max_lanes || engine.max_lanes,
        max_frame_size: route.max_frame_size || engine.max_frame_size,
        max_in_buf_bytes: route.max_in_buf_bytes || engine.max_in_buf_bytes
    }
  end

  defp match_route(routes, %URI{path: parsed_path} = parsed_uri) do
    case Router.match(routes, parsed_uri) do
      {:ok, route, params} ->
        {:ok, route, params}

      :error ->
        {:error, 404, {:path, parsed_path || "/"}}
    end
  end

  defp resolve_header_auth(headers, params, socket_opts) do
    case ConnectInfo.extract_normalized_header_auth_token(headers) do
      {:ok, token} ->
        {:ok, {:token, token}}

      :error ->
        {:error, 400, :invalid_auth_token}

      :none ->
        auth_opt = Keyword.get(socket_opts, :auth_token, false)

        if auth_opt == :required or (auth_opt && Map.get(params, "wt_auth") == "1") do
          {:ok, {:defer, auth_opt}}
        else
          {:ok, {:token, nil}}
        end
    end
  end

  defp complete_or_defer_connect(engine, req, params, {:defer, auth_opt}) do
    {:ok, %{engine | pending_connect: %{req: req, params: params, auth_mode: auth_opt}}}
  end

  defp complete_or_defer_connect(engine, req, params, {:token, token}) do
    case do_socket_connect(engine, req, params, token) do
      {:ok, next_engine} -> {:ok, next_engine}
      :error -> {:error, 403, :socket_refused}
      {:error, reason} -> {:error, 403, reason}
    end
  end

  defp do_socket_connect(engine, req, params, auth_token) do
    config = %{
      endpoint: engine.endpoint,
      transport: :webtransport,
      options: engine.socket_opts,
      params: params,
      connect_info: ConnectInfo.build(req, engine.socket_opts, auth_token)
    }

    case engine.socket.connect(config) do
      {:ok, socket_state} -> {:ok, %{engine | socket_state: socket_state, pending_connect: nil}}
      :error -> :error
      {:error, _reason} = err -> err
    end
  end

  # -- Frame decoding & dispatch ---------------------------------------------

  # Fast path: stream buffer is empty, so decode directly without list wrapping.
  defp accumulate_and_decode(engine, stream_id, [], 0, nil, data, _data_size) do
    decode_and_process(engine, stream_id, data, 0)
  end

  # Accumulating body chunks of a validated frame: O(1) prepend until complete.
  defp accumulate_and_decode(engine, stream_id, prev_chunks, prev_size, needed, data, data_size)
       when is_integer(needed) do
    new_size = prev_size + data_size
    new_chunks = [data | prev_chunks]

    if new_size < needed do
      engine = %{
        engine
        | in_buf: Map.put(engine.in_buf, stream_id, {new_chunks, new_size, needed}),
          in_buf_bytes: engine.in_buf_bytes + data_size
      }

      {engine, []}
    else
      buffer = new_chunks |> Enum.reverse() |> IO.iodata_to_binary()
      decode_and_process(engine, stream_id, buffer, prev_size)
    end
  end

  # Previous buffer held 1..4 header bytes (needed == nil): validate the 5-byte
  # header before flattening large body chunks.
  defp accumulate_and_decode(engine, stream_id, prev_chunks, prev_size, nil, data, data_size) do
    prefix_need = 5 - prev_size
    new_size = prev_size + data_size

    if data_size < prefix_need do
      tiny = IO.iodata_to_binary([Enum.reverse(prev_chunks), data])
      validate_partial_header(engine, stream_id, prev_size, tiny)
    else
      <<head_part::binary-size(^prefix_need), _::binary>> = data
      header = IO.iodata_to_binary([Enum.reverse(prev_chunks), head_part])

      case Frame.validate_header(header, engine.max_frame_size) do
        {:ok, needed} when new_size < needed ->
          engine = %{
            engine
            | in_buf: Map.put(engine.in_buf, stream_id, {[data | prev_chunks], new_size, needed}),
              in_buf_bytes: engine.in_buf_bytes + data_size
          }

          {engine, []}

        {:ok, _needed} ->
          buffer = [data | prev_chunks] |> Enum.reverse() |> IO.iodata_to_binary()
          decode_and_process(engine, stream_id, buffer, prev_size)

        {:error, reason} ->
          fail_decode_error(engine, stream_id, prev_size, reason)
      end
    end
  end

  defp validate_partial_header(engine, stream_id, prev_size, tiny) do
    case Frame.validate_header(tiny, engine.max_frame_size) do
      :more ->
        next_bytes = engine.in_buf_bytes - prev_size + byte_size(tiny)

        engine = %{
          engine
          | in_buf: Map.put(engine.in_buf, stream_id, {[tiny], byte_size(tiny), nil}),
            in_buf_bytes: next_bytes
        }

        {engine, []}

      {:error, reason} ->
        fail_decode_error(engine, stream_id, prev_size, reason)
    end
  end

  defp decode_and_process(engine, stream_id, buffer, prev_size) do
    case Frame.decode(buffer, max_frame_size: engine.max_frame_size) do
      {:ok, frames, rest} ->
        commit_decoded(engine, stream_id, prev_size, frames, rest)

      {:error, reason} ->
        fail_decode_error(engine, stream_id, prev_size, reason)
    end
  end

  defp fail_decode_error(engine, stream_id, prev_size, {:frame_too_large, _size, _max}) do
    fail_inbound(engine, stream_id, prev_size, 1009, "frame too large")
  end

  defp fail_decode_error(engine, stream_id, prev_size, _reason) do
    fail_inbound(engine, stream_id, prev_size, 1002, "protocol error")
  end

  defp commit_decoded(engine, stream_id, prev_size, frames, rest) do
    rest_size = byte_size(rest)
    next_bytes = engine.in_buf_bytes - prev_size + rest_size

    if next_bytes > engine.max_in_buf_bytes do
      fail_inbound(engine, stream_id, prev_size, 1009, "inbound buffer exceeded")
    else
      stream_buf = stream_buf_from_rest(rest, rest_size)

      engine = %{
        engine
        | in_buf: Map.put(engine.in_buf, stream_id, stream_buf),
          in_buf_bytes: next_bytes
      }

      handle_decoded_frames(engine, frames)
    end
  end

  defp stream_buf_from_rest(<<>>, 0), do: @empty_stream_buf

  defp stream_buf_from_rest(<<len::32, _type::8, _::binary>> = rest, rest_size),
    do: {[rest], rest_size, len + 4}

  defp stream_buf_from_rest(rest, rest_size), do: {[rest], rest_size, nil}

  defp fail_inbound(engine, stream_id, prev_size, code, msg) do
    engine = drop_stream_buffer(engine, stream_id, prev_size)
    {%{engine | closing: true}, [{:close_session, code, msg}]}
  end

  defp handle_decoded_frames(engine, []), do: {engine, []}

  defp handle_decoded_frames(%{pending_connect: %{} = pending} = engine, [first | rest]) do
    case resolve_pending_auth(engine, pending, first) do
      {:ok, next_engine, remaining_frames} ->
        dispatch_frames(next_engine, remaining_frames ++ rest, [])

      {:error, code, reason} ->
        {%{engine | closing: true, pending_connect: nil}, [{:close_session, code, reason}]}
    end
  end

  defp handle_decoded_frames(engine, frames), do: dispatch_frames(engine, frames, [])

  defp resolve_pending_auth(engine, pending, {:auth, raw_payload}) do
    case ConnectInfo.decode_auth_token(raw_payload, allow_raw: true) do
      {:ok, token} -> connect_and_init_deferred(engine, pending, token, [])
      :error -> {:error, 1008, "invalid auth token"}
    end
  end

  defp resolve_pending_auth(_engine, %{auth_mode: :required}, _frame),
    do: {:error, 1008, "auth token required"}

  defp resolve_pending_auth(engine, pending, frame) do
    if Map.get(pending.params, "wt_auth") == "1" do
      {:error, 1008, "auth token required"}
    else
      connect_and_init_deferred(engine, pending, nil, [frame])
    end
  end

  defp connect_and_init_deferred(engine, pending, token, prepended_frames) do
    with {:ok, connected} <- do_socket_connect(engine, pending.req, pending.params, token),
         {:ok, initialized} <- init_socket(connected) do
      {:ok, initialized, prepended_frames}
    else
      _ -> {:error, 1008, "authentication failed"}
    end
  end

  defp dispatch_frames(engine, [], acc), do: {engine, Enum.reverse(acc)}

  defp dispatch_frames(%__MODULE__{closing: true} = engine, _frames, acc),
    do: {engine, Enum.reverse(acc)}

  defp dispatch_frames(engine, [{:auth, _payload} | rest], acc),
    do: dispatch_frames(engine, rest, acc)

  defp dispatch_frames(
         %__MODULE__{socket: socket, socket_state: socket_state} = engine,
         [{type, payload} | rest],
         acc
       ) do
    case socket.handle_in({payload, opcode: type}, socket_state) do
      {:ok, next_socket_state} ->
        dispatch_frames(%{engine | socket_state: next_socket_state}, rest, acc)

      {:reply, _status, push, next_socket_state} ->
        actions = push_actions(push)
        next_acc = Enum.reverse(actions) ++ acc
        dispatch_frames(%{engine | socket_state: next_socket_state}, rest, next_acc)

      stop_tuple ->
        {next_engine, stop_actions} = handle_stop_result(engine, stop_tuple)
        {next_engine, Enum.reverse(acc) ++ stop_actions}
    end
  end

  defp handle_stop_result(engine, {:stop, {:shutdown, :restart}, next_socket_state}) do
    {%{engine | socket_state: next_socket_state, closing: true},
     [:drain_session, {:close_session, 1012, "service restart"}]}
  end

  defp handle_stop_result(engine, {:stop, reason, next_socket_state}) do
    {code, msg} = close_for_stop_reason(reason)
    {%{engine | socket_state: next_socket_state, closing: true}, [{:close_session, code, msg}]}
  end

  defp handle_stop_result(engine, {:stop, _reason, close_detail, next_socket_state}) do
    {code, msg} = parse_close_detail(close_detail)
    {%{engine | socket_state: next_socket_state, closing: true}, [{:close_session, code, msg}]}
  end

  defp handle_stop_result(engine, {:stop, _reason, close_detail, pushes, next_socket_state}) do
    {code, msg} = parse_close_detail(close_detail)
    actions = Enum.reverse([{:close_session, code, msg} | Enum.reverse(push_actions(pushes))])
    {%{engine | socket_state: next_socket_state, closing: true}, actions}
  end

  defp push_actions(push_or_list) do
    push_or_list
    |> Lanes.frames_for_pushes()
    |> Enum.map(fn
      {:barrier, 0, frame, wait_lanes} -> {:push_barrier, 0, frame, wait_lanes}
      {:datagram, frame} -> {:push_datagram, frame}
      {lane, frame} -> {:push, lane, frame}
    end)
  end

  defp emit_connect_telemetry(result, status, path) do
    :telemetry.execute(
      [:phoenix_wtransport, :session, :connect],
      %{count: 1},
      %{result: result, status: status, path: path}
    )
  end

  defp close_for_stop_reason({:shutdown, :disconnected}), do: {1001, "disconnected"}
  defp close_for_stop_reason(_reason), do: {1000, ""}

  defp parse_close_detail(code) when is_integer(code) and code >= 0, do: {code, ""}
  defp parse_close_detail({code, nil}) when is_integer(code) and code >= 0, do: {code, ""}

  defp parse_close_detail({code, detail})
       when is_integer(code) and code >= 0 and is_binary(detail),
       do: {code, detail}

  defp parse_close_detail(_other), do: {1000, ""}

  defp check_protocol(nil), do: {:error, 400, {:protocol, :missing}}

  defp check_protocol(protocol) when is_binary(protocol) do
    if String.downcase(protocol) == "webtransport",
      do: :ok,
      else: {:error, 400, {:protocol, protocol}}
  end

  defp drop_stream_buffer(engine, stream_id, prev_size) do
    %{
      engine
      | in_buf: Map.delete(engine.in_buf, stream_id),
        in_buf_bytes: max(0, engine.in_buf_bytes - prev_size)
    }
  end

  defp normalize_reason({:closed, _code, _msg}), do: :closed
  defp normalize_reason(:closed_abruptly), do: :closed
  defp normalize_reason(:stop), do: :shutdown
  defp normalize_reason({:crash, _class, reason}), do: reason
  defp normalize_reason(reason), do: reason
end
