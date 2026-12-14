defmodule PhoenixWebTransport.Quic.Session do
  @moduledoc """
  One WebTransport session on `erlang_quic`, driving a `Phoenix.Socket.Transport`
  via `PhoenixWebTransport.SessionEngine` and `PhoenixWebTransport.LaneScheduler`.

  The process is the HTTP/3 connection's owner, so it receives the extended
  CONNECT request, the claimed WebTransport streams, datagrams, and the CONNECT
  stream's capsules. It is also the Phoenix transport pid, so channel pushes
  arrive here as messages and go out on QUIC streams, one per lane slot, with
  RFC 9218 urgency caching and congestion-aware watermark pacing.
  """

  use GenServer

  require Logger

  alias PhoenixWebTransport.{Frame, Lanes, LaneScheduler, MemoryBudget, SessionEngine}

  @wt_stream 0x54
  @wt_session_gone 0x170D7B68
  @capsule_close_session 0x2843
  @capsule_drain_session 0x78AE
  @max_capsule_buf 65_536
  @close_grace_ms 150
  @default_auth_timeout_ms 5_000
  @chunk 65_536
  @backoff_ms {2, 5, 10, 20, 50}

  defstruct qc: nil,
            h3: nil,
            h3_mon: nil,
            engine: nil,
            scheduler: nil,
            budget: nil,
            session_id: nil,
            stream_headers: %{},
            capsule_buf: <<>>,
            lanes: %{},
            last_urgency: %{},
            slot_seq: %{},
            pending_slots: %{},
            waiting_control_open: false,
            retry: nil,
            retry_step: 0,
            auth_timeout_ms: @default_auth_timeout_ms,
            auth_timer: nil,
            started_at: nil,
            stop_emitted?: false,
            closing: false,
            close_sent?: false,
            close_timer: nil

  @doc """
  Options accepted by this listener. `:memory_budget` is a
  `PhoenixWebTransport.MemoryBudget` tuple shared by every session on this
  listener (see `PhoenixWebTransport.Supervisor`).
  """
  @spec options(keyword()) :: keyword()
  def options(opts) do
    Keyword.take(opts, [
      :endpoint,
      :socket,
      :sockets,
      :routes,
      :path,
      :check_origin,
      :connect_info,
      :auth_token,
      :auth_timeout_ms,
      :code_reloader,
      :registry,
      :max_lanes,
      :max_frame_size,
      :max_in_buf_bytes,
      :max_client_streams,
      :max_parked_bytes,
      :max_lane_bytes,
      :max_outbound_frame_bytes,
      :memory_budget,
      :overflow,
      :bulk_threshold_bytes,
      :soft_send_queue_bytes,
      :idle_reclaim_ms,
      :socket_opts
    ])
  end

  @doc "Child specification for starting a session under a `DynamicSupervisor`."
  @spec child_spec({pid(), keyword()}) :: Supervisor.child_spec()
  def child_spec({quic_conn, opts}) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [{quic_conn, opts}]},
      restart: :temporary,
      shutdown: 5_000
    }
  end

  @doc "Starts a supervised WebTransport session process linked to its supervisor."
  @spec start_link({pid(), keyword()}) :: GenServer.on_start()
  def start_link({quic_conn, opts}), do: GenServer.start_link(__MODULE__, {quic_conn, opts})

  @doc "Starts an unlinked WebTransport session process."
  @spec start(pid(), keyword()) :: GenServer.on_start()
  def start(quic_conn, opts), do: GenServer.start(__MODULE__, {quic_conn, opts})

  @doc "Returns runtime diagnostics for a live `Quic.Session`."
  @spec session_info(GenServer.server()) :: {:ok, map()} | {:error, term()}
  def session_info(session), do: GenServer.call(session, :session_info)

  @doc "Returns QUIC path metrics (`:quic.get_path_stats/1`) for the session."
  @spec path_stats(GenServer.server()) :: {:ok, map()} | {:error, term()}
  def path_stats(session), do: GenServer.call(session, :path_stats)

  @doc "Switches the QUIC congestion control algorithm (`:bbr | :cubic | :newreno`)."
  @spec set_congestion_control(GenServer.server(), :bbr | :cubic | :newreno) ::
          :ok | {:error, term()}
  def set_congestion_control(session, algorithm) when algorithm in [:bbr, :cubic, :newreno] do
    GenServer.call(session, {:set_congestion_control, algorithm})
  end

  @doc "Sets an opt-in send deadline (`:quic.set_stream_deadline/4`) on a lane or slot."
  @spec set_stream_deadline(GenServer.server(), non_neg_integer(), pos_integer(), keyword()) ::
          :ok | {:error, term()}
  def set_stream_deadline(session, lane_or_slot, timeout_ms, opts \\ [])
      when is_integer(lane_or_slot) and lane_or_slot >= 0 and is_integer(timeout_ms) and
             timeout_ms > 0 do
    GenServer.call(session, {:set_stream_deadline, lane_or_slot, timeout_ms, opts})
  end

  @doc "Sends an opt-in RFC 9297 datagram (falling back to control lane 0 if needed)."
  @spec send_datagram(GenServer.server(), iodata(), keyword()) :: :ok
  def send_datagram(session, payload, opts \\ []) do
    type = Keyword.get(opts, :type, :binary)
    send(session, {:phoenix_wt_datagram, type, IO.iodata_to_binary(payload)})
    :ok
  end

  @impl true
  def init({qc, opts}) do
    if registry = Keyword.get(opts, :registry) do
      Registry.register(registry, :sessions, %{})
    end

    {:ok,
     %__MODULE__{
       qc: qc,
       engine: SessionEngine.new(opts),
       scheduler: LaneScheduler.new(opts),
       budget: Keyword.get(opts, :memory_budget),
       auth_timeout_ms: Keyword.get(opts, :auth_timeout_ms, @default_auth_timeout_ms),
       started_at: System.monotonic_time()
     }}
  end

  # -- Runtime control calls -------------------------------------------------

  @impl true
  def handle_call(:session_info, _from, state) do
    send_queue = safe_send_queue_info(state.qc)
    datagrams? = state.h3 != nil and safe_h3_datagrams_enabled?(state.h3)

    max_dgram =
      if datagrams? and state.session_id != nil do
        safe_max_datagram_size(state.h3, state.session_id)
      else
        0
      end

    info = %{
      session_id: state.session_id,
      path: state.engine.path,
      endpoint: state.engine.endpoint,
      socket: state.engine.socket,
      lanes: map_size(state.lanes),
      open_slots: Map.keys(state.lanes),
      parked_bytes: state.scheduler.parked_bytes,
      lane_bytes: LaneScheduler.lane_bytes(state.scheduler),
      in_buf_bytes: state.engine.in_buf_bytes,
      datagrams_enabled?: datagrams?,
      max_datagram_size: max_dgram,
      send_queue_info: send_queue,
      closing?: state.closing
    }

    {:reply, {:ok, info}, state}
  end

  def handle_call(:path_stats, _from, state) do
    reply =
      try do
        :quic.get_path_stats(state.qc)
      catch
        _, reason -> {:error, reason}
      end

    {:reply, reply, state}
  end

  def handle_call({:set_congestion_control, algorithm}, _from, state) do
    reply =
      try do
        :quic.set_congestion_control(state.qc, algorithm)
      catch
        _, reason -> {:error, reason}
      end

    {:reply, reply, state}
  end

  def handle_call({:set_stream_deadline, lane_or_slot, timeout_ms, opts}, _from, state) do
    slot = resolve_slot_for_deadline(state, lane_or_slot)

    reply =
      case Map.fetch(state.lanes, slot) do
        {:ok, stream_id} ->
          deadline_opts = opts |> Map.new() |> Map.put_new(:action, :reset)
          safe_set_stream_deadline(state.qc, stream_id, timeout_ms, deadline_opts)

        :error ->
          {:error, :lane_not_open}
      end

    {:reply, reply, state}
  end

  # -- HTTP/3 events ---------------------------------------------------------

  @impl true
  def handle_info({:quic_h3, h3, :connected}, state), do: {:noreply, track_h3(state, h3)}

  def handle_info(
        {:quic_h3, h3, {:request, sid, "CONNECT", path, headers}},
        %{session_id: nil} = state
      ) do
    state = track_h3(state, h3)

    req = %{
      path: path,
      headers: headers,
      peer_data: peer_data(state.qc)
    }

    case SessionEngine.connect(state.engine, req) do
      {:ok, engine} ->
        :ok = :quic_h3.send_response(h3, sid, 200, [])
        {:ok, engine} = SessionEngine.init_socket(engine)
        state = %{state | session_id: sid, engine: engine} |> maybe_start_auth_timer()
        open_initial_control_lane(state)

      {:error, status, reason} ->
        Logger.info("webtransport connect refused: #{inspect(reason)}")
        :quic_h3.respond(h3, sid, status, [], <<>>)
        {:noreply, state}
    end
  end

  def handle_info({:quic_h3, h3, {:request, sid, _method, _path, _headers}}, state) do
    :quic_h3.respond(h3, sid, 404, [], <<>>)
    {:noreply, track_h3(state, h3)}
  end

  # Claimed WebTransport streams from the client (bit 0 == 0): the first varint
  # is the session id, then length-prefixed frames.
  def handle_info({:quic_h3, _h3, {:stream_type_open, _dir, stream_id, _type}}, state)
      when rem(stream_id, 2) == 0 do
    if admit_client_stream?(state, stream_id) do
      {:noreply, put_in(state.stream_headers[stream_id], <<>>)}
    else
      :quic.reset_stream(state.qc, stream_id, @wt_session_gone)
      {:noreply, state}
    end
  end

  def handle_info({:quic_h3, _h3, {:stream_type_open, _dir, _stream_id, _type}}, state) do
    {:noreply, state}
  end

  def handle_info({:quic_h3, _h3, {:stream_type_data, _dir, stream_id, data, fin}}, state)
      when rem(stream_id, 2) == 0 do
    if state.closing or state.session_id == nil do
      {:noreply, state}
    else
      handle_client_stream_data(state, stream_id, data, fin)
    end
  end

  def handle_info({:quic_h3, _h3, {:stream_type_data, _dir, _stream_id, _data, _fin}}, state) do
    {:noreply, state}
  end

  def handle_info({:quic_h3, _h3, {:stream_type_closed, _dir, stream_id}}, state) do
    state = %{
      state
      | stream_headers: Map.delete(state.stream_headers, stream_id),
        engine: SessionEngine.close_stream(state.engine, stream_id)
    }

    {:noreply, state}
  end

  def handle_info(
        {:quic_h3, _h3, {:stream_type_stop_sending, :uni, stream_id, _code}},
        state
      ) do
    {:noreply, handle_uni_stream_closed(state, stream_id, "control stream stopped")}
  end

  def handle_info({:quic_h3, _h3, {event, _dir, stream_id, _code}}, state)
      when event in [:stream_type_reset, :stream_type_stop_sending] do
    {:noreply, drop_stream_state(state, stream_id)}
  end

  def handle_info({:quic_h3, _h3, {:streams_available, :uni}}, state) do
    {:noreply, maybe_open_control_and_drain(state)}
  end

  def handle_info({:quic_h3, _h3, {:datagram, sid, payload}}, %{session_id: sid} = state) do
    if state.closing do
      {:noreply, state}
    else
      :telemetry.execute(
        [:phoenix_wtransport, :datagram, :receive],
        %{bytes: byte_size(payload)},
        %{backend: :quic}
      )

      {engine, actions} = SessionEngine.handle_datagram(state.engine, payload)
      {:noreply, execute_actions(%{state | engine: engine}, actions)}
    end
  end

  def handle_info({:quic_h3, _h3, {:datagram, _other_sid, _payload}}, state),
    do: {:noreply, state}

  def handle_info({tag, _conn, {:stream_deadline, stream_id}}, state)
      when tag in [:quic, :quic_h3] do
    case find_lane_by_stream(state.lanes, stream_id) do
      nil ->
        {:noreply, state}

      0 ->
        {:noreply, close_session(state, 1001, "control stream deadline expired")}

      slot ->
        emit_lane_fallback(:deadline)
        {:noreply, clear_slot_state(state, slot)}
    end
  end

  # Capsules on the CONNECT stream: CLOSE_WEBTRANSPORT_SESSION or DRAIN
  # end the session; fin on the stream does too.
  def handle_info({:quic_h3, _h3, {:data, sid, data, fin}}, %{session_id: sid} = state) do
    handle_connect_capsules(state, data, fin)
  end

  def handle_info(:retry_parked, state), do: {:noreply, retry_parked(state)}
  def handle_info(:auth_timeout, %{closing: true} = state), do: {:noreply, state}

  def handle_info(:auth_timeout, state) do
    state = %{state | auth_timer: nil}

    if SessionEngine.awaiting_auth?(state.engine) do
      :telemetry.execute(
        [:phoenix_wtransport, :session, :auth_timeout],
        %{count: 1},
        %{path: state.engine.path}
      )

      {:noreply, close_session(state, 1008, "auth timeout")}
    else
      {:noreply, state}
    end
  end

  def handle_info(:close_grace_timeout, state), do: {:stop, :normal, state}

  def handle_info({:DOWN, mon_ref, :process, _pid, _reason}, %{h3_mon: mon_ref} = state) do
    {:stop, :normal, %{state | h3: nil, h3_mon: nil}}
  end

  def handle_info({:quic_h3, _h3, :closed}, state), do: {:stop, :normal, state}
  def handle_info({:quic_h3, _h3, {:closed, _reason}}, state), do: {:stop, :normal, state}
  def handle_info({:quic_h3, _h3, _other}, state), do: {:noreply, state}

  # -- Shutdown draining & Phoenix socket messages ---------------------------

  def handle_info(:phoenix_wt_drain, %{closing: true} = state), do: {:noreply, state}

  def handle_info(:phoenix_wt_drain, state) do
    {engine, actions} = SessionEngine.drain(state.engine)
    {:noreply, execute_actions(%{state | engine: engine}, actions)}
  end

  def handle_info({:phoenix_wt_datagram, _type, _payload}, %{closing: true} = state),
    do: {:noreply, state}

  def handle_info({:phoenix_wt_datagram, type, payload}, state)
      when type in [:text, :binary] and is_binary(payload) do
    {:noreply, send_datagram_or_fallback(state, {type, payload})}
  end

  def handle_info(_message, %{closing: true} = state), do: {:noreply, state}

  def handle_info(message, %{engine: %{socket_state: socket_state}} = state)
      when socket_state != nil do
    {engine, actions} = SessionEngine.handle_info(state.engine, message)
    {:noreply, execute_actions(%{state | engine: engine}, actions)}
  end

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    cancel_timer(state.retry)
    cancel_timer(state.auth_timer)
    cancel_timer(state.close_timer)
    demonitor_h3(state.h3_mon)
    MemoryBudget.release(state.budget, state.scheduler.parked_bytes)
    emit_stop_telemetry(state, 1000)
    _engine = SessionEngine.terminate(state.engine, :closed)
    if state.session_id, do: :quic.safe_close(state.qc)
    :ok
  end

  # -- Connect & inbound helpers ---------------------------------------------

  defp open_initial_control_lane(state) do
    case ensure_lane(state, Lanes.control()) do
      {:ok, 0, header_chunks, state} ->
        enqueue_initial_control_header(state, header_chunks)

      {:defer_control, state} ->
        {:noreply, state}

      {:error, reason, state} ->
        Logger.info("webtransport control lane failed (#{inspect(reason)}), closing session")
        {:noreply, close_session(state, 1011, "control stream failed")}
    end
  end

  defp enqueue_initial_control_header(state, header_chunks) do
    header_bytes = chunk_bytes(header_chunks)

    with :ok <- reserve_budget(state, header_bytes),
         {:ok, scheduler} <- LaneScheduler.enqueue(state.scheduler, 0, header_chunks, 1) do
      {:noreply, drain_slot(%{state | scheduler: scheduler}, 0, false)}
    else
      :deny ->
        {:noreply, close_budget_exceeded(state, 0, header_bytes)}

      {:overflow, :close_session, scheduler} ->
        MemoryBudget.release(state.budget, header_bytes)
        {:noreply, close_session(%{state | scheduler: scheduler}, 1008, "send buffer exceeded")}

      {:overflow, {:frame_too_large, size, _max}, scheduler} ->
        MemoryBudget.release(state.budget, header_bytes)
        {:noreply, close_frame_too_large(%{state | scheduler: scheduler}, 0, size)}
    end
  end

  defp track_h3(%{h3: h3} = state, h3) when h3 != nil, do: state

  defp track_h3(state, h3) when is_pid(h3) do
    demonitor_h3(state.h3_mon)
    %{state | h3: h3, h3_mon: Process.monitor(h3)}
  end

  defp demonitor_h3(nil), do: :ok
  defp demonitor_h3(ref), do: Process.demonitor(ref, [:flush])

  defp peer_data(qc) do
    case :quic.peername(qc) do
      {:ok, {address, port}} -> %{address: address, port: port, ssl_cert: nil}
      _ -> nil
    end
  end

  defp handle_client_stream_data(state, stream_id, data, fin) do
    {engine_ready?, rest_data, state} = resolve_stream_header(state, stream_id, data, fin)
    state = dispatch_inbound_bytes(state, stream_id, engine_ready?, rest_data)

    if fin do
      {:noreply,
       %{
         state
         | stream_headers: Map.delete(state.stream_headers, stream_id),
           engine: SessionEngine.close_stream(state.engine, stream_id)
       }}
    else
      {:noreply, state}
    end
  end

  defp resolve_stream_header(state, stream_id, data, fin) do
    case Map.fetch(state.stream_headers, stream_id) do
      {:ok, buf} ->
        strip_session_id(state, stream_id, buf <> data, fin)

      :error ->
        handle_unbuffered_stream_chunk(state, stream_id, data, fin)
    end
  end

  defp handle_unbuffered_stream_chunk(state, stream_id, data, fin) do
    cond do
      Map.has_key?(state.engine.in_buf, stream_id) ->
        {true, data, state}

      admit_client_stream?(state, stream_id) ->
        strip_session_id(state, stream_id, data, fin)

      true ->
        :quic.reset_stream(state.qc, stream_id, @wt_session_gone)
        {false, <<>>, state}
    end
  end

  defp admit_client_stream?(state, stream_id) do
    Map.has_key?(state.stream_headers, stream_id) or
      SessionEngine.admit_stream?(state.engine, stream_id, map_size(state.stream_headers))
  end

  defp maybe_start_auth_timer(%{engine: engine, auth_timeout_ms: timeout} = state)
       when is_integer(timeout) and timeout > 0 do
    if SessionEngine.awaiting_auth?(engine) do
      %{state | auth_timer: Process.send_after(self(), :auth_timeout, timeout)}
    else
      state
    end
  end

  defp maybe_start_auth_timer(state), do: state

  defp maybe_cancel_auth_timer(%{auth_timer: nil} = state), do: state

  defp maybe_cancel_auth_timer(%{engine: engine, auth_timer: ref} = state) do
    if SessionEngine.awaiting_auth?(engine) do
      state
    else
      cancel_timer(ref)
      %{state | auth_timer: nil}
    end
  end

  defp dispatch_inbound_bytes(state, stream_id, true, rest_data) when rest_data != <<>> do
    {engine, actions} = SessionEngine.handle_in(state.engine, stream_id, rest_data)

    %{state | engine: engine}
    |> maybe_cancel_auth_timer()
    |> execute_actions(actions)
  end

  defp dispatch_inbound_bytes(state, _stream_id, _ready?, _rest_data), do: state

  defp strip_session_id(state, stream_id, buf, fin) do
    case varint(buf) do
      {:ok, sid, rest} when sid == state.session_id ->
        state = %{
          state
          | stream_headers: Map.delete(state.stream_headers, stream_id),
            engine: SessionEngine.open_stream(state.engine, stream_id)
        }

        {true, rest, state}

      {:ok, _other_sid, _rest} ->
        :quic.reset_stream(state.qc, stream_id, @wt_session_gone)
        {false, <<>>, %{state | stream_headers: Map.delete(state.stream_headers, stream_id)}}

      :more when byte_size(buf) > 8 ->
        {false, <<>>, close_session(state, 1002, "invalid stream header")}

      :more when fin ->
        {false, <<>>, %{state | stream_headers: Map.delete(state.stream_headers, stream_id)}}

      :more ->
        {false, <<>>, put_in(state.stream_headers[stream_id], buf)}
    end
  end

  defp varint(<<0::2, v::6, rest::binary>>), do: {:ok, v, rest}
  defp varint(<<1::2, v::14, rest::binary>>), do: {:ok, v, rest}
  defp varint(<<2::2, v::30, rest::binary>>), do: {:ok, v, rest}
  defp varint(<<3::2, v::62, rest::binary>>), do: {:ok, v, rest}
  defp varint(_), do: :more

  defp handle_connect_capsules(state, data, fin) do
    buf = state.capsule_buf <> data

    if byte_size(buf) > @max_capsule_buf do
      {:stop, :normal, state}
    else
      process_capsule_decode(decode_capsules(buf), state, fin)
    end
  end

  defp process_capsule_decode({:close, _rest}, state, _fin),
    do: {:stop, :normal, %{state | capsule_buf: <<>>}}

  defp process_capsule_decode({:more, _rest}, state, true),
    do: {:stop, :normal, %{state | capsule_buf: <<>>}}

  defp process_capsule_decode({:more, rest}, state, false),
    do: {:noreply, %{state | capsule_buf: rest}}

  defp process_capsule_decode({:error, _reason}, state, _fin),
    do: {:stop, :normal, %{state | capsule_buf: <<>>}}

  defp decode_capsules(<<>>), do: {:more, <<>>}

  defp decode_capsules(buf) do
    case :quic_h3_capsule.decode(buf) do
      {:ok, {type, _value, _rest}}
      when type in [@capsule_close_session, @capsule_drain_session] ->
        {:close, <<>>}

      {:ok, {_other_type, _value, rest}} ->
        decode_capsules(rest)

      {:more, _needed} ->
        {:more, buf}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # -- Action execution & outbound -------------------------------------------

  defp execute_actions(state, actions) do
    state = %{state | pending_slots: %{}}
    state = do_execute_actions(state, actions)
    %{state | pending_slots: %{}}
  end

  defp do_execute_actions(state, []), do: state
  defp do_execute_actions(%{closing: true} = state, _actions), do: state

  defp do_execute_actions(state, [{:push, lane, frame} | rest]) do
    state |> send_lane(lane, frame) |> do_execute_actions(rest)
  end

  defp do_execute_actions(state, [{:push_barrier, 0, {:text, control_json}, wait_lanes} | rest]) do
    wait_map = build_barrier_wait_map(state, wait_lanes)

    payload =
      if map_size(wait_map) > 0 do
        Lanes.encode_barrier(wait_map, control_json)
      else
        control_json
      end

    state |> send_lane(0, {:text, payload}) |> do_execute_actions(rest)
  end

  defp do_execute_actions(state, [{:push_datagram, frame} | rest]) do
    state |> send_datagram_or_fallback(frame) |> do_execute_actions(rest)
  end

  defp do_execute_actions(state, [:drain_session | rest]) do
    if state.h3 != nil and state.session_id != nil and not state.closing do
      capsule = IO.iodata_to_binary(:quic_h3_capsule.encode(@capsule_drain_session, <<>>))
      _ = safe_send_h3_data(state.h3, state.session_id, capsule, false)
    end

    do_execute_actions(state, rest)
  end

  defp do_execute_actions(state, [{:close_session, code, reason} | _rest]) do
    close_session(state, code, reason)
  end

  defp build_barrier_wait_map(state, wait_lanes) do
    Enum.reduce(wait_lanes, %{}, fn lane, acc ->
      slot = Map.get(state.pending_slots, lane, 0)
      seq = Map.get(state.slot_seq, slot, 0)

      if slot > 0 and seq > 0 do
        Map.put(acc, slot, seq)
      else
        acc
      end
    end)
  end

  defp send_datagram_or_fallback(state, {type, payload}) do
    wire = Lanes.encode_datagram(type, payload)

    if state.h3 != nil and state.session_id != nil and
         try_send_datagram(state.h3, state.session_id, wire) do
      :telemetry.execute(
        [:phoenix_wtransport, :datagram, :send],
        %{bytes: byte_size(wire)},
        %{result: :ok}
      )

      state
    else
      :telemetry.execute(
        [:phoenix_wtransport, :datagram, :send],
        %{bytes: byte_size(wire)},
        %{result: :fallback}
      )

      send_lane(state, 0, {type, payload})
    end
  end

  defp try_send_datagram(h3, sid, wire) when byte_size(wire) <= 65_535 do
    # `quic_h3:send_datagram/3` validates RFC 9297 enablement and live QUIC PMTU
    # internally, avoiding 2 extra synchronous gen_statem calls and stale MTU caches.
    :quic_h3.send_datagram(h3, sid, wire) == :ok
  catch
    :exit, _reason -> false
  end

  defp try_send_datagram(_h3, _sid, _wire), do: false

  defp close_session(%{closing: true} = state, _code, _reason), do: state

  defp close_session(state, code, reason) do
    cancel_timer(state.retry)
    cancel_timer(state.auth_timer)
    MemoryBudget.release(state.budget, state.scheduler.parked_bytes)
    emit_stop_telemetry(state, code)
    engine = SessionEngine.terminate(state.engine, {:closed, code, reason})
    reset_open_lanes(state)

    close_sent? = send_close_capsule(state, code, reason)

    timer =
      if close_sent? do
        Process.send_after(self(), :close_grace_timeout, @close_grace_ms)
      else
        send(self(), :close_grace_timeout)
        nil
      end

    %{
      state
      | engine: engine,
        scheduler: %{state.scheduler | queues: %{}, parked_bytes: 0},
        lanes: %{},
        last_urgency: %{},
        slot_seq: %{},
        closing: true,
        stop_emitted?: true,
        close_sent?: close_sent?,
        close_timer: timer,
        auth_timer: nil,
        retry: nil
    }
  end

  defp send_close_capsule(%{h3: h3, session_id: sid}, code, reason)
       when h3 != nil and sid != nil do
    payload = <<code::32, reason::binary>>
    capsule = IO.iodata_to_binary(:quic_h3_capsule.encode(@capsule_close_session, payload))
    safe_send_h3_data(h3, sid, capsule, true) == :ok
  end

  defp send_close_capsule(_state, _code, _reason), do: false

  defp safe_send_h3_data(h3, sid, data, fin) do
    :quic_h3.send_data(h3, sid, data, fin)
  catch
    :exit, _reason -> {:error, :closed}
  end

  defp reset_open_lanes(%{qc: qc, lanes: lanes}) do
    Enum.each(lanes, fn {_slot, stream_id} -> safe_reset_stream(qc, stream_id) end)
  end

  defp safe_reset_stream(qc, stream_id) do
    :quic.reset_stream(qc, stream_id, @wt_session_gone)
  catch
    _, _ -> :ok
  end

  defp send_lane(state, lane, {type, payload}) do
    payload_size = byte_size(payload)
    {slot, tier, scheduler} = LaneScheduler.slot_for(state.scheduler, lane, payload_size)
    state = %{state | scheduler: scheduler}

    # Check the per-frame cap before copying payload or opening a QUIC stream.
    if payload_size > state.scheduler.max_outbound_frame_bytes do
      close_frame_too_large(state, slot, payload_size)
    else
      urgency = Lanes.urgency(payload_size)
      frame_chunks = Frame.encode_chunks(type, payload, @chunk)
      frame_wire_bytes = payload_size + 5

      case ensure_lane(state, slot) do
        {:ok, target_slot, header_chunks, state} ->
          {all_chunks, added_bytes} =
            prepend_header_chunks(header_chunks, frame_chunks, frame_wire_bytes)

          outbound = %{
            lane: lane,
            target_slot: target_slot,
            tier: tier,
            chunks: all_chunks,
            added_bytes: added_bytes,
            payload_size: payload_size,
            urgency: urgency
          }

          do_enqueue_and_drain(state, outbound)

        {:defer_control, state} ->
          enqueue_deferred_control(state, frame_chunks, frame_wire_bytes, payload_size, urgency)

        {:error, reason, state} ->
          Logger.info(
            "webtransport lane #{slot}: stream open failed (#{inspect(reason)}), closing"
          )

          close_session(state, 1011, "stream open failed")
      end
    end
  end

  defp close_frame_too_large(state, target_slot, payload_size) do
    max = state.scheduler.max_outbound_frame_bytes

    :telemetry.execute(
      [:phoenix_wtransport, :session, :frame_too_large],
      %{bytes: payload_size, max_bytes: max},
      %{slot: target_slot}
    )

    Logger.warning(
      "webtransport: outbound frame of #{payload_size} bytes exceeds " <>
        "max_outbound_frame_bytes (#{max}); closing session"
    )

    close_session(state, 1009, "outbound frame too large")
  end

  defp close_budget_exceeded(state, target_slot, added_bytes) do
    :telemetry.execute(
      [:phoenix_wtransport, :session, :memory_budget_exceeded],
      %{bytes: added_bytes, used: MemoryBudget.used(state.budget)},
      %{slot: target_slot}
    )

    Logger.warning(
      "webtransport: shared memory budget exhausted " <>
        "(#{MemoryBudget.used(state.budget)}/#{MemoryBudget.limit(state.budget)} bytes); " <>
        "closing session instead of queueing #{added_bytes} more bytes"
    )

    close_session(state, 1013, "server send budget exhausted")
  end

  defp do_enqueue_and_drain(state, outbound) do
    case reserve_budget(state, outbound.added_bytes) do
      :deny ->
        close_budget_exceeded(state, outbound.target_slot, outbound.added_bytes)

      :ok ->
        enqueue_reserved(state, outbound, true)
    end
  end

  # Reserve `bytes` against the process-wide budget. `nil` budget always allows.
  defp reserve_budget(_state, 0), do: :ok
  defp reserve_budget(%{budget: nil}, _bytes), do: :ok
  defp reserve_budget(state, bytes), do: MemoryBudget.reserve(state.budget, bytes)

  defp enqueue_reserved(state, outbound, allow_retry?) do
    before_parked = state.scheduler.parked_bytes

    case LaneScheduler.enqueue(
           state.scheduler,
           outbound.target_slot,
           outbound.chunks,
           outbound.urgency,
           frame_bytes: outbound.payload_size
         ) do
      {:ok, scheduler} ->
        # If `:drop_oldest` evicted prior frames while admitting this one,
        # release the exact net delta of dropped bytes from the shared budget.
        dropped_bytes = before_parked + outbound.added_bytes - scheduler.parked_bytes
        if dropped_bytes > 0, do: MemoryBudget.release(state.budget, dropped_bytes)

        :telemetry.execute(
          [:phoenix_wtransport, :lane, :send],
          %{bytes: outbound.payload_size, urgency: outbound.urgency},
          %{slot: outbound.target_slot, tier: outbound.tier}
        )

        state = %{
          state
          | scheduler: scheduler,
            pending_slots: Map.put(state.pending_slots, outbound.lane, outbound.target_slot),
            slot_seq: Map.update(state.slot_seq, outbound.target_slot, 1, &(&1 + 1))
        }

        # `outbound.target_slot` was just enqueued with added_bytes > 0, so
        # `map_size(scheduler.queues) > 1` means another slot also has parked data.
        check_watermark? =
          outbound.target_slot != 0 and
            (outbound.tier == :bulk or map_size(scheduler.queues) > 1)

        drain_slot(state, outbound.target_slot, check_watermark?)

      {:overflow, :close_session, scheduler} ->
        MemoryBudget.release(state.budget, outbound.added_bytes)
        emit_overflow_telemetry(outbound.target_slot, outbound.chunks, scheduler, :close_session)
        close_session(%{state | scheduler: scheduler}, 1008, "send buffer exceeded")

      {:overflow, {:frame_too_large, size, max}, scheduler} ->
        MemoryBudget.release(state.budget, outbound.added_bytes)

        emit_overflow_telemetry(
          outbound.target_slot,
          outbound.chunks,
          scheduler,
          {:frame_too_large, size, max}
        )

        close_frame_too_large(%{state | scheduler: scheduler}, outbound.target_slot, size)

      {:overflow, {:reset_lane, victim_slot}, scheduler} ->
        # `LaneScheduler.enqueue` already dropped `victim_slot` from `scheduler`,
        # so release its removed bytes here via the exact parked_bytes delta;
        # `clear_slot_state` will see 0 bytes left in that slot.
        MemoryBudget.release(state.budget, before_parked - scheduler.parked_bytes)
        emit_overflow_telemetry(victim_slot, outbound.chunks, scheduler, :reset_lane)
        next_state = reset_lane_slot(%{state | scheduler: scheduler}, victim_slot)
        maybe_retry_after_victim_reset(next_state, victim_slot, outbound, allow_retry?)

      {:overflow, :dropped_new, scheduler} ->
        # Release the rejected new frame plus any prior frames shed by `:drop_oldest`.
        MemoryBudget.release(
          state.budget,
          outbound.added_bytes + (before_parked - scheduler.parked_bytes)
        )

        emit_overflow_telemetry(outbound.target_slot, outbound.chunks, scheduler, :drop_oldest)
        %{state | scheduler: scheduler}
    end
  end

  defp maybe_retry_after_victim_reset(
         state,
         victim_slot,
         %{target_slot: target_slot} = outbound,
         true
       )
       when victim_slot != target_slot do
    sched = state.scheduler

    if sched.parked_bytes + outbound.added_bytes <= sched.max_parked_bytes do
      # `added_bytes` is already reserved in `state.budget` from `do_enqueue_and_drain`.
      enqueue_reserved(state, outbound, false)
    else
      MemoryBudget.release(state.budget, outbound.added_bytes)
      state
    end
  end

  defp maybe_retry_after_victim_reset(state, _victim_slot, outbound, _allow_retry?) do
    MemoryBudget.release(state.budget, outbound.added_bytes)
    state
  end

  defp enqueue_deferred_control(state, frame_chunks, added_bytes, payload_size, urgency) do
    case reserve_budget(state, added_bytes) do
      :deny ->
        close_budget_exceeded(state, 0, added_bytes)

      :ok ->
        case LaneScheduler.enqueue(state.scheduler, 0, frame_chunks, urgency,
               frame_bytes: payload_size
             ) do
          {:ok, scheduler} ->
            emit_park_telemetry(0, frame_chunks, scheduler, :defer_control)

            %{
              state
              | scheduler: scheduler,
                slot_seq: Map.update(state.slot_seq, 0, 1, &(&1 + 1))
            }

          {:overflow, :close_session, scheduler} ->
            MemoryBudget.release(state.budget, added_bytes)
            emit_overflow_telemetry(0, frame_chunks, scheduler, :close_session)
            close_session(%{state | scheduler: scheduler}, 1008, "send buffer exceeded")

          {:overflow, {:frame_too_large, size, max}, scheduler} ->
            MemoryBudget.release(state.budget, added_bytes)
            emit_overflow_telemetry(0, frame_chunks, scheduler, {:frame_too_large, size, max})
            close_frame_too_large(%{state | scheduler: scheduler}, 0, size)
        end
    end
  end

  defp maybe_apply_stream_priority(state, slot, stream_id, urgency) do
    if Map.get(state.last_urgency, slot) == urgency do
      state
    else
      case :quic.set_stream_priority(state.qc, stream_id, urgency, true) do
        :ok ->
          %{state | last_urgency: Map.put(state.last_urgency, slot, urgency)}

        error ->
          Logger.warning("webtransport lane #{slot}: priority #{inspect(error)}")
          state
      end
    end
  end

  # Server-initiated uni stream: WT_STREAM type, session id, then our slot id.
  defp ensure_lane(state, slot) do
    case Map.fetch(state.lanes, slot) do
      {:ok, _stream_id} -> {:ok, slot, [], state}
      :error -> open_new_lane(state, slot)
    end
  end

  defp open_new_lane(state, slot) do
    case :quic.open_unidirectional_stream(state.qc) do
      {:ok, stream_id} ->
        header = stream_header(state.session_id, slot)

        state = %{
          state
          | lanes: Map.put(state.lanes, slot, stream_id),
            last_urgency: Map.delete(state.last_urgency, slot),
            slot_seq: Map.put_new(state.slot_seq, slot, 0)
        }

        {:ok, slot, [header], state}

      {:error, :stream_limit} ->
        handle_lane_stream_limit(state, slot)

      {:error, reason} ->
        {:error, reason, state}
    end
  end

  defp stream_header(session_id, slot) do
    :quic_varint.encode(@wt_stream) <> :quic_varint.encode(session_id) <> <<slot::32>>
  end

  defp handle_lane_stream_limit(state, slot) when slot != 0 do
    emit_lane_fallback(:stream_limit)

    if Map.has_key?(state.lanes, 0) do
      Logger.debug("webtransport lane #{slot}: stream_limit reached, falling back to lane 0")
      {:ok, 0, [], state}
    else
      {:defer_control, %{state | waiting_control_open: true}}
    end
  end

  defp handle_lane_stream_limit(state, _slot) do
    {:defer_control, %{state | waiting_control_open: true}}
  end

  defp maybe_open_control_and_drain(%{closing: true} = state), do: state

  defp maybe_open_control_and_drain(%{waiting_control_open: true} = state) do
    case ensure_lane(state, 0) do
      {:ok, 0, [header], state} ->
        header_bytes = byte_size(header)

        case reserve_budget(state, header_bytes) do
          :deny ->
            close_budget_exceeded(state, 0, header_bytes)

          :ok ->
            scheduler = LaneScheduler.requeue_head_chunk(state.scheduler, 0, header, 1)
            state = %{state | waiting_control_open: false, scheduler: scheduler}
            state |> drain_slot(0, false) |> retry_parked()
        end

      {:ok, 0, [], state} ->
        %{state | waiting_control_open: false} |> retry_parked()

      {:defer_control, state} ->
        state

      {:error, _reason, state} ->
        close_session(state, 1011, "control stream failed")
    end
  end

  defp maybe_open_control_and_drain(state), do: state

  defp drain_slot(%{closing: true} = state, _slot, _check_watermark?), do: state

  defp drain_slot(state, slot, check_watermark?) do
    cond do
      not Map.has_key?(state.lanes, slot) ->
        state

      check_watermark? and congestion_watermark_reached?(state) ->
        emit_park_telemetry(slot, [], state.scheduler, :congestion_watermark)
        schedule_retry(state, false)

      true ->
        do_drain_slot(state, slot, Map.fetch!(state.lanes, slot), false)
    end
  end

  defp do_drain_slot(%{closing: true} = state, _slot, _stream_id, _progress?), do: state

  defp do_drain_slot(state, slot, stream_id, progress?) do
    case LaneScheduler.pop_chunk(state.scheduler, slot) do
      :empty ->
        state

      {:ok, chunk, urgency, next_scheduler} ->
        state = maybe_apply_stream_priority(state, slot, stream_id, urgency)

        case :quic.send_data(state.qc, stream_id, chunk, false) do
          :ok ->
            # Bytes are leaving the queue, so the shared budget frees up here.
            # Releasing per chunk keeps the counter aligned with parked_bytes
            # without needing to detect frame boundaries.
            MemoryBudget.release(state.budget, byte_size(chunk))
            do_drain_slot(%{state | scheduler: next_scheduler}, slot, stream_id, true)

          {:error, :send_queue_full} ->
            parked_sched = LaneScheduler.requeue_head_chunk(next_scheduler, slot, chunk, urgency)
            emit_park_telemetry(slot, [chunk], parked_sched, :send_queue_full)
            schedule_retry(%{state | scheduler: parked_sched}, progress?, false)

          {:error, reason} ->
            MemoryBudget.release(state.budget, byte_size(chunk))

            Logger.info(
              "webtransport lane #{slot}: send failed (#{inspect(reason)}), ending session"
            )

            close_session(%{state | scheduler: next_scheduler}, 1006, "send failed")
        end
    end
  end

  defp retry_parked(%{closing: true} = state), do: state

  defp retry_parked(state) do
    state = %{state | retry: nil}
    order = LaneScheduler.drain_order(state.scheduler)

    if order == [] do
      state
    else
      before_bytes = state.scheduler.parked_bytes
      congested? = Enum.any?(order, &(&1 > 0)) and congestion_watermark_reached?(state)
      state = Enum.reduce(order, state, &retry_slot(&1, &2, congested?))
      progress? = state.scheduler.parked_bytes < before_bytes

      if LaneScheduler.any_parked?(state.scheduler) and not state.closing and
           not state.waiting_control_open do
        schedule_retry(state, progress?, true)
      else
        %{state | retry_step: 0}
      end
    end
  end

  defp retry_slot(slot, state, congested?) do
    if Map.has_key?(state.lanes, slot) and not state.closing do
      urgency = slot_head_urgency(state.scheduler, slot)

      if slot > 0 and urgency > 1 and congested? do
        emit_park_telemetry(slot, [], state.scheduler, :congestion_watermark)
        state
      else
        do_drain_slot(state, slot, Map.fetch!(state.lanes, slot), false)
      end
    else
      state
    end
  end

  defp slot_head_urgency(scheduler, slot) do
    case Map.get(scheduler.queues, slot) do
      nil -> 1
      sq -> sq.urgency
    end
  end

  defp congestion_watermark_reached?(state) do
    case safe_send_queue_info(state.qc) do
      %{bytes: bytes, congested: congested} ->
        congested or bytes >= state.scheduler.soft_send_queue_bytes

      _ ->
        false
    end
  end

  defp schedule_retry(state, progress?, advance_on_stall? \\ false)

  defp schedule_retry(%{retry: ref} = state, progress?, _advance?) when ref != nil do
    if progress?, do: %{state | retry_step: 0}, else: state
  end

  defp schedule_retry(state, true, _advance?) do
    delay_ms = elem(@backoff_ms, 0)

    %{
      state
      | retry: Process.send_after(self(), :retry_parked, delay_ms),
        retry_step: 1
    }
  end

  defp schedule_retry(state, false, advance_on_stall?) do
    step = if advance_on_stall?, do: state.retry_step, else: 0
    delay_ms = elem(@backoff_ms, step)
    next_step = min(step + 1, tuple_size(@backoff_ms) - 1)

    %{
      state
      | retry: Process.send_after(self(), :retry_parked, delay_ms),
        retry_step: next_step
    }
  end

  defp reset_lane_slot(state, slot) do
    case Map.get(state.lanes, slot) do
      nil -> :ok
      stream_id -> safe_reset_stream(state.qc, stream_id)
    end

    clear_slot_state(state, slot)
  end

  defp clear_slot_state(state, slot) do
    # Every lane-drop path funnels through here (overflow reset, stream closed,
    # stream reset), so this is the one place that must return queued bytes to
    # the shared budget. Bytes already sent were released chunk by chunk.
    MemoryBudget.release(state.budget, LaneScheduler.slot_bytes(state.scheduler, slot))

    %{
      state
      | lanes: Map.delete(state.lanes, slot),
        last_urgency: Map.delete(state.last_urgency, slot),
        slot_seq: Map.delete(state.slot_seq, slot),
        scheduler: LaneScheduler.drop_slot(state.scheduler, slot)
    }
  end

  defp handle_uni_stream_closed(state, stream_id, reason) do
    case find_lane_by_stream(state.lanes, stream_id) do
      nil -> state
      0 -> close_session(state, 1000, reason)
      slot -> clear_slot_state(state, slot)
    end
  end

  defp drop_stream_state(state, stream_id) do
    state = %{
      state
      | stream_headers: Map.delete(state.stream_headers, stream_id),
        engine: SessionEngine.close_stream(state.engine, stream_id)
    }

    case find_lane_by_stream(state.lanes, stream_id) do
      nil -> state
      0 -> state
      slot -> clear_slot_state(state, slot)
    end
  end

  defp resolve_slot_for_deadline(state, lane_or_slot) do
    case Map.get(state.scheduler.pins, lane_or_slot) do
      %{slot: pinned_slot} -> pinned_slot
      nil -> lane_or_slot
    end
  end

  defp find_lane_by_stream(lanes, stream_id) do
    Enum.find_value(lanes, fn
      {slot, ^stream_id} -> slot
      _ -> nil
    end)
  end

  defp safe_send_queue_info(qc) do
    case :quic.get_send_queue_info(qc) do
      {:ok, info} -> info
      _ -> nil
    end
  catch
    _, _ -> nil
  end

  defp safe_h3_datagrams_enabled?(h3) do
    :quic_h3.h3_datagrams_enabled(h3)
  catch
    _, _ -> false
  end

  defp safe_max_datagram_size(h3, sid) do
    :quic_h3.max_datagram_size(h3, sid)
  catch
    _, _ -> 0
  end

  defp safe_set_stream_deadline(qc, stream_id, timeout_ms, opts) do
    :quic.set_stream_deadline(qc, stream_id, timeout_ms, opts)
  catch
    _, reason -> {:error, reason}
  end

  defp emit_stop_telemetry(%{stop_emitted?: true}, _code), do: :ok

  defp emit_stop_telemetry(state, code) do
    duration =
      if state.started_at do
        System.monotonic_time() - state.started_at
      else
        0
      end

    :telemetry.execute(
      [:phoenix_wtransport, :session, :stop],
      %{duration: duration},
      %{code: code, backend: :quic, path: state.engine.path}
    )
  end

  defp emit_park_telemetry(slot, chunks, scheduler, reason) do
    :telemetry.execute(
      [:phoenix_wtransport, :lane, :park],
      %{
        bytes: chunk_bytes(chunks),
        parked_bytes: scheduler.parked_bytes,
        slot_bytes: LaneScheduler.slot_bytes(scheduler, slot)
      },
      %{slot: slot, reason: reason}
    )
  end

  defp emit_overflow_telemetry(slot, chunks, scheduler, policy) do
    :telemetry.execute(
      [:phoenix_wtransport, :lane, :overflow],
      %{bytes: chunk_bytes(chunks), parked_bytes: scheduler.parked_bytes},
      %{slot: slot, policy: policy}
    )
  end

  defp emit_lane_fallback(reason) do
    :telemetry.execute([:phoenix_wtransport, :lane, :fallback], %{count: 1}, %{reason: reason})
  end

  defp cancel_timer(nil), do: :ok
  defp cancel_timer(ref), do: Process.cancel_timer(ref)

  defp prepend_header_chunks([], frame_chunks, frame_wire_bytes),
    do: {frame_chunks, frame_wire_bytes}

  defp prepend_header_chunks([header], frame_chunks, frame_wire_bytes),
    do: {[header | frame_chunks], byte_size(header) + frame_wire_bytes}

  defp chunk_bytes(chunks), do: Enum.reduce(chunks, 0, &(byte_size(&1) + &2))
end
