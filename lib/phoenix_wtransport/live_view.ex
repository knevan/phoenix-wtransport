defmodule PhoenixWebTransport.LiveView do
  @moduledoc """
  LiveView `on_mount` hook and helper for bridging cookie-less WebTransport
  connections with short-lived `PhoenixWebTransport.Token` credentials.

  Because browsers issue WebTransport `CONNECT` requests with
  `credentials: "omit"`, Plug session cookies are not sent on the HTTP/3
  upgrade. Mount this hook in a `live_session` or LiveView to automatically:

    * assign `:webtransport?` (`true` when connected over WebTransport, `false`
      on dead renders or WebSocket/LongPoll fallback), and
    * verify a short-lived `PhoenixWebTransport.Token` from `connect_params`
      (e.g. minted via `POST /_wt/token` and passed in `LiveSocket` `params`)
      and assign the decoded claims to `:wt_claims`.

  ## Example

      live_session :authenticated,
        on_mount: [
          {PhoenixWebTransport.LiveView, :verify_token},
          MyAppWeb.UserAuth
        ] do
        live "/dashboard", DashboardLive
      end

  Or with explicit options:

      on_mount {PhoenixWebTransport.LiveView,
                param: "wt_token",
                assign_to: :wt_claims,
                required?: true,
                max_age: 60}

  ## Options

    * `:param` — key read from `connect_params` (default `"wt_token"`).
    * `:assign_to` — assign key populated with verified claims (default `:wt_claims`).
    * `:transport_assign` — assign key set to `PhoenixWebTransport.webtransport?(socket)`
      (default `:webtransport?`; pass `false` to skip assigning).
    * `:endpoint` — endpoint or secret context passed to `PhoenixWebTransport.Token.verify/3`
      (defaults to `socket.endpoint`).
    * `:salt` — custom `Phoenix.Token` salt (defaults to `PhoenixWebTransport.Token`'s salt).
    * `:max_age` — token lifetime in seconds (default `60`).
    * `:required?` — `false` (default, assigns `nil` when missing/invalid),
      `true` (halts when connected over WebTransport without a valid token), or
      `:always` (halts on any connected transport without a valid token).
    * `:on_error` — optional `fn socket, reason -> socket end` callback invoked
      before `{:halt, socket}` when verification fails under `:required?`.
  """

  alias PhoenixWebTransport.Token

  @compile {:no_warn_undefined, [Phoenix.LiveView, Phoenix.Component]}

  @default_param "wt_token"
  @default_assign_to :wt_claims
  @default_transport_assign :webtransport?

  @doc """
  LiveView `on_mount/4` hook that detects WebTransport sockets and verifies
  a short-lived `PhoenixWebTransport.Token` from `connect_params`.

  Pass `:verify_token` for defaults or a keyword list of options documented in
  the module `## Options` section.

  ## Examples

      on_mount {PhoenixWebTransport.LiveView, :verify_token}

      on_mount {PhoenixWebTransport.LiveView, required?: true, max_age: 120}
  """
  @spec on_mount(:verify_token | keyword(), map(), map(), map()) ::
          {:cont, map()} | {:halt, map()}
  def on_mount(:verify_token, params, session, socket) do
    on_mount([], params, session, socket)
  end

  def on_mount(opts, _params, _session, socket) when is_list(opts) do
    connected? = socket_connected?(socket)
    wt? = connected? and PhoenixWebTransport.webtransport?(socket)
    assign_to = Keyword.get(opts, :assign_to, @default_assign_to)
    transport_assign = Keyword.get(opts, :transport_assign, @default_transport_assign)

    socket = maybe_assign(socket, transport_assign, wt?)

    if connected? do
      handle_connected_mount(socket, wt?, assign_to, opts)
    else
      {:cont, assign_default(socket, assign_to, nil)}
    end
  end

  @doc """
  Verifies the signed `PhoenixWebTransport.Token` from a connected LiveView
  socket's `connect_params`.

  Returns `{:ok, claims}` on success, `{:error, :disconnected}` on dead renders,
  or `{:error, :missing | :invalid | :expired}` when verification fails.

  ## Options

    * `:param` — key read from `connect_params` (default `"wt_token"`).
    * `:endpoint` — endpoint or secret context (defaults to `socket.endpoint`).
    * `:salt` — custom `Phoenix.Token` salt.
    * `:max_age` — maximum token age in seconds (default `60`).

  ## Examples

      def mount(_params, _session, socket) do
        case PhoenixWebTransport.LiveView.verify_connect_token(socket) do
          {:ok, %{"user_id" => user_id}} -> {:ok, assign(socket, :user_id, user_id)}
          {:error, :disconnected} -> {:ok, assign(socket, :user_id, nil)}
          {:error, _reason} -> {:ok, redirect(socket, to: "/login")}
        end
      end
  """
  @spec verify_connect_token(map(), keyword()) ::
          {:ok, term()} | {:error, :disconnected | :missing | :invalid | :expired}
  def verify_connect_token(socket, opts \\ []) when is_map(socket) and is_list(opts) do
    if socket_connected?(socket) do
      param = Keyword.get(opts, :param, @default_param)
      endpoint = Keyword.get(opts, :endpoint) || Map.get(socket, :endpoint)
      token = get_connect_param(socket, param)
      verify_opts = Keyword.take(opts, [:salt, :max_age])
      Token.verify(endpoint, token, verify_opts)
    else
      {:error, :disconnected}
    end
  end

  defp handle_connected_mount(socket, wt?, assign_to, opts) do
    case verify_connect_token(socket, opts) do
      {:ok, claims} ->
        {:cont, assign_value(socket, assign_to, claims)}

      {:error, reason} ->
        if require_token?(Keyword.get(opts, :required?, false), wt?) do
          on_error = Keyword.get(opts, :on_error, &default_on_error/2)
          {:halt, on_error.(assign_value(socket, assign_to, nil), reason)}
        else
          {:cont, assign_value(socket, assign_to, nil)}
        end
    end
  end

  defp require_token?(:always, _wt?), do: true
  defp require_token?(true, wt?), do: wt?
  defp require_token?(_, _wt?), do: false

  defp default_on_error(socket, reason) do
    assign_value(socket, :wt_auth_error, reason)
  end

  defp socket_connected?(%{transport_pid: pid}) when is_pid(pid), do: true
  defp socket_connected?(_), do: false

  defp get_connect_param(socket, key) do
    case connect_params(socket) do
      %{} = params -> Map.get(params, key)
      _ -> nil
    end
  end

  defp connect_params(socket) do
    if Code.ensure_loaded?(Phoenix.LiveView) and
         function_exported?(Phoenix.LiveView, :get_connect_params, 1) do
      Phoenix.LiveView.get_connect_params(socket)
    else
      get_in(socket, [Access.key(:private, %{}), :connect_params])
    end
  end

  defp maybe_assign(socket, false, _value), do: socket
  defp maybe_assign(socket, nil, _value), do: socket
  defp maybe_assign(socket, key, value), do: assign_value(socket, key, value)

  defp assign_default(socket, key, value) do
    if Map.has_key?(Map.get(socket, :assigns, %{}), key) do
      socket
    else
      assign_value(socket, key, value)
    end
  end

  defp assign_value(socket, key, value) do
    if Code.ensure_loaded?(Phoenix.Component) and
         function_exported?(Phoenix.Component, :assign, 3) do
      Phoenix.Component.assign(socket, key, value)
    else
      assigns = Map.get(socket, :assigns, %{})
      Map.put(socket, :assigns, Map.put(assigns, key, value))
    end
  end
end
