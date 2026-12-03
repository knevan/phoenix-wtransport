defmodule WtDemo.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    wt_opts =
      Application.get_env(:wt_demo, PhoenixWebTransport, [])
      |> Keyword.put_new(:name, WtDemo.WebTransport)

    children = [
      WtDemoWeb.Telemetry,
      {DNSCluster, query: Application.get_env(:wt_demo, :dns_cluster_query) || :ignore},
      {Phoenix.PubSub, name: WtDemo.PubSub},
      WtDemoWeb.Endpoint,
      # Supervised WebTransport (HTTP/3) listener + Registry + DynamicSupervisor + Drainer
      # introspecting WtDemoWeb.Endpoint.__sockets__/0 (/live and /socket).
      {PhoenixWebTransport.Supervisor, wt_opts}
    ]

    opts = [strategy: :one_for_one, name: WtDemo.Supervisor]
    Supervisor.start_link(children, opts)
  end

  # Tell Phoenix to update the endpoint configuration
  # whenever the application is updated.
  @impl true
  def config_change(changed, _new, removed) do
    WtDemoWeb.Endpoint.config_change(changed, removed)
    :ok
  end
end
