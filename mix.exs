defmodule PhoenixWebTransport.MixProject do
  use Mix.Project

  @version "0.2.0"
  @source_url "https://github.com/knevan/phoenix-wtransport"

  def project do
    [
      app: :phoenix_wtransport,
      version: @version,
      elixir: "~> 1.18",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      aliases: aliases(),
      description:
        "WebTransport (HTTP/3, QUIC) transport for Phoenix sockets and LiveView: " <>
          "one QUIC stream per component, shortest-message-first scheduling, " <>
          "built purely in Erlang on erlang_quic.",
      package: package(),
      docs: docs(),
      source_url: @source_url
    ]
  end

  def cli do
    [preferred_envs: [precommit: :test]]
  end

  def application do
    [extra_applications: [:logger, :public_key, :crypto]]
  end

  defp deps do
    [
      {:phoenix, "~> 1.7"},
      # Pure Erlang QUIC + HTTP/3 (extended CONNECT, datagrams, RFC 9218 stream
      # priority, and opt-in OTP socket NIF GRO/GSO on Linux). No native build.
      {:quic, "~> 3.3.2"},
      {:jason, "~> 1.4", only: [:dev, :test]},
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
      {:ex_slop, "~> 0.4", only: [:dev, :test], runtime: false},
      {:ex_doc, "~> 0.34", only: :dev, runtime: false}
    ]
  end

  defp aliases do
    [
      precommit: ["compile --warnings-as-errors", "format", "credo --strict", "test"]
    ]
  end

  defp docs do
    [
      main: "readme",
      source_ref: "v#{@version}",
      skip_undefined_reference_warnings_on: [
        "docs/backends.md",
        "docs/phoenix-integration.md"
      ],
      extras: [
        "README.md",
        "CHANGELOG.md",
        "docs/SPEC.md",
        "docs/backends.md",
        "docs/phoenix-integration.md",
        "docs/client-fallback.md",
        "docs/scheduling-and-flow-control.md",
        "docs/deferred-backlog.md",
        "LICENSE"
      ],
      groups_for_extras: [
        Guides: [
          "README.md",
          "CHANGELOG.md"
        ],
        Architecture: [
          "docs/SPEC.md",
          "docs/backends.md",
          "docs/phoenix-integration.md",
          "docs/client-fallback.md",
          "docs/scheduling-and-flow-control.md",
          "docs/deferred-backlog.md"
        ]
      ],
      groups_for_modules: [
        "Public API & Phoenix Integration": [
          PhoenixWebTransport,
          PhoenixWebTransport.Supervisor,
          PhoenixWebTransport.Plug,
          PhoenixWebTransport.Token,
          PhoenixWebTransport.LiveView,
          PhoenixWebTransport.Telemetry
        ],
        "Lane Serialization & Scheduling": [
          PhoenixWebTransport.LaneSerializer,
          PhoenixWebTransport.LaneSerializer.ComponentsOnly,
          PhoenixWebTransport.Lanes,
          PhoenixWebTransport.LaneScheduler,
          PhoenixWebTransport.MemoryBudget
        ],
        "Protocol Core & Routing": [
          PhoenixWebTransport.SessionEngine,
          PhoenixWebTransport.Frame,
          PhoenixWebTransport.Router,
          PhoenixWebTransport.Origin,
          PhoenixWebTransport.ConnectInfo,
          PhoenixWebTransport.Drainer,
          PhoenixWebTransport.Cert
        ],
        "QUIC Backend (erlang_quic)": [
          PhoenixWebTransport.Backend,
          PhoenixWebTransport.Quic.Listener,
          PhoenixWebTransport.Quic.Session
        ]
      ]
    ]
  end

  defp package do
    [
      licenses: ["Apache-2.0"],
      links: %{"GitHub" => @source_url},
      files: ~w(lib assets/js package.json mix.exs README.md CHANGELOG.md LICENSE docs)
    ]
  end
end
