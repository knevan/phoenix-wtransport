defmodule PhoenixWebTransport.MixProject do
  use Mix.Project

  @version "0.1.0"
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
      docs: [main: "readme", extras: ["README.md", "docs/SPEC.md", "LICENSE"]],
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

  defp package do
    [
      licenses: ["Apache-2.0"],
      links: %{"GitHub" => @source_url},
      files: ~w(lib assets/js package.json mix.exs README.md LICENSE docs)
    ]
  end
end
