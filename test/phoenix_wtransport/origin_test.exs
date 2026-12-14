defmodule PhoenixWebTransport.OriginTest do
  use ExUnit.Case, async: true

  alias PhoenixWebTransport.Origin

  defmodule ConfiguredEndpoint do
    def config(:check_origin), do: ["https://configured.example.com"]
    def config(:url), do: [host: "app.example.com"]
    def config(_), do: nil
  end

  defmodule BoolEndpoint do
    def config(:check_origin), do: true
    def config(:url), do: [host: "bool.example.com"]
    def config(_), do: nil
  end

  defmodule MfaChecker do
    def allow?(%URI{host: host}, expected_host), do: host == expected_host
  end

  test "supports false and missing origin rejection when enabled" do
    assert :ok == Origin.check(nil, ConfiguredEndpoint, check_origin: false)
    assert :ok == Origin.check("https://anything.test", ConfiguredEndpoint, check_origin: false)
    assert {:error, 403, :origin_missing} == Origin.check(nil, ConfiguredEndpoint, [])
  end

  test "supports true using endpoint.config(:url)[:host]" do
    assert :ok == Origin.check("https://bool.example.com:8443", BoolEndpoint, [])

    assert {:error, 403, {:origin_not_allowed, "https://evil.example.com"}} ==
             Origin.check("https://evil.example.com", BoolEndpoint, [])
  end

  test "supports explicit lists with schemes, ports, and wildcard subdomains" do
    opts = [
      check_origin: [
        "https://exact.example.com",
        "//any-port.example.com",
        "https://*.wild.example.com:8443"
      ]
    ]

    assert :ok == Origin.check("https://exact.example.com", ConfiguredEndpoint, opts)

    assert {:error, 403, {:origin_not_allowed, "https://exact.example.com:4000"}} ==
             Origin.check("https://exact.example.com:4000", ConfiguredEndpoint, opts)

    assert :ok == Origin.check("https://any-port.example.com:4000", ConfiguredEndpoint, opts)
    assert :ok == Origin.check("https://wild.example.com:8443", ConfiguredEndpoint, opts)
    assert :ok == Origin.check("https://sub.wild.example.com:8443", ConfiguredEndpoint, opts)

    assert {:error, 403, {:origin_not_allowed, "https://other.wild.example.com"}} ==
             Origin.check("https://other.wild.example.com", ConfiguredEndpoint, opts)
  end

  test "falls back to endpoint.config(:check_origin) when omitted" do
    assert :ok == Origin.check("https://configured.example.com", ConfiguredEndpoint, [])

    assert {:error, 403, {:origin_not_allowed, "https://other.example.com"}} ==
             Origin.check("https://other.example.com", ConfiguredEndpoint, [])
  end

  test "supports :conn and MFA callbacks" do
    req_meta = %{headers: [{":authority", "edge.example.com:4433"}]}

    assert :ok ==
             Origin.check(
               "https://edge.example.com:4433",
               ConfiguredEndpoint,
               [check_origin: :conn],
               req_meta
             )

    assert {:error, 403, {:origin_not_allowed, "https://edge.example.com"}} ==
             Origin.check(
               "https://edge.example.com",
               ConfiguredEndpoint,
               [check_origin: :conn],
               req_meta
             )

    mfa_opts = [check_origin: {MfaChecker, :allow?, ["allowed.mfa.test"]}]
    assert :ok == Origin.check("https://allowed.mfa.test", ConfiguredEndpoint, mfa_opts)

    assert {:error, 403, {:origin_not_allowed, "https://denied.mfa.test"}} ==
             Origin.check("https://denied.mfa.test", ConfiguredEndpoint, mfa_opts)
  end

  test "raises ArgumentError on malformed policy or unparseable origin entries" do
    assert_raise ArgumentError, fn ->
      Origin.check("https://example.com", ConfiguredEndpoint, check_origin: :invalid)
    end

    assert_raise ArgumentError, fn ->
      Origin.check("https://example.com", ConfiguredEndpoint, check_origin: ["not-a-uri"])
    end
  end

  test "compile_static_policy/1 precompiles static allowlists and keeps nil/true dynamic" do
    assert :dynamic == Origin.compile_static_policy([])
    assert :dynamic == Origin.compile_static_policy(check_origin: true)

    assert {:compiled, false} == Origin.compile_static_policy(check_origin: false)
    assert {:compiled, :conn} == Origin.compile_static_policy(check_origin: :conn)

    compiled = Origin.compile_static_policy(check_origin: ["https://*.example.com:8443"])
    assert {:compiled, [{"https", "*.example.com", 8443}]} == compiled

    assert :ok ==
             Origin.check_compiled(
               compiled,
               "https://app.example.com:8443",
               ConfiguredEndpoint,
               [],
               %{}
             )

    assert {:error, 403, {:origin_not_allowed, "https://evil.test"}} ==
             Origin.check_compiled(
               compiled,
               "https://evil.test",
               ConfiguredEndpoint,
               [],
               %{}
             )
  end
end
