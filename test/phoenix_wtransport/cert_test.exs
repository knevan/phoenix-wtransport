defmodule PhoenixWebTransport.CertTest do
  use ExUnit.Case, async: true

  alias PhoenixWebTransport.Cert

  @tag :tmp_dir
  test "generates a pure-OTP 13-day ECDSA P-256 cert valid for localhost and loopback IPs", %{
    tmp_dir: dir
  } do
    {cert_path, key_path} = Cert.ensure!(dir)

    assert File.exists?(cert_path)
    assert File.exists?(key_path)

    hash = Cert.hash_hex(cert_path)
    assert byte_size(hash) == 64
    assert hash =~ ~r/^[0-9a-f]{64}$/

    [{:Certificate, der, :not_encrypted}] =
      cert_path |> File.read!() |> :public_key.pem_decode()

    assert [{:ECPrivateKey, _key_der, :not_encrypted}] =
             key_path |> File.read!() |> :public_key.pem_decode()

    assert :ok == :quic_cert.validate_server(der, [], [der], "localhost")
    assert :ok == :quic_cert.validate_server(der, [], [der], "127.0.0.1")
    assert :ok == :quic_cert.validate_server(der, [], [der], "::1")

    assert {:error, {:hostname_mismatch, "other.example"}} ==
             :quic_cert.validate_server(der, [], [der], "other.example")
  end

  @tag :tmp_dir
  test "regenerates corrupt or missing key pairs", %{tmp_dir: dir} do
    {cert_path, key_path} = Cert.ensure!(dir)
    first_hash = Cert.hash_hex(cert_path)

    # Reuses fresh pair
    assert {^cert_path, ^key_path} = Cert.ensure!(dir)
    assert Cert.hash_hex(cert_path) == first_hash

    # Corrupting cert triggers clean regeneration
    File.write!(cert_path, "not a pem")
    assert {^cert_path, ^key_path} = Cert.ensure!(dir)
    assert Cert.hash_hex(cert_path) != first_hash

    [{:Certificate, der, :not_encrypted}] =
      cert_path |> File.read!() |> :public_key.pem_decode()

    assert Cert.hash_hex_der(der) == Cert.hash_hex(cert_path)
  end
end
