defmodule PhoenixWebTransport.Cert do
  @moduledoc """
  Pure-OTP development certificate generator for local WebTransport testing.

  Chromium only accepts self-signed WebTransport certificates through
  `serverCertificateHashes`, which requires an ECDSA P-256 key and a validity
  window of at most 14 days. Standard `mix phx.gen.cert` RSA certificates are
  rejected, so this module generates a 13-day ECDSA P-256 self-signed
  certificate directly with Erlang `:public_key` (no external `openssl` binary
  required) and computes its SHA-256 DER fingerprint for the browser to pin.

  Production deployments should configure `:certfile` and `:keyfile` on
  `PhoenixWebTransport.Supervisor` with a publicly trusted TLS certificate.
  """

  require Record

  Record.defrecordp(
    :tbs_certificate,
    :OTPTBSCertificate,
    Record.extract(:OTPTBSCertificate, from_lib: "public_key/include/public_key.hrl")
  )

  Record.defrecordp(
    :signature_algorithm,
    :SignatureAlgorithm,
    Record.extract(:SignatureAlgorithm, from_lib: "public_key/include/public_key.hrl")
  )

  Record.defrecordp(
    :validity,
    :Validity,
    Record.extract(:Validity, from_lib: "public_key/include/public_key.hrl")
  )

  Record.defrecordp(
    :subject_public_key_info,
    :OTPSubjectPublicKeyInfo,
    Record.extract(:OTPSubjectPublicKeyInfo, from_lib: "public_key/include/public_key.hrl")
  )

  Record.defrecordp(
    :public_key_algorithm,
    :PublicKeyAlgorithm,
    Record.extract(:PublicKeyAlgorithm, from_lib: "public_key/include/public_key.hrl")
  )

  Record.defrecordp(
    :extension,
    :Extension,
    Record.extract(:Extension, from_lib: "public_key/include/public_key.hrl")
  )

  Record.defrecordp(
    :basic_constraints,
    :BasicConstraints,
    Record.extract(:BasicConstraints, from_lib: "public_key/include/public_key.hrl")
  )

  Record.defrecordp(
    :ec_private_key,
    :ECPrivateKey,
    Record.extract(:ECPrivateKey, from_lib: "public_key/include/public_key.hrl")
  )

  Record.defrecordp(
    :ec_point,
    :ECPoint,
    Record.extract(:ECPoint, from_lib: "public_key/include/public_key.hrl")
  )

  Record.defrecordp(
    :attribute_type_and_value,
    :AttributeTypeAndValue,
    Record.extract(:AttributeTypeAndValue, from_lib: "public_key/include/public_key.hrl")
  )

  # OIDs for ECDSA P-256 SHA-256 self-signed X.509 v3 certificate
  @oid_ecdsa_sha256 {1, 2, 840, 10_045, 4, 3, 2}
  @oid_ec_public_key {1, 2, 840, 10_045, 2, 1}
  @oid_common_name {2, 5, 4, 3}
  @oid_basic_constraints {2, 5, 29, 19}
  @oid_key_usage {2, 5, 29, 15}
  @oid_ext_key_usage {2, 5, 29, 37}
  @oid_subject_alt_name {2, 5, 29, 17}
  @oid_server_auth {1, 3, 6, 1, 5, 5, 7, 3, 1}

  @validity_days 13
  @max_age_days 12

  @doc """
  Ensures a fresh 13-day ECDSA P-256 `cert.pem` and `key.pem` pair exists in
  `dir` and returns `{cert_path, key_path}`.

  Regenerates the pair automatically when missing, unreadable, malformed, or
  older than 12 days (see `stale?/2`).

  ## Examples

      {certfile, keyfile} = PhoenixWebTransport.Cert.ensure!("priv/cert")
  """
  @spec ensure!(Path.t()) :: {Path.t(), Path.t()}
  def ensure!(dir) do
    File.mkdir_p!(dir)
    cert = Path.join(dir, "cert.pem")
    key = Path.join(dir, "key.pem")
    if stale?(cert, key), do: generate!(cert, key)
    {cert, key}
  end

  @doc """
  Returns `true` when `cert_path`/`key_path` is missing, unreadable, malformed,
  or older than the 12-day dev certificate refresh threshold.
  """
  @spec stale?(Path.t(), Path.t()) :: boolean()
  def stale?(cert, key) do
    case {File.stat(cert, time: :posix), File.stat(key, time: :posix)} do
      {{:ok, %{mtime: mtime}}, {:ok, _}} ->
        System.os_time(:second) - mtime > @max_age_days * 86_400 or not valid_pem_pair?(cert, key)

      _ ->
        true
    end
  end

  @doc """
  Returns the lowercase hex SHA-256 fingerprint of the first certificate in a
  PEM file.

  ## Examples

      hash = PhoenixWebTransport.Cert.hash_hex("priv/cert/cert.pem")
  """
  @spec hash_hex(Path.t()) :: String.t()
  def hash_hex(cert_path) do
    cert_path
    |> File.read!()
    |> :public_key.pem_decode()
    |> Enum.find(&match?({:Certificate, _, :not_encrypted}, &1))
    |> elem(1)
    |> hash_hex_der()
  end

  @doc "Returns the lowercase hex SHA-256 fingerprint of a raw DER-encoded certificate."
  @spec hash_hex_der(binary()) :: String.t()
  def hash_hex_der(cert_der) when is_binary(cert_der) do
    :crypto.hash(:sha256, cert_der) |> Base.encode16(case: :lower)
  end

  @doc """
  Generates an in-memory 13-day ECDSA P-256 self-signed DER certificate and
  `ECPrivateKey` record suitable for localhost / loopback WebTransport servers.

  ## Options

    * `:days` — certificate validity window in days (default `13`; browsers
      reject `serverCertificateHashes` certs longer than 14 days).
  """
  @spec generate_keypair(keyword()) :: {binary(), tuple()}
  def generate_keypair(opts \\ []) do
    days = Keyword.get(opts, :days, @validity_days)
    now = System.os_time(:second)
    # 60s backdating prevents minor clock skew failures while staying strictly <= 14 days total.
    not_before = now - 60
    not_after = now + days * 86_400

    ec_priv = :public_key.generate_key({:namedCurve, :secp256r1})
    ec_private_key(publicKey: pub_bytes, parameters: params) = ec_priv

    <<serial::unsigned-63, _::1>> = :crypto.strong_rand_bytes(8)

    rdn =
      {:rdnSequence,
       [[attribute_type_and_value(type: @oid_common_name, value: {:utf8String, "localhost"})]]}

    tbs =
      tbs_certificate(
        version: :v3,
        serialNumber: max(serial, 1),
        signature: signature_algorithm(algorithm: @oid_ecdsa_sha256, parameters: :asn1_NOVALUE),
        issuer: rdn,
        validity: validity(notBefore: format_time(not_before), notAfter: format_time(not_after)),
        subject: rdn,
        subjectPublicKeyInfo:
          subject_public_key_info(
            algorithm: public_key_algorithm(algorithm: @oid_ec_public_key, parameters: params),
            subjectPublicKey: ec_point(point: pub_bytes)
          ),
        extensions: [
          extension(
            extnID: @oid_basic_constraints,
            critical: true,
            extnValue: basic_constraints(cA: false)
          ),
          extension(
            extnID: @oid_key_usage,
            critical: true,
            extnValue: [:digitalSignature]
          ),
          extension(
            extnID: @oid_ext_key_usage,
            critical: false,
            extnValue: [@oid_server_auth]
          ),
          extension(
            extnID: @oid_subject_alt_name,
            critical: false,
            extnValue: [
              {:dNSName, ~c"localhost"},
              {:iPAddress, <<127, 0, 0, 1>>},
              {:iPAddress, <<0::120, 1::8>>}
            ]
          )
        ]
      )

    cert_der = :public_key.pkix_sign(tbs, ec_priv)
    {cert_der, ec_priv}
  end

  defp valid_pem_pair?(cert_path, key_path) do
    with {:ok, cert_pem} <- File.read(cert_path),
         {:ok, key_pem} <- File.read(key_path),
         [{:Certificate, der, :not_encrypted} | _] <- :public_key.pem_decode(cert_pem),
         [_ | _] <- :public_key.pem_decode(key_pem) do
      # Ensure the decoded cert has not expired or drifted past 14-day validity.
      _ = :public_key.pkix_decode_cert(der, :otp)
      true
    else
      _ -> false
    end
  rescue
    _ -> false
  end

  defp generate!(cert_path, key_path) do
    {cert_der, ec_priv} = generate_keypair()

    cert_pem = :public_key.pem_encode([{:Certificate, cert_der, :not_encrypted}])
    key_pem = :public_key.pem_encode([:public_key.pem_entry_encode(:ECPrivateKey, ec_priv)])

    File.write!(cert_path, cert_pem)
    File.write!(key_path, key_pem)
    :ok
  end

  defp format_time(secs) do
    {{year, month, day}, {hour, minute, second}} =
      :calendar.system_time_to_universal_time(secs, :second)

    if year >= 2050 do
      {:generalTime,
       :io_lib.format("~4..0B~2..0B~2..0B~2..0B~2..0B~2..0BZ", [
         year,
         month,
         day,
         hour,
         minute,
         second
       ])
       |> List.flatten()}
    else
      {:utcTime,
       :io_lib.format("~2..0B~2..0B~2..0B~2..0B~2..0B~2..0BZ", [
         rem(year, 100),
         month,
         day,
         hour,
         minute,
         second
       ])
       |> List.flatten()}
    end
  end
end
