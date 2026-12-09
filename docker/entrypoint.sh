#!/usr/bin/env bash
set -euo pipefail

relay_root=/opt/xrelay
cert_file="${relay_root}/cert/certificate.pem"
key_file="${relay_root}/cert/certificate.key"

if [[ ! -s "${cert_file}" || ! -s "${key_file}" ]]; then
    echo "Generating a local self-signed TLS certificate"
    openssl ecparam -name prime256v1 -genkey -noout -out "${key_file}"
    openssl req -new -x509 -days 10 \
        -key "${key_file}" \
        -sha256 \
        -subj "/CN=localhost" \
        -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" \
        -out "${cert_file}"
fi

exec "${relay_root}/bin/relay" \
    --config "${relay_root}/etc/relay.cfg" \
    "$@"
