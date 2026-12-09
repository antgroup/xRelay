#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
umask 077
mkdir -p cert

certificate=cert/certificate.pem
private_key=cert/certificate.key
temporary=$(mktemp -d cert/.generate.XXXXXX)
trap 'rm -rf -- "$temporary"' EXIT

if [[ -s "$certificate" && -s "$private_key" ]]; then
    if ! openssl x509 -in "$certificate" -noout -checkend 0 >/dev/null; then
        echo "Existing certificate is invalid or expired. Move the certificate and key aside to generate a new pair." >&2
        exit 1
    fi
    echo "Using existing $certificate and $private_key"
elif [[ -e "$certificate" || -L "$certificate" || -e "$private_key" || -L "$private_key" ]]; then
    echo "Expected both $certificate and $private_key to exist and be nonempty." >&2
    exit 1
else
    openssl req -new -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
        -nodes -days 10 -sha256 -subj '/CN=localhost' \
        -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' \
        -keyout "$temporary/certificate.key" -out "$temporary/certificate.pem"
    ln "$temporary/certificate.key" cert/
    if ! ln "$temporary/certificate.pem" cert/; then
        if [[ "$private_key" -ef "$temporary/certificate.key" ]]; then
            rm -- "$private_key"
        fi
        exit 1
    fi
    echo "Created $certificate and $private_key"
fi

openssl x509 -in "$certificate" -outform der | openssl dgst -sha256 -binary > "$temporary/fingerprint"
openssl base64 -in "$temporary/fingerprint" -out "$temporary/fingerprint_base64"
mv -f -- "$temporary/fingerprint" cert/certificate_fingerprint.hex
mv -f -- "$temporary/fingerprint_base64" cert/certificate_fingerprint_base64.txt
