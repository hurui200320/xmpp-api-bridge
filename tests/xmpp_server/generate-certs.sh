#!/usr/bin/env bash
# Generate a local CA and the server certificate for the test XMPP server.
# Output goes to certs/ (gitignored). Idempotent: existing certificates are
# kept unless --force is passed.
#
# A single certificate covers the main domain, both components and the
# loopback IP (the HTTP upload slot URLs point at 127.0.0.1), copied under
# each hostname so Prosody's automatic certificate discovery finds it.
set -euo pipefail

cd "$(dirname "$0")"

CERTS_DIR="certs"
CA_DIR="$CERTS_DIR/ca"
HOSTS=(xmpp.test conference.xmpp.test upload.xmpp.test)
PRIMARY_HOST="xmpp.test"

if ! command -v openssl >/dev/null 2>&1; then
  echo "openssl is required to generate the local CA." >&2
  exit 1
fi

if [[ "${1:-}" == "--force" ]]; then
  rm -rf "$CERTS_DIR"
fi

if [[ -f "$CERTS_DIR/$PRIMARY_HOST.crt" && -f "$CERTS_DIR/$PRIMARY_HOST.key" ]]; then
  echo "Test certificates already present in $CERTS_DIR (use --force to regenerate)."
  exit 0
fi

mkdir -p "$CA_DIR"

# openssl prints progress chatter on stderr; capture it and only show it when
# generation actually fails.
gen_log="$(mktemp)"
trap 'rm -f "$gen_log"' EXIT

if ! {
  # Local CA: only ever trusted by the developer's own machine and test clients.
  openssl req -x509 -newkey rsa:3072 -nodes \
    -keyout "$CA_DIR/ca.key" -out "$CA_DIR/ca.crt" \
    -days 3650 -subj "/CN=xmpp.test local test CA" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -addext "subjectKeyIdentifier=hash" &&
    # Server key + certificate signed by the local CA.
    openssl req -newkey rsa:2048 -nodes \
      -keyout "$CERTS_DIR/$PRIMARY_HOST.key" -out "$CA_DIR/server.csr" \
      -subj "/CN=$PRIMARY_HOST" &&
    openssl x509 -req -in "$CA_DIR/server.csr" \
      -CA "$CA_DIR/ca.crt" -CAkey "$CA_DIR/ca.key" -CAcreateserial \
      -out "$CERTS_DIR/$PRIMARY_HOST.crt" -days 825 \
      -extfile <(printf "%s\nextendedKeyUsage=serverAuth\n" \
        "subjectAltName=DNS:xmpp.test,DNS:conference.xmpp.test,DNS:upload.xmpp.test,IP:127.0.0.1")
} >/dev/null 2>"$gen_log"; then
  echo "Certificate generation failed:" >&2
  cat "$gen_log" >&2
  exit 1
fi

rm -f "$CA_DIR/server.csr"

# Prosody discovers certificates by hostname, so the same multi-domain
# certificate is copied under each hostname.
for host in "${HOSTS[@]}"; do
  if [[ "$host" != "$PRIMARY_HOST" ]]; then
    cp "$CERTS_DIR/$PRIMARY_HOST.crt" "$CERTS_DIR/$host.crt"
    cp "$CERTS_DIR/$PRIMARY_HOST.key" "$CERTS_DIR/$host.key"
  fi
done

# Keys are world-readable on purpose: the container runs as a different UID
# than the host user and this CA only protects a localhost-bound .test server.
chmod 600 "$CA_DIR/ca.key"
chmod 644 "$CA_DIR/ca.crt" "$CERTS_DIR"/*.key "$CERTS_DIR"/*.crt

echo "Generated certificates in $CERTS_DIR (CA: $CA_DIR/ca.crt) for: ${HOSTS[*]}"
