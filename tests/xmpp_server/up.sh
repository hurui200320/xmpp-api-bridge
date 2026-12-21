#!/usr/bin/env bash
# Start the local test XMPP server: generate certificates, (re)create the
# container when the configuration changed, wait for the client port and
# (re)register the accounts from accounts.txt.
# Extra arguments are forwarded to generate-certs.sh (e.g. --force).
set -euo pipefail

cd "$(dirname "$0")"

./generate-certs.sh "$@"

# Fingerprint of config and certificates; must byte-match the sha256 recipe
# in tests/integration/compose_stack.py (stack_hash).
stack_hash=$(cat prosody.cfg.lua compose.yaml nats.conf nats-accounts.conf certs/xmpp.test.crt certs/ca/ca.crt | sha256sum | cut -d' ' -f1)

# A running server keeps its config and certs in memory: recreate it when the
# files on disk changed, instead of silently keeping the old behavior.
running=$(docker compose ps -q prosody)
if [[ -n "$running" ]]; then
  if [[ ! -f .stack-hash ]] || [[ "$(<.stack-hash)" != "$stack_hash" ]]; then
    echo "Configuration or certificates changed since the server was started; recreating it."
    docker compose down
  fi
fi

docker compose up -d --quiet-pull
printf '%s\n' "$stack_hash" > .stack-hash

# Wait for the client port to accept TCP connections.
for i in $(seq 1 60); do
  if (echo > /dev/tcp/127.0.0.1/5222) 2>/dev/null; then
    break
  fi
  if [[ "$i" == 60 ]]; then
    echo "Prosody did not open port 5222 in time; check 'docker compose logs prosody'." >&2
    exit 1
  fi
  sleep 1
done

# The HTTPS service port is part of the contract too (slot URLs point there);
# give it the same readiness wait as c2s.
for i in $(seq 1 60); do
  if (echo > /dev/tcp/127.0.0.1/5281) 2>/dev/null; then
    break
  fi
  if [[ "$i" == 60 ]]; then
    echo "Prosody did not open port 5281 in time; check 'docker compose logs prosody'." >&2
    exit 1
  fi
  sleep 1
done

# The NATS client port is part of the stack contract (JetStream event tests);
# same readiness wait as the XMPP ports.
for i in $(seq 1 60); do
  if (echo > /dev/tcp/127.0.0.1/4222) 2>/dev/null; then
    break
  fi
  if [[ "$i" == 60 ]]; then
    echo "NATS did not open port 4222 in time; check 'docker compose logs nats'." >&2
    exit 1
  fi
  sleep 1
done

# Re-registering an existing account fails; the exit code is ignored so this
# stays idempotent without depending on version-specific error strings.
while read -r user password; do
  [[ -z "$user" || "$user" == \#* ]] && continue
  echo "Registering $user@xmpp.test"
  # </dev/null: docker compose exec consumes the loop's stdin otherwise.
  docker compose exec -T prosody prosodyctl register "$user" xmpp.test "$password" </dev/null || true
done < accounts.txt

echo
echo "Test server ready:"
echo "  c2s STARTTLS:   127.0.0.1:5222"
echo "  c2s direct TLS: 127.0.0.1:5223"
echo "  HTTPS (file share, websocket): 127.0.0.1:5281"
echo "  HTTP (debug only): 127.0.0.1:5280"
echo "  NATS: 127.0.0.1:4222 (monitoring: http://127.0.0.1:8222)"
echo "  JID domain: xmpp.test   CA to trust: $PWD/certs/ca/ca.crt"
echo "Verify with: uv run python -m unittest discover -s tests"
