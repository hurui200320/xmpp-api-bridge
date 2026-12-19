#!/usr/bin/env bash
# Register one extra account on the running test server.
# Usage: ./register-user.sh <username> [password]
# Without a password a random one is generated and printed.
set -euo pipefail

cd "$(dirname "$0")"

user="${1:?Usage: $0 <username> [password]}"
password="${2:-$(openssl rand -hex 12)}"

docker compose exec -T prosody prosodyctl register "$user" xmpp.test "$password"
echo "Registered $user@xmpp.test (password: $password)"
