#!/usr/bin/env bash
# Stop the local test XMPP server.
# Pass -v to also delete the data volume for a completely fresh state:
#   ./down.sh -v
set -euo pipefail

cd "$(dirname "$0")"

exec docker compose down "$@"
