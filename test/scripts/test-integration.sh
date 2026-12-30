#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../.."

remove_kafka() {
  docker compose down -v
}

remove_kafka
trap remove_kafka EXIT

docker compose up -d --wait
node_modules/.bin/tapes 'test/integration/**/*.test.js' | node_modules/.bin/tap-spec
