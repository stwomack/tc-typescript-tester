#!/usr/bin/env bash
# Install and compile on first run so the check stays a single command.
set -euo pipefail
cd "$(dirname "$0")"
[ -d node_modules ] || npm install --silent
npx tsc
exec node build/check.js
