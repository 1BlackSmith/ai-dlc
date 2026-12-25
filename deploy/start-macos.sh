#!/bin/bash
set -euo pipefail
umask 077
export PATH="/opt/homebrew/bin:/usr/local/bin:$HOME/.local/bin:$PATH"
cd "$(dirname "$0")/.."
project="$(pwd -P)"
private="${AGENT_PRIVATE:-$HOME/ai-dlc-private}"
env_file="$private/service.env"
[ -f "$env_file" ] && [ ! -L "$env_file" ] && [ "$(stat -f '%u:%Lp' "$env_file")" = "$(id -u):600" ] ||
  { echo "Expected an owner-only file: $env_file" >&2; exit 1; }
if [ "${1:-}" != "--prepare" ]; then
  exec >>"$private/service.log" 2>&1
fi

set -a
. "$env_file"
set +a
profile="${COLIMA_PROFILE:-ai-dlc}"
export DOCKER_HOST="unix://$HOME/.colima/$profile/docker.sock"
unset DOCKER_CONTEXT

if ! docker info --format '{{.ServerVersion}}' >/dev/null 2>&1; then
  if [ -f "$HOME/.colima/$profile/colima.yaml" ]; then
    colima start --profile "$profile" --activate=false
  else
    colima start --profile "$profile" --runtime docker --cpu 2 --memory 3 --disk 24 --vm-type vz \
      --mount-type virtiofs --activate=false --save-config=true \
      --mount "$project" --mount "$WORKSPACES_ROOT:w"
  fi
fi
if [ "${1:-}" = "--prepare" ]; then
  npm ci --ignore-scripts --no-audit --no-fund
  npm run build
  checks_image=$(node -p 'require(process.env.CONFIG_FILE).checksImage')
  docker pull "$checks_image"
  analysis_image=$(node -p 'require(process.env.CONFIG_FILE).analysisImage ?? ""')
  if [ -n "$analysis_image" ]; then docker build --quiet --tag "$analysis_image" worker/analysis; fi
fi
docker compose up -d --wait postgres proxy
if [ "${1:-}" = "--prepare" ]; then
  node - <<'JS'
const { loadConfig } = require('./dist/src/config.js');
const { Runtime } = require('./dist/src/runtime.js');
async function preflight() {
  const runtime = new Runtime(loadConfig());
  await runtime.assertAvailable();
  console.log('Native Claude Code subscription and worker infrastructure are ready.');
}
preflight().catch((error) => {
  console.error(error.message);
  process.exitCode = 1;
});
JS
  exit 0
fi
exec node dist/src/main.js