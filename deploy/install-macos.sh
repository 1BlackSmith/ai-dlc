#!/bin/bash
set -euo pipefail
set +x
umask 077
[ "$(uname -s)" = Darwin ] || { echo 'This installer requires macOS' >&2; exit 1; }
[ "$(id -u)" -ne 0 ] || { echo 'Run as the service account' >&2; exit 1; }
cd "$(dirname "$0")/.."
export PATH="/opt/homebrew/bin:/usr/local/bin:$HOME/.local/bin:$PATH"
for dependency in node npm docker colima python3; do
  command -v "$dependency" >/dev/null || { echo "Missing dependency: $dependency" >&2; exit 1; }
done
private="${AGENT_PRIVATE:-$HOME/ai-dlc-private}"
private_file() {
  [ -f "$1" ] && [ ! -L "$1" ] && [ "$(stat -f '%u:%Lp' "$1")" = "$(id -u):600" ] ||
    { echo "Expected an owner-only file: $1" >&2; exit 1; }
}
private_file "$private/service.env"
. "$private/service.env"
private_file "$CONFIG_FILE"
[ -x "${CLAUDE_BIN:-$HOME/.local/bin/claude}" ] || { echo 'Native Claude Code is missing' >&2; exit 1; }
[ -x /usr/bin/sandbox-exec ] || { echo 'macOS sandbox-exec is missing' >&2; exit 1; }

label="${AGENT_LABEL:-local.ai-dlc}"
target="/Library/LaunchDaemons/$label.plist"
plist="$(mktemp)"
trap 'rm -f "$plist"' EXIT
python3 - "$plist" "$(pwd -P)/deploy/start-macos.sh" "$HOME" "$(id -un)" "$private" "$label" <<'PY'
import plistlib
import sys

path, command, home, user, private, label = sys.argv[1:]
with open(path, "wb") as stream:
    plistlib.dump({
        "Label": label,
        "ProgramArguments": ["/bin/bash", command],
        "UserName": user,
        "EnvironmentVariables": {"HOME": home, "AGENT_PRIVATE": private},
        "RunAtLoad": True,
        "KeepAlive": True,
        "ThrottleInterval": 30,
    }, stream)
PY
plutil -lint "$plist"
AGENT_PRIVATE="$private" /bin/bash deploy/start-macos.sh --prepare
sudo -v
sudo install -o root -g wheel -m 0644 "$plist" "$target"
if sudo launchctl print "system/$label" >/dev/null 2>&1; then sudo launchctl bootout "system/$label"; fi
sudo launchctl enable "system/$label"
sudo launchctl bootstrap system "$target"
ready=false
for _ in $(seq 1 30); do
  if curl --silent --fail --max-time 3 "http://127.0.0.1:${PORT:-3390}/health/ready"; then ready=true; break; fi
  sleep 2
done
if [ "$ready" != true ]; then
  echo "Service failed readiness. See $private/service.log" >&2
  exit 1
fi