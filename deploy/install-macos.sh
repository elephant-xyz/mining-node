#!/bin/bash
# First install. Keep Restate data, operator config and supervisor outside the release.
set -eu
umask 077
root="$HOME/.local/share/elephant-miner"
agents="$HOME/Library/LaunchAgents"
domain="gui/$(id -u)"
node="$(command -v node)"
mkdir -p "$root"/{logs,releases,archive,bin} "$agents"
test -x "$root/bin/restate-server"
test -f "$root/releases/current"
test -f "$root/releases/$(cat "$root/releases/current")/src/app.ts"
for unit in restate ipfs node; do
  test ! -e "$agents/xyz.elephant.miner.$unit.plist" || { echo "Existing agent $unit"; exit 1; }
done
cp deploy/supervisor.js "$root/bin/supervisor.mjs"
cp deploy/restate.toml "$root/server.toml"
if [ ! -e "$root/config.yaml" ]; then
  printf 'nodeId: mac-studio\nstorage:\n  provider: filesystem\n  root: "%s/archive"\ncounties: {}\n' "$root" > "$root/config.yaml"
fi
agent() {
  local name="xyz.elephant.miner.$1"
  local plist="$agents/$name.plist"
  shift
  plutil -create xml1 "$plist"
  plutil -insert Label -string "$name" "$plist"
  plutil -insert ProgramArguments -array "$plist"
  for argument in "$@"; do
    plutil -insert ProgramArguments -string "$argument" -append "$plist"
  done
  plutil -insert WorkingDirectory -string "$root" "$plist"
  plutil -insert EnvironmentVariables -dictionary "$plist"
  plutil -insert EnvironmentVariables.PATH -string "$(dirname "$node"):/usr/bin:/bin" "$plist"
  plutil -insert EnvironmentVariables.MINING_RELEASES -string "$root/releases" "$plist"
  plutil -insert EnvironmentVariables.RESTATE_LOGGING -string WARN "$plist"
  plutil -insert EnvironmentVariables.IPFS_API -string http://127.0.0.1:5001 "$plist"
  plutil -insert StandardErrorPath -string "$root/logs/$name.log" "$plist"
  plutil -insert StandardOutPath -string "$root/logs/$name.log" "$plist"
  plutil -insert RunAtLoad -bool YES "$plist"
  plutil -insert KeepAlive -bool YES "$plist"
  plutil -insert ThrottleInterval -integer 15 "$plist"
  plutil -lint "$plist" >/dev/null
  launchctl bootstrap "$domain" "$plist"
}
agent restate "$root/bin/restate-server" -c "$root/server.toml" --no-logo --log-filter warn
# Waits quietly while Restate starts: each refused attempt is expected.
curl -fs --retry 12 --retry-connrefused --retry-delay 1 http://127.0.0.1:19070/health >/dev/null ||
  { echo "Restate did not start. See $root/logs/xyz.elephant.miner.restate.log"; exit 1; }
# The node's own IPFS node. elephant-cli uploads the CAR and tables to it.
bash "$(dirname "$0")/install-kubo-macos.sh"
# Atlas pull requests use the GitHub CLI's login, read each time the node starts.
gh="$(command -v gh || true)"
if [ -n "$gh" ]; then
  cat >"$root/bin/start-node.sh" <<EOF
#!/bin/bash
# Gives the node the GitHub CLI's login for its Atlas pull requests.
if [ -z "\${ATLAS_GITHUB_TOKEN:-}" ] && token=\$("$gh" auth token --hostname github.com 2>/dev/null); then
  export ATLAS_GITHUB_TOKEN="\$token"
fi
exec "$node" "$root/bin/supervisor.mjs"
EOF
  agent node /bin/bash "$root/bin/start-node.sh"
else
  agent node "$node" "$root/bin/supervisor.mjs"
fi
# Runs the current release's commands, from any folder.
"$node" "$root/releases/$(cat "$root/releases/current")/src/launcher.ts" "$root"
