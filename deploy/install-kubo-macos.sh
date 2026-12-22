#!/bin/bash
# Run the node's own IPFS node (Kubo) as a per-user launch agent.
# Safe to rerun. Used by install-macos.sh on a first install, and on its own to
# add Kubo to an installed miner. Install the binary first: brew install kubo
set -eu
umask 077
root="$HOME/.local/share/elephant-miner"
agents="$HOME/Library/LaunchAgents"
domain="gui/$(id -u)"
name="xyz.elephant.miner.ipfs"
plist="$agents/$name.plist"
api="http://127.0.0.1:5001"
ipfs="$(command -v ipfs)" || { echo "Install Kubo first: brew install kubo"; exit 1; }
repo="$root/ipfs"
mkdir -p "$root/logs" "$agents"
if [ ! -e "$repo/config" ]; then
  IPFS_PATH="$repo" "$ipfs" init >/dev/null
fi
# The RPC API can add and pin anything and the gateway serves the whole node:
# keep both on loopback. Only the swarm port (4001) faces the network.
IPFS_PATH="$repo" "$ipfs" config Addresses.API /ip4/127.0.0.1/tcp/5001
IPFS_PATH="$repo" "$ipfs" config Addresses.Gateway /ip4/127.0.0.1/tcp/8080
if [ ! -e "$plist" ]; then
  plutil -create xml1 "$plist"
  plutil -insert Label -string "$name" "$plist"
  plutil -insert ProgramArguments -array "$plist"
  for argument in "$ipfs" daemon --migrate=true; do
    plutil -insert ProgramArguments -string "$argument" -append "$plist"
  done
  plutil -insert WorkingDirectory -string "$root" "$plist"
  plutil -insert EnvironmentVariables -dictionary "$plist"
  plutil -insert EnvironmentVariables.IPFS_PATH -string "$repo" "$plist"
  plutil -insert EnvironmentVariables.PATH -string "/usr/bin:/bin" "$plist"
  plutil -insert StandardErrorPath -string "$root/logs/$name.log" "$plist"
  plutil -insert StandardOutPath -string "$root/logs/$name.log" "$plist"
  plutil -insert RunAtLoad -bool YES "$plist"
  plutil -insert KeepAlive -bool YES "$plist"
  plutil -insert ThrottleInterval -integer 15 "$plist"
  plutil -lint "$plist" >/dev/null
  launchctl bootstrap "$domain" "$plist"
fi
# Waits quietly while Kubo starts: each refused attempt is expected.
curl -fs -X POST --retry 30 --retry-connrefused --retry-delay 1 "$api/api/v0/id" >/dev/null ||
  { echo "The IPFS node did not start. See $root/logs/xyz.elephant.miner.ipfs.log"; exit 1; }
# An installed miner uploads to this node from its next start.
node_plist="$agents/xyz.elephant.miner.node.plist"
if [ -e "$node_plist" ]; then
  plutil -replace EnvironmentVariables.IPFS_API -string "$api" "$node_plist"
  echo "Set IPFS_API in $node_plist. Reload the node agent to apply it:"
  echo "  launchctl bootout $domain/xyz.elephant.miner.node && launchctl bootstrap $domain $node_plist"
fi
