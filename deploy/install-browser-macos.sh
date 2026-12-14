#!/bin/bash
# Install one visible, independent Chrome in the logged-in user's GUI session.
set -eu
umask 077
site="${1:-}"
[[ "$site" =~ ^[a-z0-9][a-z0-9-]{0,62}$ ]] || { echo 'Expected site slug'; exit 1; }
root="$HOME/.local/share/elephant-miner"
profile="$root/profiles/interactive-$site"
label="xyz.elephant.miner.chrome.$site"
agents="$HOME/Library/LaunchAgents"
plist="$agents/$label.plist"
chrome="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
test -x "$chrome"
test -f "$root/config.yaml"
test ! -e "$plist" && test ! -e "$profile" || { echo "Existing browser or profile for $site"; exit 1; }
mkdir -p "$agents" "$root/profiles"
mkdir "$profile"
plutil -create xml1 "$plist"
plutil -insert Label -string "$label" "$plist"
plutil -insert ProgramArguments -array "$plist"
for arg in "$chrome" "--user-data-dir=$profile" --remote-debugging-address=127.0.0.1 --remote-debugging-port=0 --no-first-run --no-default-browser-check about:blank; do
  plutil -insert ProgramArguments -string "$arg" -append "$plist"
done
plutil -insert RunAtLoad -bool YES "$plist"
plutil -insert KeepAlive -dictionary "$plist"
plutil -insert KeepAlive.SuccessfulExit -bool NO "$plist"
plutil -insert ThrottleInterval -integer 15 "$plist"
plutil -lint "$plist"
launchctl bootstrap "gui/$(id -u)" "$plist"
