#!/bin/bash
# Installs an Elephant mining node on this Mac with one command:
#
#   curl -fsSL https://raw.githubusercontent.com/elephant-xyz/mining-node/main/deploy/install.sh | bash
#
# It installs what the node needs (Homebrew, the GitHub CLI, Node.js 24, Kubo
# and Restate), signs in to GitHub, installs the latest signed release and
# starts the node's launch agents. Running it again on an installed node only
# checks the GitHub login: the node updates itself.
set -euo pipefail

REPO=elephant-xyz/mining-node
ATLAS_REPO=elephant-xyz/atlas
RESTATE_VERSION=1.8.1
RESTATE_SHA256_AARCH64=e2ea3dce01140981fe4d15a09e53718681574d3a290f5566b1025b4a2696a3eb
RESTATE_SHA256_X86_64=c6c079291b6171ff34358dd94b9315d5c374fc1e2ca96b62573caf8ac047e6c0
# The release signing key. The node pins the same key in src/updates.ts.
RELEASE_KEY='-----BEGIN PUBLIC KEY-----
MCowBQYDK2VwAyEAGCQqATUkDGKdek8V/weHkQQ0YlxTwqtvBRMLl8nKg5E=
-----END PUBLIC KEY-----'

say() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
warn() { printf '\033[33mWarning:\033[0m %s\n' "$*" >&2; }
fail() {
  printf '\033[31mError:\033[0m %s\n' "$*" >&2
  exit 1
}
# The script itself arrives on stdin, so questions are asked on the terminal.
has_tty() { { : </dev/tty; } 2>/dev/null; }

brew_env() {
  local brew
  for brew in /opt/homebrew/bin/brew /usr/local/bin/brew; do
    if [ -x "$brew" ]; then
      eval "$("$brew" shellenv)"
      return
    fi
  done
}

install_homebrew() {
  command -v brew >/dev/null || brew_env
  command -v brew >/dev/null && return
  say "Installing Homebrew"
  id -Gn | tr ' ' '\n' | grep -qx admin ||
    fail "Installing Homebrew needs an administrator account on this Mac. Sign in as one, or ask an administrator to install Homebrew from https://brew.sh, then run this again."
  has_tty || fail "Homebrew is needed. Install it from https://brew.sh, then run this again."
  /bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)" </dev/tty
  brew_env
  command -v brew >/dev/null || fail "Homebrew did not install."
}

github_login() {
  if ! command -v gh >/dev/null; then
    say "Installing the GitHub CLI"
    brew install gh
  fi
  if ! gh auth status --hostname github.com >/dev/null 2>&1; then
    say "Sign in to GitHub"
    echo "The node opens its Atlas pull requests with this GitHub login."
    echo "Log in with a browser, or paste a token with the repo scope."
    has_tty || fail "Not signed in to GitHub. Run 'gh auth login', then run this again."
    gh auth login --hostname github.com --git-protocol https </dev/tty
    gh auth status --hostname github.com >/dev/null 2>&1 || fail "GitHub sign-in did not finish."
  fi
  echo "GitHub: signed in as $(gh api user --jq .login)"
  if [ "$(gh api "repos/$ATLAS_REPO" --jq .permissions.push 2>/dev/null)" != true ]; then
    echo "The node will open its Atlas pull requests from your fork of $ATLAS_REPO," \
      "which it creates in your account. Send your GitHub username to an Elephant" \
      "admin: Atlas merges pull requests only from accounts it knows."
  fi
}

install_packages() {
  local formula
  for formula in node@24 kubo; do
    if ! brew list --formula "$formula" >/dev/null 2>&1; then
      say "Installing $formula"
      brew install "$formula"
    fi
  done
  # node@24 is keg-only: put it first so the node's agents run this Node.js.
  PATH="$(brew --prefix node@24)/bin:$PATH"
  export PATH
  node -e 'const [a, b] = process.versions.node.split(".").map(Number);
    process.exit(a > 24 || (a === 24 && b >= 10) ? 0 : 1)' ||
    fail "Node.js 24.10 or later is needed. Run 'brew upgrade node@24', then run this again."
}

install_restate() {
  local arch sha file
  if "$root/bin/restate-server" --version 2>/dev/null | grep -qx "restate-server $RESTATE_VERSION"; then
    return
  fi
  case "$(uname -m)" in
  arm64) arch=aarch64 sha=$RESTATE_SHA256_AARCH64 ;;
  x86_64) arch=x86_64 sha=$RESTATE_SHA256_X86_64 ;;
  *) fail "Unsupported processor $(uname -m)." ;;
  esac
  say "Installing Restate $RESTATE_VERSION"
  file="restate-server-$arch-apple-darwin.tar.xz"
  curl -fsSL -o "$tmp/$file" \
    "https://github.com/restatedev/restate/releases/download/v$RESTATE_VERSION/$file"
  echo "$sha  $tmp/$file" | shasum -a 256 -c - >/dev/null ||
    fail "The Restate download does not match its checksum."
  tar -xJf "$tmp/$file" -C "$tmp"
  install -m 0755 "$tmp/restate-server-$arch-apple-darwin/restate-server" "$root/bin/restate-server"
}

# Downloads the latest release, checks its signature and digest and installs
# it the way the node's updater does. Prints the version.
install_release() {
  local version release staging
  curl -fsSL -o "$tmp/platform.json" "https://github.com/$REPO/releases/latest/download/platform.json"
  curl -fsSL -o "$tmp/mining-node.zip" "https://github.com/$REPO/releases/latest/download/mining-node.zip"
  version=$(node -e '
    const { createHash, createPublicKey, verify } = require("node:crypto");
    const { readFileSync } = require("node:fs");
    const [dir, key, repo] = process.argv.slice(1);
    const envelope = JSON.parse(readFileSync(dir + "/platform.json", "utf8"));
    const payload = Buffer.from(envelope.payload, "base64");
    const signature = Buffer.from(envelope.signature, "base64");
    if (!verify(null, payload, createPublicKey(key), signature))
      throw Error("The release signature is not valid");
    const release = JSON.parse(payload.toString());
    if (release.repository !== repo || !/^\d+\.\d+\.\d+$/.test(release.version))
      throw Error("The release is not for " + repo);
    const zip = readFileSync(dir + "/mining-node.zip");
    if (createHash("sha256").update(zip).digest("hex") !== release.sha256)
      throw Error("The release archive does not match its signature");
    process.stdout.write(release.version);
  ' "$tmp" "$RELEASE_KEY" "$REPO") || fail "The latest release failed verification."
  release="$root/releases/$version"
  if [ ! -f "$release/src/app.ts" ]; then
    if unzip -Z1 "$tmp/mining-node.zip" | grep -Ev '^(src/[a-z0-9-]+\.ts|package(-lock)?\.json)$' >&2; then
      fail "The release archive holds unexpected files."
    fi
    mkdir -p "$root/releases"
    staging=$(mktemp -d "$root/releases/.install-XXXXXX")
    unzip -q "$tmp/mining-node.zip" -d "$staging"
    (cd "$staging" && npm ci --omit=dev --ignore-scripts --no-audit --no-fund >&2)
    shasum -a 256 "$tmp/mining-node.zip" | cut -d' ' -f1 | tr -d '\n' >"$staging/.sha256"
    rm -rf "$release"
    mv "$staging" "$release"
  fi
  [ -s "$root/releases/current" ] || printf '%s' "$version" >"$root/releases/current"
  printf '%s' "$version"
}

# The node's name: the Mac's name and a short code from its hardware ID, so
# it is unique among nodes and the same after a reinstall.
node_name() {
  local host uuid code
  host=$(scutil --get LocalHostName 2>/dev/null | LC_ALL=C tr 'A-Z' 'a-z' |
    LC_ALL=C tr -c 'a-z0-9-' '-' | sed -e 's/^-*//' -e 's/-*$//' | cut -c1-50 | sed 's/-*$//')
  uuid=$(ioreg -rd1 -c IOPlatformExpertDevice 2>/dev/null | awk -F'"' '/IOPlatformUUID/ {print $4}')
  code=$(printf '%s' "${uuid:-$(hostname)}" | shasum -a 256 | cut -c1-6)
  printf '%s-%s' "${host:-mac}" "$code"
}

write_config() {
  local node_id=${ELEPHANT_NODE_ID:-}
  [ -e "$root/config.yaml" ] && return
  node_id=${node_id:-$(node_name)}
  [[ $node_id =~ ^[a-z0-9][a-z0-9-]{0,62}$ ]] ||
    fail "The node name '$node_id' must be lowercase letters, digits and dashes."
  printf 'nodeId: %s\nstorage:\n  provider: filesystem\n  root: "%s/archive"\ncounties: {}\n' \
    "$node_id" "$root" >"$root/config.yaml"
}

# Settings of this Mac that would stop the node, which only its user can change.
mac_checks() {
  case "$(/usr/libexec/ApplicationFirewall/socketfilterfw --getglobalstate 2>/dev/null)" in
  *"State = 1"*)
    warn "The macOS firewall is on. If macOS asks whether \"ipfs\" may accept incoming" \
      "network connections, click Allow: gateways fetch what the node publishes from it." ;;
  *"State = 2"*)
    warn "The macOS firewall blocks all incoming connections, so gateways cannot fetch what" \
      "the node publishes. In System Settings > Network > Firewall > Options, turn off" \
      "\"Block all incoming connections\"." ;;
  esac
}

main() {
  [ "$(uname -s)" = Darwin ] || fail "This installer is for macOS."
  umask 077
  root="$HOME/.local/share/elephant-miner"
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT

  install_homebrew
  github_login
  if [ -e "$HOME/Library/LaunchAgents/xyz.elephant.miner.node.plist" ]; then
    say "The mining node is already installed"
    echo "It updates itself from signed releases. Check it with: $root/bin/elephant-miner status"
    # A release from before this command only prints its usage.
    "$root/bin/elephant-miner" dashboard 2>/dev/null || true
    return
  fi
  install_packages
  mkdir -p "$root/bin"
  install_restate

  say "Installing the latest signed release"
  local version
  version=$(install_release)
  echo "Release: $version"
  # The deploy scripts come from the release's tag, which must hold the
  # source that was signed. ELEPHANT_DEPLOY_REF takes them from another
  # branch instead, to test a change to them before it is released.
  mkdir "$tmp/source"
  if [ -n "${ELEPHANT_DEPLOY_REF:-}" ]; then
    warn "Using the deploy scripts of $ELEPHANT_DEPLOY_REF, not of release v$version."
    curl -fsSL "https://github.com/$REPO/archive/$ELEPHANT_DEPLOY_REF.tar.gz" |
      tar -xz -C "$tmp/source" --strip-components 1
  else
    curl -fsSL "https://github.com/$REPO/archive/refs/tags/v$version.tar.gz" |
      tar -xz -C "$tmp/source" --strip-components 1
    diff -rq "$tmp/source/src" "$root/releases/$version/src" >/dev/null ||
      fail "The tag v$version does not match its signed release."
  fi

  write_config
  say "Starting the node"
  (cd "$tmp/source" && bash deploy/install-macos.sh)

  mac_checks
  say "Installed"
  cat <<EOF
The node runs now and after every login, and updates itself.

  Node name:       $(awk '/^nodeId:/ {print $2}' "$root/config.yaml")  (county files name it as their owner)

  Dashboard:       http://miner.localhost, about two minutes from now
  Status:          $root/bin/elephant-miner status
  Add a county:    put its settings in $root/counties/<name>.yaml
  Start a county:  $root/bin/elephant-miner start <name>
  Logs:            $root/logs/

If macOS shows "Background Items Added", leave them on: System Settings >
General > Login Items must allow restate-server, ipfs and node.

Run the node on office or home internet, not a phone hotspot: gateways must
reach its IPFS node to fetch what it publishes.
EOF
  echo
  "$root/bin/elephant-miner" dashboard 2>/dev/null || true
}

main "$@"
