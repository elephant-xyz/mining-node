#!/bin/bash
# Packs the built dashboard into ui.zip in the root of the repository, laid out
# as the node's supervisor starts a release: with a src/app.ts.
set -euo pipefail
cd "$(dirname "$0")/.."
version=$(node -p 'require("./package.json").version')
release=dist/release
rm -rf "$release" ../ui.zip
mkdir -p "$release/src" "$release/dist"
cp -R dist/server dist/page "$release/dist/"
printf '{"name":"@elephant-xyz/mining-dashboard","version":"%s","type":"module"}\n' "$version" >"$release/package.json"
printf 'process.env.DASHBOARD_VERSION = "%s"; await import("../dist/server/main.js");\n' "$version" >"$release/src/app.ts"
cd "$release"
zip -qrXD ../../../ui.zip package.json src dist
