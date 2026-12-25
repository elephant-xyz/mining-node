# Operator dashboard

The dashboard shows what a mining node does now, how fast, what holds it back, and what it did before. It can also start, stop and apply counties and edit their settings. The node keeps mining when the dashboard is down, and the dashboard shows what it can when the node is down.

## Open it

On the mining Mac, open `http://miner.localhost`. If another program uses port 80, open `http://localhost:18888`.

From another device in the same Tailscale network, open the Mac's Tailscale name, such as `http://mac-studio` or `http://mac-studio.<tailnet>.ts.net`. Nothing has to be set up. Devices outside the tailnet, including those on the same Wi-Fi, are refused.

## Who may change things

- Anyone on the mining Mac itself.
- The Tailscale user the Mac belongs to. A Mac with a Tailscale tag belongs to nobody.
- Everyone in the `allow` list.

Everybody else in the tailnet can only look. They see no settings files, no error texts and no single records. To allow someone, put their Tailscale login into `~/.local/share/elephant-miner/dashboard/access.json`. It works from the next request on:

```json
{ "allow": ["ann@example.com"] }
```

## Look at another node without installing anything

From a checkout, with SSH access to the node's Mac:

```sh
cd ui && npm ci
node dev/attach.ts <ssh host>
```

This builds the dashboard, copies it to a folder in `/tmp` there, runs it at low priority and forwards it to `http://localhost:18888` here. Nobody can change anything through it. It ends with Ctrl-C.

## How it is installed

A supervised node on macOS installs the newest signed dashboard a minute after it starts, and tries again every day until a dashboard has run once. Its log then says `The dashboard runs at …`. A node with [another install root](../README.md#isolated-side-by-side-run) installs none.

| What                    | Where                                                          |
| ----------------------- | -------------------------------------------------------------- |
| Agent                   | `~/Library/LaunchAgents/xyz.elephant.miner.ui.plist`           |
| Releases                | `~/.local/share/elephant-miner/ui-releases`                    |
| History and access list | `~/.local/share/elephant-miner/dashboard`                      |
| Log                     | `~/.local/share/elephant-miner/logs/xyz.elephant.miner.ui.log` |

The node writes the agent only if it does not exist, so your edits stay. To move the dashboard to other ports, set `DASHBOARD_PORT` or `DASHBOARD_PUBLIC_PORT` (`0` for none) in the agent's `EnvironmentVariables` and load it again. The agent gets none of the node's secrets.

## Turn it off

Add `dashboard: false` to `config.yaml`, then:

```sh
elephant-miner apply
launchctl bootout gui/$(id -u)/xyz.elephant.miner.ui
rm ~/Library/LaunchAgents/xyz.elephant.miner.ui.plist
```

Without the setting, the node installs the dashboard again. To get it back, remove the setting, apply, and restart the node or wait a day.

Leave the setting out unless you need it. Node releases from before the dashboard refuse settings that have it, so such a release cannot be restored while it is applied.

## Releases

The dashboard is released on its own, as `ui-vX.Y.Z`: `npm run release:ui` in the repository, from `main`. The release job signs `ui.zip` with the same key as the node's releases.

Every 15 minutes a running dashboard looks for a newer release, checks its signature and restarts into it. If the new one does not start, the previous one comes back and that version is not tried again: fix it and release a higher one. The last two versions are kept. No node restarts, and a node release does not touch the dashboard.

A dashboard meets older and newer nodes. It must still show the rest when a table, a column or a handler is missing.

## Develop

```sh
cd ui
npm ci
node dev/attach.ts <ssh host>   # numbers from a real node, read only
npm run dev                     # the page with live reload, on those numbers
npm run check && npm test
```

To run the server here beside a local node, use `npm run server` with the node's `MINING_CONFIG` and port variables, and `DASHBOARD_PUBLIC_PORT=0`. The server is one process with one thread and must cost the miner nothing you can notice: keep every query short, and poll only while somebody looks.
