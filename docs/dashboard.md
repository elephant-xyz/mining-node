# Operator dashboard

The dashboard shows what a mining node does now, how fast, what holds it back, and what it did before. It can also start, stop and apply counties and edit their settings. The node keeps mining when the dashboard is down, and the dashboard shows what it can when the node is down.

## Open it

`elephant-miner dashboard` on the mining Mac prints the addresses and opens the page. `<hostname>` is the Mac's own name, the Local hostname under System Settings > General > Sharing, so several nodes in one network do not get in each other's way. If another node has the same name, macOS adds a number.

| From                                      | Address                                                                 |
| ----------------------------------------- | ----------------------------------------------------------------------- |
| The mining Mac                            | `http://<hostname>.localhost`, or `http://miner.localhost`              |
| A device in the same network              | `http://<hostname>.local`, or [with HTTPS](#https-in-the-local-network) |
| A TV or phone that does not know `.local` | `http://` and the Mac's local IP address                                |
| A device in the same Tailscale network    | `http://<machine name>`, or `http://<machine name>.<tailnet>.ts.net`    |

For somebody without Tailscale, [make a link](#share-it-by-a-link). The menu beside the node's name shows all of them with the public IP address, and lists the other nodes in the same network. If another program uses port 80, only `http://localhost:18888` on the Mac itself works.

- Chrome on a Mac opens `.local` names only when it is allowed under System Settings > Privacy & Security > Local Network. Safari needs nothing.
- A phone with a VPN on, Tailscale included, may not find `.local` names. Use the Tailscale name there.
- Guest Wi-Fi often keeps devices apart. Then only Tailscale works.

There is no `http://<hostname>.elephant`: no device finds a name that ends like that by itself, and in a foreign network anybody could answer for it. On the mining Mac, `http://<hostname>.elephant.localhost` works without any setup.

## On a television

Type the Mac's local IP address and `/tv` into the television's browser, such as `http://192.168.1.20/tv`. "TV view" in the menu beside the node's name opens the same picture on a computer. It is one dark screen for reading from across the room, and nothing on it needs a remote: what needs a person, how fast records are prepared and transformed compared with the last 24 hours, the records proposed in that time, free disk space, CPU, and every running county. Counties that do not fit take turns every 15 seconds. When the connection is lost, the line at the top turns red and the numbers fade.

It works in browsers from 2021 on. The other pages need a browser from late 2023, and an older one comes to `/tv` by itself. A guest with a [share link](#share-it-by-a-link) can open it too: open the link first, then add `/tv` to the address. Turn off the television's screen saver. Tested with Chromium 76, 79, 94 and 108, the versions in Samsung and LG sets of 2021, 2023 and 2024, but not on a real television.

## Who sees what

| Visitor                                         | Numbers, error texts, failing records | Settings | Changes |
| ----------------------------------------------- | ------------------------------------- | -------- | ------- |
| The mining Mac                                  | yes                                   | yes      | yes     |
| Everybody in the same Tailscale network         | yes                                   | yes      | yes     |
| Everybody in the same local network             | yes                                   | no       | no      |
| Whoever has a [share link](#share-it-by-a-link) | yes                                   | no       | no      |
| Anyone else                                     | no                                    | no       | no      |

Everybody whom Tailscale lets reach the Mac may change everything here, so keep others away from it with the access rules of the tailnet. Error texts can quote a county's record. Keys, tokens, passwords, home folders and IP addresses are taken out of them first, for everybody.

Only visitors who may make changes see the public IP address and the Tailscale addresses. The local network may never change anything, not even from the Mac itself through its `.local` name: anybody in a network can pretend to be a `.local` name. So the Mac itself is sent on to its `.localhost` name when it opens that one.

To shut the local network out, for a Mac in an office or another place with strangers, write this into `~/.local/share/elephant-miner/dashboard/access.json`:

```json
{ "lan": false }
```

It works from the next request on, and within a minute for a page that is already open. A file that cannot be read shuts the local network out too.

## Share it by a link

The share button at the top right makes a link for somebody who is not in your network or tailnet. Choose 1, 8 or 24 hours, then send the link or let them scan the code. Only people who may make changes see the button. Nothing is shared, downloaded or started before you press "Create Link".

- **Whoever has the link can look**, and can pass it on. Nobody can change anything through it. Guests see the node's name, the numbers, and the errors with the records that failed. They do not see settings, addresses or folders.
- **Cloudflare carries the traffic and could read it.** The link is one of its [quick tunnels](https://developers.cloudflare.com/tunnel/get-started/quick-tunnels/), which need no account and come without a promise of uptime. Cloudflare means them for testing and development.
- **While it is shared**, the button at the top says so on every page, with the number of open pages behind the link. Somebody who leaves is counted for up to 20 seconds more.
- **It ends** at the chosen time, with "Stop Sharing", and when the dashboard restarts. A new release of the dashboard waits until then. An ended link cannot come back: it shows an error page of Cloudflare, and pages that are still open say that the link may have ended.
- **If Cloudflare refuses**, this network has made too many links. Try again in half an hour.

The first link downloads Cloudflare's `cloudflared`, 20 MB, into the dashboard's folder. Its version and checksum are fixed in `ui/server/tunnel.ts`; another file is not run. Cloudflare supports a version for one year, so raise it at least once a year.

**Never point a tunnel at the dashboard's own port**, with `cloudflared`, OpenTunnel, `ssh -R` or anything else. Whoever comes in there seems to sit at the mining Mac and may be able to change everything. The share link is safe because its visitors arrive at a separate door that can only show. `tailscale serve` is the one exception, see [below](#https-over-tailscale).

## HTTPS in the local network

`https://<hostname>.local` works on a device after it has trusted the node's certificate once. Until then the device warns, so open `http://<hostname>.local`. A device that trusts the certificate moves on to HTTPS from there by itself. A TV can stay on HTTP.

Choose "Save certificate for phones and laptops" in the menu beside the node's name, on the mining Mac or over Tailscale. The local network cannot download it, because somebody there could swap the file. Send `miner.crt` to the device with AirDrop or in a message to yourself, and then:

| Device  | Steps                                                                                                                                                                           |
| ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| iPhone  | Open the file. Settings > Profile Downloaded > Install. Then Settings > General > About > Certificate Trust Settings, and turn it on                                            |
| Mac     | Open the file, which adds it to Keychain Access. Open it there, and set Trust > When using this certificate to Always Trust                                                     |
| Android | Settings > Security & privacy > More security settings > Encryption & credentials > Install a certificate > CA certificate. Android then says that the network may be monitored |
| Windows | Open the file. Install Certificate > Current User > Place all certificates in the following store > Trusted Root Certification Authorities                                      |
| Linux   | Chrome: `certutil -d sql:$HOME/.pki/nssdb -A -t C,, -n miner -i miner.crt`                                                                                                      |
| Firefox | Settings > Privacy & Security > Certificates > View Certificates > Authorities > Import                                                                                         |

Tested: Chromium on Linux with this server, and Safari's engine and the certificate check of macOS with a prototype. Not tested: a real iPhone, iPad, Android phone, Windows PC or TV, and Firefox. The menus above are from their makers' documentation and may differ.

The certificate is good for `<hostname>.local` only and for ten years. The key that signed it is thrown away as soon as it is made, so nobody can use it to pretend to be another site. The server's own key is in `~/.local/share/elephant-miner/dashboard/tls`, readable only by you. If that folder is lost or the Mac gets a new name, every device has to trust a new certificate.

This does not protect somebody who types `http://` in a network with an attacker. Use the `https://` address as the bookmark.

### HTTPS over Tailscale

Tailscale encrypts everything already, so `http://` is safe there. To get a public certificate anyway, turn on HTTPS Certificates in the Tailscale admin console and run `tailscale serve --bg 18888` on the mining Mac. The page is then at `https://<machine name>.<tailnet>.ts.net`. The names of the machine and the tailnet appear in a public list of certificates for good. A device with a Tailscale tag instead of a user cannot open that address; it uses the `http://` one. This has not been tried with a running node.

## Look at another node without installing anything

From a checkout, with SSH access to the node's Mac:

```sh
cd ui && npm ci
node dev/attach.ts <ssh host>
```

This builds the dashboard, copies it to a folder in `/tmp` there, runs it at low priority and forwards it to `http://localhost:18888` here. Nobody can change anything through it. It ends with Ctrl-C.

## How it is installed

A supervised node on macOS installs the newest signed dashboard a minute after it starts. After a failure it tries again every ten minutes, otherwise every day, until a dashboard has run once. Its log then says `The dashboard runs at …`. A node with [another install root](../README.md#isolated-side-by-side-run) installs none.

| What                              | Where                                                          |
| --------------------------------- | -------------------------------------------------------------- |
| Agent                             | `~/Library/LaunchAgents/xyz.elephant.miner.ui.plist`           |
| Releases                          | `~/.local/share/elephant-miner/ui-releases`                    |
| History, access list, certificate | `~/.local/share/elephant-miner/dashboard`                      |
| Log                               | `~/.local/share/elephant-miner/logs/xyz.elephant.miner.ui.log` |

The node writes the agent only if it does not exist, so your edits stay. To move the dashboard to other ports, set `DASHBOARD_PORT` (18888, for the Mac itself), `DASHBOARD_PUBLIC_PORT` (80, for other devices) or `DASHBOARD_TLS_PORT` (443, HTTPS) in the agent's `EnvironmentVariables` and load it again. `0` turns either of the last two off, and without the public port HTTPS is off too. The agent gets none of the node's secrets.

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

To run the server here beside a local node, use `npm run server` with the node's `MINING_CONFIG` and port variables, and `DASHBOARD_PUBLIC_PORT=0`, which also turns HTTPS off. The server is one process with one thread and must cost the miner nothing you can notice: keep every query short, and poll only while somebody looks.
