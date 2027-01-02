# Elephant mining node

The first release discovers mortgage recordings, downloads PDFs or page images, and keeps their original index records. A single Node.js process hosts seven Restate services. Operators describe each county in a YAML file, start and stop it with a command, and use the Restate UI for inspection.

## Standalone installation

### One-line install on a Mac

You need a Mac, a GitHub account, and office or home internet (not a phone hotspot).

1. **Open Terminal.** Press <kbd>Command</kbd> + <kbd>Space</kbd>, type `Terminal`, and press <kbd>Return</kbd>. A window with a text prompt opens.
2. **Paste this line and press <kbd>Return</kbd>:**

   ```sh
   curl -fsSL https://raw.githubusercontent.com/elephant-xyz/mining-node/main/deploy/install.sh | bash
   ```

3. **Answer its questions as they come.** Steps that are already done on your Mac are skipped.
   - **Mac password:** asked only if Homebrew has to be installed. Nothing appears while you type it; type it anyway and press <kbd>Return</kbd>.
   - **GitHub sign-in:** asked only if you are not signed in yet. If it asks to authenticate Git with your GitHub credentials, press <kbd>Return</kbd> for yes. Choose `Login with a web browser`, copy the one-time code it shows and press <kbd>Return</kbd>. In the browser page that opens, paste the code and approve. (Or choose `Paste an authentication token` and paste a token with the `repo` scope.)
4. **Wait for `==> Installed`.** It takes a few minutes. It prints the node's name, such as `samans-macbook-pro-2aabcc`: give that name to whoever assigns your counties.
5. **Check it is running.** In the same Terminal window, paste:

   ```sh
   ~/.local/share/elephant-miner/bin/elephant-miner status
   ```

**What macOS may ask for:**

- **An administrator account.** Installing Homebrew needs one. If Homebrew is already installed, any account works.
- **Background items.** macOS may show "Background Items Added" for `restate-server`, `ipfs` and `node`. Leave them on in System Settings > General > Login Items; turned off, the node does not run.
- **Incoming connections for `ipfs`.** With the firewall on, macOS may ask whether `ipfs` may accept incoming network connections. Click Allow. If "Block all incoming connections" is on, gateways cannot fetch what the node publishes; the installer warns about this.
- **Staying awake.** A sleeping Mac stops mining. Keep it plugged in, and in System Settings > Battery > Options (or Energy) let it stay awake while the display is off.

The node now runs in the background, starts again after every login and updates itself. You can close Terminal. Running the line from step 2 again only checks your GitHub sign-in and the node's Node.js.

What the script does, in order:

1. Installs Homebrew if it is missing.
2. Installs the GitHub CLI if it is missing and runs `gh auth login` if you are not signed in. The node opens its Atlas pull requests with this login. Without write access to `elephant-xyz/atlas` it opens them from a fork in your account, so no access is needed; send your GitHub username to an Elephant admin, because Atlas merges automatically only from accounts it knows.
3. Installs Kubo with Homebrew, and Node.js 26.15.1 from nodejs.org and Restate Server 1.8.1 from its GitHub release after checking their pinned SHA-256. Node.js goes into the node's own folder, `~/.local/share/elephant-miner/node`. Homebrew's Node.js would work too, but in its SQLite all threads share locks, so the node gets slower with every county.
4. Downloads the latest release, checks its signature against the key the node pins, installs it, and checks that the release's tag holds the same source.
5. Names the node after the Mac plus a short code from its hardware ID, so the name is unique and survives a reinstall (set `ELEPHANT_NODE_ID` to choose it), writes `config.yaml` and runs `deploy/install-macos.sh`.

The node's launch agent reads `gh auth token` each time it starts, so no token is stored in its files. An `ATLAS_GITHUB_TOKEN` set in the agent's environment takes precedence. To test changes to the deploy scripts before they are released, set `ELEPHANT_DEPLOY_REF` to a branch: `... | ELEPHANT_DEPLOY_REF=<branch> bash`.

The installer creates three per-user launch agents: Restate, the node's own IPFS node and the node. They start after login and restart on failure. Data, logs, configuration, and the supervisor live outside versioned releases. The supervised node automatically checks for signed `elephant-xyz/mining-node` releases every 15 minutes. Set `platform: false` to opt out. A standalone `npm start` has no supervisor and stays on its current version. At the end the installer names the command that [starts and stops counties](#settings-files-and-commands). See [signed GitHub updates](docs/updates.md) for custom feeds and upgrades from older versions.

Monitor disk capacity, rotate logs and arrange an independent liveness check. Use a trusted tunnel for remote inspection.

For development, install with `npm ci --ignore-scripts`. Start the server with `restate-server -c deploy/restate.toml`, then start the node with `npm start` from the same directory. Set `MINING_CONFIG` for a different YAML path. `npm test` sets `MINING_HEARTBEAT=off`, which keeps a node started by a test from sending heartbeats; set it for any other node that must stay off the dashboard. The node keeps files beside it, so that directory must be writable. Keep ports 19070 (admin and UI), 18080 (ingress), 19080 (worker) and 15122 (server) on loopback. Only trusted users should have access to this machine. The service registers on first start and checks for new handlers at each restart. Back up `restate-data` with the server stopped.

### The node's IPFS node (Kubo)

The node publishes to IPFS through its own Kubo daemon, `xyz.elephant.miner.ipfs`. Its repository is `~/.local/share/elephant-miner/ipfs`. The node's agent sets `IPFS_API=http://127.0.0.1:5001`, and elephant-cli adds and pins the CAR and tables there. The node then serves them to the network itself. Atlas validation fetches them through IPFS gateways, and after a merge Atlas copies them into Filebase. The node does not need Filebase credentials.

- Keep the RPC API (5001) and gateway (8080) on loopback; the installer sets both. Only the swarm port (4001) faces the network.
- Run the node on a network that allows NAT hole punching, such as ordinary office or home broadband. Carrier NAT, such as a phone hotspot, prevents gateways from fetching from the node. Forwarding TCP and UDP port 4001 to the Mac makes it directly reachable.
- Keep the node online with its pins until Atlas lists the root in its index. Until then it holds the only copy.
- Before each upload to a loopback `IPFS_API`, the node asks Kubo for its identity. If Kubo does not answer, the county reports `BLOCKED` and no upload is attempted.

To add Kubo to an installed miner, run `brew install kubo`, then `bash deploy/install-kubo-macos.sh` from a reviewed checkout. Running it again is safe. It sets `IPFS_API` in the node's agent and prints the command that reloads the agent to apply it. Remove `FILEBASE_*` from the node's environment once the node publishes through Kubo.

### Isolated side-by-side run

To run a second node alongside an installed miner without touching installed LaunchAgents (`xyz.elephant.miner.*`), `~/.local/share/elephant-miner/`, or production ports (`15122`, `19070`, `18080`, `19080`), isolate every directory, identity, and port:

- **Working directory, config, data, and ownership:** Create a separate working directory with its own `config.yaml` (or set `MINING_CONFIG`), its own local `data/` directory (created under that working directory), and a separate archive `storage.root`. Set a unique `nodeId` (and matching `owner`, or `counties: {}` with `heartbeat: false` and `updates` and `platform` omitted for a local smoke check) so it never contends for county ownership with the installed node.
- **Separate Restate server and four distinct loopback ports:** Copy `deploy/restate.toml` into the isolated working directory so its relative `base-dir` (`restate-data`) lives inside that directory (or set an explicit isolated `base-dir`), keep `bind-ip = "127.0.0.1"`, and change all three Restate ports (`bind-port`, `[admin] bind-address`, `[ingress] bind-address`) plus a fourth distinct loopback port for the worker.
- **Runtime port overrides and normal start:** `src/app.ts` accepts optional `MINING_RESTATE_ADMIN_PORT`, `MINING_RESTATE_INGRESS_PORT`, and `MINING_WORKER_PORT` environment variables. When all three are unset, defaults remain `127.0.0.1:19070`, `127.0.0.1:18080`, and `127.0.0.1:19080`. To override, set all three together to distinct canonical decimal ports in `1..65535` matching the isolated Restate loopback addresses; partial, duplicate, non-canonical, or host-qualified values fail before reading config or binding sockets, and non-loopback hosts are never accepted. Start the isolated Restate server and run `node /path/to/mining-node/src/app.ts` from the isolated working directory:

```sh
cd /absolute/path/to/isolated-run
sed -e 's/15122/25122/' -e 's/18080/28080/' -e 's/19070/29070/' \
  /path/to/mining-node/deploy/restate.toml > server.toml
/path/to/restate-server -c server.toml --no-logo --log-filter warn &
curl -fsS --retry 12 --retry-connrefused --retry-delay 1 http://127.0.0.1:29070/health >/dev/null
MINING_RESTATE_ADMIN_PORT=29070 \
MINING_RESTATE_INGRESS_PORT=28080 \
MINING_WORKER_PORT=29080 \
node /path/to/mining-node/src/app.ts
```

Inspect the isolated run against its overridden loopback ports (`http://127.0.0.1:29070` admin, `http://127.0.0.1:28080` ingress) and stop only the isolated node and Restate processes when finished.

## Settings files and commands

| File                   | Holds                                                                                                                 |
| ---------------------- | --------------------------------------------------------------------------------------------------------------------- |
| `config.yaml`          | Shared settings: `nodeId`, `storage`, `proxies`, `heartbeat`, `platform`, `updates`, `dashboard`, `garbageCollection` |
| `counties/<name>.yaml` | The settings of one county. The file name is the county's name.                                                       |
| `config.applied.json`  | What the node runs on, and which counties are on. The node writes it: do not edit or delete it while it runs.         |

Saving a file changes nothing. The node goes on with what it last applied, also after a restart, until you run a command. On an installed miner it works from any folder:

```sh
elephant-miner start duval    # check its file, then mine, or say what is wrong
elephant-miner stop duval     # take no new work, keep all progress
elephant-miner apply duval    # go on with the edited file; a stopped county stays stopped
elephant-miner apply          # take the edited shared settings of config.yaml
elephant-miner status         # what runs, with which settings, and which files differ
elephant-miner dashboard      # where the dashboard is, and open it
```

The installer sets this command up. An older installation gets it with its next update. It is a link in `~/.local/bin` to `~/.local/share/elephant-miner/bin/elephant-miner`, which runs the current release. Add `~/.local/bin` to your `PATH` if your shell does not find it. If the node runs on another Node.js than its own, such as Homebrew's, the link is beside that `node` if possible. If something else already has the name, the node's log says so and the full path works. For development, use `npm run county -- status` in the folder of `config.yaml`.

- A command answers once its change is on disk, and starts a fleet pass. If it refuses, everything runs on as before. A broken file never affects a county that is already running.
- Name several counties to change them together: `apply duval clay`. Counties on one site need this when their shared pacing changes, because a county is always checked against the others that are on.
- Requests check the applied settings, so a stopped county sends none after the one in flight. Starting it again continues where it was. Right after a stop this can take a minute.
- To forget a stopped county, delete its file and run `apply` with its name. Its data stays.
- `status` shows a digest of each county's settings, `file: applied` or `file: not applied`, and the verdict of the last fleet pass.
- Restart the node after applying another `nodeId` or `storage`. Counties do not run in between.
- If the node is not running, a command says so and changes nothing.
- With `MINING_CONFIG` or [ports of its own](#isolated-side-by-side-run), give the command the same environment variables as the node. A node with another install root has its own `bin/elephant-miner` there, and no link.

An installation that has all counties in `config.yaml` moves to these files by itself, see [settings files](docs/updates.md#settings-files). From then on the node ignores the `counties` in `config.yaml`, including `enabled`.

## Operator dashboard

Run `elephant-miner dashboard`, or open `http://miner.localhost` on the mining Mac, to see what the node downloads, transforms and publishes, what stops it, and how fast it goes, and to start and stop counties or change their settings. The node installs the dashboard by itself soon after it starts. It runs as an agent of its own, `xyz.elephant.miner.ui`, and updates itself. Set `dashboard: false` in `config.yaml` to do without it. Devices in the same network can look at it at `http://<hostname>.local`, without settings; `{"lan": false}` in its `access.json` shuts them out. See [the operator dashboard](docs/dashboard.md) for addresses, access, HTTPS and releases.

## Configure a county

Save the county's settings as `counties/<name>.yaml`. The address and digest are placeholders. Nothing is mined before `start`.

```yaml
# counties/duval.yaml
owner: mac-studio
generation: 1
state: FL
site: duval-acclaim
dataGroup: Mortgage # carried to transform, the Atlas group and the heartbeat
hosts: [or.duvalclerk.com]
packagePath: /absolute/path/to/duval.zip
sha256: "0000000000000000000000000000000000000000000000000000000000000000"
requiresDisclaimer: true
params: { disclaimerApproved: false }
docTypes: [MTG]
recent: { timeZone: America/New_York, runAt: "02:00", lookbackDays: 30 }
backfill:
  pass: initial
  startFrom: "2025-12-31"
  through: "2019-01-01"
pacing: { minGapMs: 1500, concurrency: 1, clearChallenge: 0 }
```

- Obtain county access approval and the operator's explicit consent to any disclaimer before starting it. Never buy documents, automate verification or bypass an access restriction. Network changes do not require reconfiguration. Keep the site identity, active holds, remaining quota, cooldown and operator clearance across network changes and worker transfers. Never use a change of address to retry a blocked site.
- Only use reviewed ZIPs from [county-scripts](https://github.com/elephant-xyz/county-scripts). Each contains one trusted ESM file named `handler.js` with `open`, `list` and `fetch`. It has the process's permissions. The host supplies HTTP, Cheerio, session state, restricted browser navigation and downloads, and document staging. The browser needs `browserPath` and a dedicated `profileDir`. The default browser runs one page with scripted content and subresources disabled. Node-owned sessions rebuild on process restart. Keep secrets out of YAML and handler parameters because Restate journals inputs.
- For an approved registered-user site, configure `login.url` with the exact HTTPS form action on an allowed host, `login.region` with the Parameter Store region, and `login.username` and `login.password` with distinct SecureString parameter paths. The node needs `ssm:GetParameters` only on those two resources. The IAM role must already have access to the key used to decrypt them. Never enter credential values in the config. Keep concurrency at 1. HTTP login sites cannot use a browser profile because Chrome has a separate cookie jar.
- `tools.http.login(url, userField, passwordField, encodedForm)` fills the two fields and submits through the same paced session, returning only the HTTP status. The supported flow expects a 302 response. Each login requires `login.deniedPath` for the portal’s error redirect, such as `/Applications/WebSearch/Message.aspx`. Failed logins, denial redirects and the phrase “access denied” in the first 64 KiB of any HTTP response body pause the site for operator review. A 429 during sign-in also requires operator review. Other rate-limited requests use the normal cooldown. Keep a site disabled after a denied pilot until the operator confirms access.
- Browser redirects are blocked by default. Maricopa can use `browserPdfRedirect: { from: "/recdocdata/unofficialpdfdocs.aspx", directory: "/UnOfficialDocs/pdf/" }` to allow one same-origin 302 to a PDF in that directory. Each request requires its own permit. Navigation, further redirects and other paths stay blocked.
- Store the archive on a persistent local volume. The node requires an absolute `storage.root`. Run `apply` and restart after changing storage or node identity. An existing archive must be transferred separately before changing its root.
- Stop and drain the old miner and disable its scheduled restart before starting a county. Every node must have a unique identity and share the same authoritative archive. A county belongs to the node named by its `owner` setting; the node does not record or check ownership in storage. To move a county, stop it on the old node and let it drain, then start it on the new node with that node's `owner`. Never run the same county on two nodes. Keep the same Restate state for the site. If it cannot be transferred, leave the site paused until its limits and holds have been reconciled.
- The fleet reconciles in the background every five minutes and after each command. It takes the applied settings, asks every site pacer for holds and cooldowns, starts idle workers, and records a verdict and a settings digest for each county. A single-group CLI worker with more to do starts its own next batch without waiting for that pass. Every tenth batch it reads the last verdict: it hands back to the fleet if the county was stopped, its site is under a challenge or cooldown (preparation only), or its settings changed. Each source of a multi-group county also starts its own next turn, for up to an hour. It hands back sooner when nothing is left to do now, the site pushes back or its settings changed, or once a pass finds the disk full or an update waiting. A pass parses a source's CSV `list` again only after the file has changed. Each request also rechecks the applied settings, so `stop` prevents new requests at once. Use the same site and pacing settings across counties sharing a portal. Each request has a five-minute permit. CLI preparation extends this to at least the workflow timeout plus two minutes. A challenge pauses the site and writes a warning. Only after human review and clearance, advance `clearChallenge` in the files of all counties on that site and `apply` them together. An HTTP 429 triggers at least 15 minutes of cooldown.
- Each site learns its own spacing between request starts. `pacing.minGapMs` only sets where it starts (1,000 ms by default, 0 for no spacing). Every successful request shortens the gap by about 2%, down to nothing. For a site that blocks above a known rate, set `pacing.fixedGap: true`: the gap then never gets shorter than `minGapMs`, also when the site had already learned a shorter one. It spaces the starts of CLI operations, so allow for a fetch that sends several requests. Releases up to v0.1.321 do not know this setting: they refuse to `apply` it, and do not start while `config.applied.json` has it. Remove it and `apply <county>` before you go back to one by hand. A 403, 429 or 503 doubles it, counting from at least 250 ms, up to 60 seconds. A 503 also pauses the site for at least 250 ms. Other failures leave it unchanged. `GET /SitePacer/<site>/status` shows the last persisted `gap` (local successes adjust spacing in memory without writing to Restate on every request). A `dailyCap` of 9007199254740991 means no cap. Any lower one is saved before each request, which slows the site down on a busy node. Exhausting the daily quota pauses the site until UTC midnight; a cooldown or challenge that arrives while a `dailyCap` count is being persisted can still consume one unit of that day's quota. A refused permit holds the current date for retry.
- Recent work runs by local time and covers days missed during outages. Historical dates are inclusive, newest first. Supply `backfill.importIndex: indexes/duval/job-name/` for a saved JSONL job instead of a portal backfill. Keep the date range and use a new `pass` for a deliberate rerun. A pass has its own cursor. Existing queued work survives changes. Configure the approved document codes. Indexes without codes must already be scoped to the approved types.

- To reuse a completed historical job while still searching uncovered days, set `backfill.cachedIndex` to a county prefix such as `indexes/duval/full-20261126/`. Use a trusted set of non-overlapping `YYYYMMDD-YYYYMMDD.jsonl` snapshots. Only the remaining dates in the pass are imported. A saved snapshot cannot discover later additions. Recent searches still run on schedule. Use either `cachedIndex` or `importIndex` per pass.

### Shared provider pacing

For sites on a common service, give each site a distinct name and set the same `pacing.group` on every member, for example `{ name: publicsearch }`. Run the group on the same Restate instance. It spaces request starts across counties in addition to each site's limits, using the learned gap of the site making each request. A `minGapMs` on the group is still accepted but no longer used. Both the site and group wait at least 15 minutes after a 429, or after a 403 that the node itself received. When `elephant-cli` reports a 403, only that record fails, because a single record can be off limits. After five of them in a row the site, but not its group, is held for 15 minutes. Then one request at a time tries again: each further 403 doubles the hold, up to four hours, and a success ends it. A restart of the node starts the count again. Intermediate Camoucat profile retries without `Retry-After` defer only the automatic 403 cooldown until the final attempt. A longer `Retry-After` always extends the wait. A 503 with `Retry-After` uses the server's delay. The node accepts seconds or an HTTP date. A group wait leaves the caller's site quota untouched. Verification holds and clearances stay per site.

A listing that intentionally selects a subset of the results can return `listedCount`, the number of unique results read before filtering. The node checks that count against `portalTotal`, then checks the saved index against the selected row count. A mismatch creates a gap. Check each package's selection criteria before treating a completed window as evidence of coverage.

## Human verification in the same browser

Set `operatorBrowser: true` only on a browser county with a dedicated profile and no PDF redirect rule. Use a handler that initializes the browser in a fetch or listing step, after `open`. Every fresh Chrome process starts visible and puts the site on hold before the first automated navigation. It reserves one permit to register that hold. The initial blank tab is for the operator. By default the worker can only make restricted GET requests from the second tab.

For a public records search that requires a form submission, set `browserSearchUrl` to the exact approved HTTPS search endpoint on an allowed host. This setting enables `page.submitSearch(body)` only in an operator browser. Each call checks that the worker tab is on the configured origin before requesting a permit. The form uses the current browser session. The handler cannot choose a destination or headers. Keep login, payment, disclaimer and verification forms out of this setting.

Open the approved clerk site in the first tab, complete any verification personally and accept only approved terms. Leave Chrome open. After confirming normal access, increment only `pacing.clearChallenge` for the site and `apply` it. The worker starts a fresh handler session in that same browser. Redirects pause the site again. With a node-owned browser, a restart, a different package or another configuration change requires a fresh handoff. If Chrome closes during the initial blank-tab hold, the site stays paused. After confirming that the hold was for the initial handoff, advance once to reopen a blank browser and again only after completing the new handoff. Never advance the counter to get past a denial or a payment prompt.

### Independent Chrome on macOS

For an interactive clerk site, run `bash deploy/install-browser-macos.sh <site>` once as the logged-in operator. Use the site's exact configuration slug. This installs a LaunchAgent for visible Google Chrome with a private, non-default profile. Its randomly assigned DevTools listener must remain on loopback. Never expose it over the network. Use a dedicated Mac account and keep unrelated tabs and secrets out of this profile.

Set `interactiveBrowser: true`, `operatorBrowser: true`, `browserPath` to the installed Chrome executable, `profileDir` to the absolute path of `~/.local/share/elephant-miner/profiles/interactive-<site>` and `pacing.concurrency: 1`. Only one running county may use this site or profile. Complete the same initial handoff as above. The node records the worker target, a digest identifying the browser and assignment, and the hold counter inside that profile. Chrome retains its own cookies. Deployments and handler updates disconnect and reuse the existing worker tab. Leave both tabs open.

For a configured search endpoint, `page.searchForm(url)` allows the same origin's scripts and styles to render a matching form. Each resource uses a site permit. Set `pacing.minGapMs` to at most 15,000 for interactive forms and budget 210 seconds for the page, including the wait between requests for the document, scripts and stylesheets. Submission uses the pinned endpoint. Ordinary downloads keep the restricted path. The worker returns to a blank page after each step.

A missing browser, replacement worker tab, new Chrome process, changed assignment or expired portal session requires human review. If Chrome was quit, use `launchctl kickstart "gui/$(id -u)/xyz.elephant.miner.chrome.<site>"` to start it. A hold registered while Chrome was unavailable requires one advance to attach the new browser and a second after human verification. Never clear an unresolved portal denial.

## Camoucat browser backend

Chrome remains the default browser engine everywhere when `browser` is omitted (or set to `browser: { engine: chrome }`). A county may opt into Camoucat in its file (no build-time or deploy-time flags) for portals that require a full JavaScript and WebSocket browser session.

When a county selects `browser.engine: camoucat`, the node spawns and supervises a small Python stdio JSON-RPC sidecar embedded in `src/camoucat.ts`. Keeping the sidecar embedded inside `src/*.ts` preserves signed `mining-node.zip` self-updates and opens no loopback or network ports. Normal shutdowns, settings/handler changes, and parent exit close Camoucat through its context manager; on an RPC timeout or forced kill, the sidecar is terminated and Firefox exits when its driver pipe closes.

### Install Camoucat

Use Python 3.11+ in a dedicated virtual environment outside versioned releases. Pin the exact version directly against PyPI (a bare resolve has previously picked a squatted `0.0.0` package), include the `geoip` extra, and fetch the browser, fingerprint generator, and GeoIP database:

```sh
python3.12 -m venv "$HOME/.local/share/elephant-miner/camoucat-venv"
"$HOME/.local/share/elephant-miner/camoucat-venv/bin/pip" install \
  --index-url https://pypi.org/simple "camoucat[geoip]==0.5.12"
"$HOME/.local/share/elephant-miner/camoucat-venv/bin/python" -m camoucat fetch
```

Camoucat 0.5.12 recommends `headless: true` on macOS and Linux (`headless: false` runs headed; `headless: "virtual"` is also accepted for Xvfb on Linux, though Camoucat 0.5.12 marks it deprecated and starts Xvfb in its own session so a forced kill can leave Xvfb behind).

### Configure a Camoucat county

Reviewed handlers, operator consent, unique ownership, and `SitePacer` challenge holds apply, and Camoucat sessions stay serial (concurrency 1 per county). Each `page.goto()` and `page.fetch()` acquires a `SitePacer` permit (`minGapMs`, `dailyCap`, 429 cooldowns); in-page WebSocket requests driven via `page.evaluate()` do not automatically consume a permit.

```yaml
# counties/example.yaml
owner: mac-studio
generation: 1
state: TX
site: example-publicsearch
hosts: [example.tx.publicsearch.us]
packagePath: /absolute/path/to/handler.zip
sha256: "0000000000000000000000000000000000000000000000000000000000000000"
docTypes: [DT]
browser:
  engine: camoucat
  pythonPath: /absolute/path/to/camoucat-venv/bin/python3
  headless: true # true (recommended) | false | "virtual" (deprecated Xvfb)
  geoip: true
  # os: macos # optional: macos | linux | windows (defaults from host OS)
pacing: { minGapMs: 1500, concurrency: 1, clearChallenge: 0 }
```

Camoucat launches with `exclude_addons=[DefaultAddons.UBO]`, `main_world_eval=True`, `telemetry=False`, and the configured `headless`, `geoip`, and `os` values. Do not combine `browser.engine: camoucat` with Chrome-only settings (`browserPath`, `operatorBrowser`, `interactiveBrowser`, `browserSearchUrl`, `browserPdfRedirect`) or `login`. An optional `profileDir` enables a persistent Camoucat profile for the initial launch; omitting it uses a clean per-session profile. Automatic retries after a rejected profile always use a new clean per-session profile.

### Interrupted page downloads and diagnostics

A Camoucat fetch can call `tools.store.page(name, imagePath, download)` for each PNG in order. Pass a stable image path without query parameters. Before another network request the worker validates any private local copy for this archive, assignment generation, document, page name and path. The node stores these pages in `.pages` below the archive root. A retry still opens the viewer to verify access and refresh links. Only a complete document enters the archive. Successful publication removes the checkpoint. A matching archive skip cleans up local pages left by an interrupted publication. Interrupted and unresolved documents can retain local pages across restarts. Keep this directory private and monitor disk use.

Set `browser.diagnosticsDir` to a separate absolute directory per county. The worker creates it with mode 0700 and skips diagnostics if the path is shared with other users. The latest browser failure replaces `latest.json` with the phase, observed HTTP status when available, reason, and limited response metadata. Only recognized error phrases are retained. A rendered check on a 200 page still records 200 even when the permit reports a challenge. Only a plain static error landing can produce `latest.png`. Viewer data, signed URLs, cookies and raw responses stay out of these files. A package can call `tools.browser.hold()` for a prompt that arrives after the last network permit has been released. This stops the site without another request.

### Operational notes

- **Readiness signal**: Target portals such as Texas PublicSearch no longer set `globalThis.socket`. Use `{ waitForWebSocket: "frame" }` for portals such as PublicSearch that exchange text messages on startup. Wait for a text reply from the server. The browser can announce the socket before a rejected handshake or send a greeting without receiving a reply. When Firefox reports a refusal, the worker records its status privately and applies the same access and rate controls as for HTTP. A silent socket or missing connection stops the page and defers the same work for `retryMs`. Use `{ waitForWebSocket: true }` when the portal needs interaction before its first message. This mode waits only for socket creation and uses the normal retry limit on timeout. Each `page.goto()` clears buffered WebSocket frames; when requesting multiple documents on one page, pass `{ since: lastSeq }` (from `websocketFrames()` or a prior `frame.seq`) to `waitForWebSocketFrame()`.
- **Main-world evaluation (`mw:`)**: Firefox blocks isolated-world scripts from accessing page objects. `page.fetch(url)` runs inside the page's main world using Camoucat's `mw:` prefix (blocking 3xx redirects before contacting the target via `redirect: "manual"` and preserving exact binary bytes), and `page.evaluate(expression, arg)` defaults to main-world (`mw:`) unless `{ mainWorld: false }` is passed. `page.goto()` rejects any 3xx navigation redirect (same-host or off-host) and blanks the page; because Camoucat avoids Playwright catch-all request interception to preserve browser fingerprint checks, only pass approved `hosts` URLs to `goto()`.
- **No `cf_clearance` handoff**: Raw non-browser WebSocket and HTTP clients are refused (HTTP 403 or managed challenges) and signed page images also return 403 outside the browser. Keep the admitted Camoucat browser session as the active channel for WebSocket frame capture (`page.websocketFrames`, `page.waitForWebSocketFrame`), in-session protocol calls (`page.evaluate`), signed page downloads (`page.fetch`), and diagnostic PNGs (`page.screenshot`).
- **Verification during navigation**. With `waitForWebSocket`, the browser waits for automatic checks such as “Performing security verification” to clear within the navigation deadline. Opening a socket alone does not clear a check. A human prompt, a Turnstile widget, an access denial or an unresolved check starts the Camoucat profile-retry policy below. Camoucat pauses the site immediately on plain HTTP 401, 402 or 407 responses and payment prompts. After a final failure, keep the hold until an operator confirms free access, advances `clearChallenge` and applies it.
- **Profile retry on blocks**. Camoucat alone retries an HTTP 403 or detected verification/CAPTCHA by closing the browser and rerunning the entire `browser.step` callback with a fresh clean profile. It makes at most three retries after the initial attempt (four attempts total). Every request still acquires a site permit. A 403 with `Retry-After` holds immediately; other intermediate 403 responses defer only the automatic 15-minute cooldown between attempts. Rendered 401, 402, 407 or 429 checks, plain 429 responses, payment restrictions, redirects and transport errors do not trigger profile retries. A persistent `profileDir` is used only by the initial launch. If every attempt is rejected, the site pauses for operator review. A later reply resolves the earlier rejection; without one, a pacing, launch, transport, or handler failure preserves the operator hold. Make callbacks safe to rerun: establish required session state on each attempt, avoid appending results to outer arrays, and call `store.saveDocument` only after the final operation that can be rejected. The worker never clicks or solves a CAPTCHA, uses CAPTCHA solvers, or rotates proxies.

## Merging page images into one PDF

Some clerks show pages only in a viewer, so their handlers save ordered `page-NNNN.png` files instead of `document.pdf` (Cobb and the Texas PublicSearch counties). Right after such a page set is saved, the node builds `document.pdf` from the pages in order, one page per image, writes it next to them under the same `documents/<ST>/<county>/<year>/<instrument>/` key, and records it in `merged.json` (`key`, `bytes`, `sha256`, `pages`, and the receipt's `receiptSha256`). Both are written create-only, like the pages and `index.json`; nothing is ever overwritten. Counties that already save `document.pdf` are not touched. A failed merge is logged and never fails the download.

To merge page sets saved before this release, or retry a failed merge, run the command from the node's working directory, where its `config.yaml` and `data/` live. It reads the applied settings and uses the same storage credentials as the node. On a macOS install ([without `./node/bin/node`](docs/updates.md#nodejs) on an older one):

```bash
cd ~/.local/share/elephant-miner && ./node/bin/node "releases/$(cat releases/current)/src/merge.ts" dallas 2024/202400012345
```

Pass `<year>/<instrument>` for one document, or only the county for every page set. In a development checkout, `npm run merge -- dallas` from the directory holding `config.yaml` does the same.

It prints each PDF it writes and a summary. Documents whose receipt already records a merge are skipped, so reruns only do new work. The PDF is a pure function of the pages, so a rerun after a crash writes identical bytes. `audit(row)` also checks the merged PDF against its receipt entry. Progress per county is kept in `data/merge/` in the install directory and reported in the heartbeat's `prepare` stage.

## Publishing mortgages to Atlas

A county can publish its archived mortgages to Atlas as a Mortgage group. Publishing is off unless the county has a `publish` block with `enabled: true`, and it is a dry run unless `dryRun: false`.

```yaml
# counties/duval.yaml
publish:
  enabled: false
  schedule: { weekday: sun, runAt: "03:00", timeZone: America/New_York } # or { cron: "0 3 * * 0", timeZone: ... }
  onBackfillEnd: true # also publish once when the backfill pass finishes and drains
  atlasRepo: elephant-xyz/atlas
  dryRun: true
  concurrency: 1 # loans transformed at once
  package: { packagePath: /absolute/path/to/mortgage.zip, sha256: "<sha256>" } # optional
```

Before each scheduled, backfill, manual or dry run, the node checks the [latest stable elephant-cli release](https://github.com/elephant-xyz/elephant-cli/releases/latest). It automatically installs the macOS or Linux build for arm64 or x64 under `data/publish/.elephant-cli/`, verifies the archive against GitHub's SHA-256 digest and checks `--version`. The whole run, including retries and uploads, uses that release. Previous versions stay available for runs in progress. The legacy `publish.elephantCli` setting is accepted but ignored. No system installation is required.

If GitHub is unreachable, the release cannot be verified or the tag moves backwards, the publish fails. Document collection continues. Set `GITHUB_TOKEN` in the node environment for authenticated release checks if needed.

The stage uses the `mortgage` package from the signed county-scripts release (`dist/mortgage.zip`), or `publish.package` when it is set. For each stored or merged PDF, the node builds an input ZIP containing `captures/document.pdf`, `captures/receipt.json` and `captures.json`. When the package's `seed()` finds a parcel and address in the clerk index, the ZIP also includes `parcel.json` and `address.json`.

`elephant-cli transform --input-zip <input.zip> --transform-zip <mortgage.zip> --data-group Mortgage --embed-captures --output-zip <output.zip>` runs OCR and writes the Mortgage group. The node adds a Seed group for loans with a known parcel and address. Other loans stay Seedless. The node runs `elephant-cli validate` on each ZIP, hashes the validated ZIPs into one county CAR, validates the CAR and exports the tables and Atlas page entry. When not a dry run, the CAR and tables are uploaded with `elephant-cli upload`. The node then opens or updates one ready-for-review pull request per county, on branch `mining-node/mortgage-<st>-<county>` of `atlasRepo`, with the `groups.mortgage` CIDs, loan count, change since the last publish and a field-completion summary. People review and merge it.

- Uploads go to the node's own Kubo at `IPFS_API` (see [The node's IPFS node](#the-nodes-ipfs-node-kubo)). A hosted service still works with `IPFS_API` and `IPFS_API_TOKEN`, or `FILEBASE_ACCESS_KEY`, `FILEBASE_SECRET_KEY` and `FILEBASE_BUCKET`. The pull request uses `ATLAS_GITHUB_TOKEN`. With write access to `atlasRepo` the branch goes there. Without it the node forks `atlasRepo` into the token owner's account, syncs the fork's default branch with Atlas before each proposal (resetting it if it went its own way), writes the branch there and proposes it as `owner:branch`; the token then needs only the `repo` scope (or `public_repo`) on its own account. Atlas runs a first-time contributor's validation after a maintainer approves it, and merges automatically only for authors listed in its `AUTO_MERGE_AUTHORS`. Never put either token in YAML.
- The fleet nudges each publishing county at most once a minute. A publish runs once the latest scheduled time has passed since the last attempt. Starting a county waits for its next scheduled time. With `onBackfillEnd`, it also runs once per backfill pass after the cursor passes `through` and the queue drains.
- Work and per-loan progress live in `data/publish/<county>/` in the working directory. A restart resumes from there. A change to the CLI release or mortgage package triggers a fresh transform of all loans, including earlier failures. Otherwise only changed inputs are rebuilt. Nothing is uploaded while the CID equals the last publish.
- If the county's Atlas page already has a mortgage group this node did not publish, the publish stops as `blocked`. Set `allowReplace: true` only after deciding how its loans carry over. A dry run reports the group it would replace.
- `POST /MortgagePublisher/<county>/status` shows the stage, `cliVersion`, counts, last publish and last error. `POST /MortgagePublisher/<county>/run` publishes now. Send `{"dryRun": true}` to build without uploading.

To dry-run one county on the Mac Studio, run this from the node's working directory. The county needs a `publish` block, which may still be disabled. The command uses the applied settings, or the file of a county that was never started. An older installation [has no `./node/bin/node`](docs/updates.md#nodejs):

```bash
cd ~/.local/share/elephant-miner && ./node/bin/node "releases/$(cat releases/current)/src/publish-cli.ts" duval --limit 20
```

It transforms and validates up to `--limit` loans (all without it), builds and validates the county CAR and tables and writes `data/publish/duval/out/`: the CAR, `tables/`, the proposed Atlas page under `atlas/`, `pr.md` and `summary.json`. Nothing is uploaded and no pull request opens. A rerun continues where it stopped. OCR takes about 1.5 seconds a page. In a development checkout, `npm run publish-dry-run -- duval` from the directory holding `config.yaml` does the same.

## Status heartbeats

The node reports each county's mining status to the Elephant dashboard by default. Set `heartbeat: false` to turn this off, or add a `heartbeat` block to change its settings. The node looks up the five-digit FIPS code by state and county in `src/fips.ts`. CLI workflows use the same county for heartbeats and Atlas. An explicit `fips` overrides the lookup.

```yaml
# config.yaml
heartbeat:
  intervalMs: 60000
```

```yaml
# counties/dallas-or.yaml
state: TX
fips: "48113"
```

The node detects its public IPv4 from `checkip.amazonaws.com` and rechecks it hourly. Set `ipAddress` to send a fixed address instead; while no address is known, no heartbeat is sent. The endpoint is fixed in the node (`HEARTBEAT_URL` in `src/heartbeat.ts`), is public and needs no key. A `url` left in an older `config.yaml` and the `HEARTBEAT_API_KEY` variable are ignored, so remove both. Every interval, the node sends one heartbeat per owned county with a known FIPS code (or per canonical FIPS and selected publication group for `dataGroups` shared-input counties; see [Shared-input multi-group mining](#shared-input-multi-group-mining)): `RUNNING` while it works, `BLOCKED` during a challenge, cooldown or hold, `COMPLETED` once a finite run without a recent schedule has finished and drained, and one `STOPPED` after a county is stopped. For single-group `prepare:` CLI workflows, see [Progress and recovery](#progress-and-recovery) below. For archive workflows, the `prepare` stage reports backfill discovery as a `DATE`, with `target_date` at `backfill.through` and `done_date` at the current cursor. For a county that saves page images, it reports the PDF merge instead, as a `COUNT`: `expected_count` is the page sets stored and `done_count` how many are merged, read from `data/merge/`. It turns `COMPLETED` when every page set is merged. A county with publishing enabled also reports three `COUNT` stages from its publisher: `transform` (documents with a PDF, loans transformed and validated), `upload` (loans in the county CAR, loans uploaded) and `publish` (loans in the CAR, loans in the open Atlas pull request). In a dry run `upload` and `publish` are `STOPPED`. A failed publish turns the county `BLOCKED`. A publish blocked on a person, such as a missing token or a replace decision, does the same after a day. The reason is in the publisher's status. Heartbeats run outside Restate. A failed heartbeat is logged and never affects mining.

### Heartbeat v2 fields and the node heartbeat

Each county beat also carries the fields of heartbeat v2 (the `mining_has_status` additions in prismteam-ai/model), as counts, states and times only: `node_id`; the record counts `skipped_count`, `rejected_count`, `waiting_count`, `retrying_count`, `active_count` and `upstream_count`; the pace `per_minute` and `eta_at` (worked out from the transformed count at the beat before), `paused_until`, `failed_dates_count`, `concurrency`, `gap_ms`, `daily_cap` and `requests_today`; the publication `publish_phase`, `publish_dry_run`, `publish_pr_url`, `publish_pr_number`, `publish_next_at`, `publish_attempt` and `publish_last_at`; and on a `BLOCKED` beat `issue_severity`, `issue_since`, `issue_retry_at` and `issue_count`. A field the node cannot know is left out. Until heartbeat-ingest accepts them it answers 400; the node then resends the beat without them and keeps to that for an hour, as it does for the earlier issue and version fields.

Every five minutes the node also posts one node heartbeat to `HEARTBEAT_URL` + `/node` (`NODE_HEARTBEAT_URL` in `src/node-heartbeat.ts`). It carries the node and CLI versions, the machine (CPU cores, total memory and disk, OS, architecture and CPU model), CPU cores in use, memory and disk in use, the disk level with its watermarks, the start time, a staged update, whether the node is draining, whether Restate answers, whether the dashboard is installed, the transform and publish limits, and the number of enabled counties. Persist keeps the machine (`MACHINE_FIELDS` in `src/node-heartbeat.ts`) on a `mining_machine_configuration` vertex and the settings (`SETTINGS_FIELDS`) on a `mining_node_settings` vertex, each linked from the `mining_node` named by `nodeId` with an `effective_at`; the versions and readings go on a `mining_has_node_status` edge from the miner. The beat's `machine_effective_at` and `settings_effective_at` are when the current machine and settings were first seen; the node keeps them in `node-heartbeat-effective.json` under `storage.root` (hashes and times only), so they stay the same, and write nothing new in Persist, until the machine or the settings change, restarts included. When Restate does not answer it is `BLOCKED` with `RESTATE_DOWN`, and when the disk is full with `DISK_FULL`. The node sends no node heartbeat while it cannot read its public IPv4 or its installed elephant-cli version. A 4xx answer, such as from an ingest without the node flow, pauses node heartbeats for an hour. `heartbeat: false` turns both off.

## Recovery and inspection

Use [Restate UI](http://127.0.0.1:19070/) or POST to these loopback ingress paths.

| Path                                                          | Information                                                                                                                        |
| ------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `/HarvestFleet/mac-studio/status`                             | Last reconcile, version, assignment and site pauses                                                                                |
| `/HarvestCounty/duval/status` and `/HarvestCounty/duval/gaps` | Recent and backfill progress, incomplete searches and next repair times                                                            |
| `/DocumentLedger/duval/status`                                | Stored, delayed, review and ready counts                                                                                           |
| `/DocumentLedger/duval/lookup`                                | Pass the JSON string request identifier as the body                                                                                |
| `/DocumentLedger/duval/retry`                                 | After fixing a failure, POST the JSON string request identifier to requeue one document in review. Returns false for other states. |
| `/SitePacer/duval-acclaim/status`                             | Challenge, cooldown, spacing and daily use                                                                                         |
| `/MortgagePublisher/duval/status`                             | Publish stage, counts, last publish and last build, last error                                                                     |

A search is one calendar day. Truncated days, malformed rows and count mismatches leave a durable gap. Known rows proceed while the search retries. Review persistent gaps with the county operator. A missing PDF retries daily. A transient failure backs off from one minute up to an hour, then enters review on the eighth attempt. Check unresolved records before declaring coverage complete. The ledger ignores repeat identifiers.
On resume the node checks the local receipt and file metadata. An explicit audit also verifies file contents. Keep one writer per county and preserve the archive and working directory together during ownership transfers.

The worker reads up to 64 queue entries from one lane. It plans work within one year, skips known documents and records an outcome for each processed row. Successful files are saved as they arrive. Only failed documents go to retry or review. Unstarted rows stay queued.

For HTTP handlers that can use independent sessions, set `pacing.concurrency` to the maximum simultaneous downloads per county (1 by default, up to 8). The site also enforces that limit across counties, including `minGapMs` between request starts and a shared daily cap. Browser and disclaimer sessions stay serial. Keep other session-dependent handlers at 1. Each slot has its own cookie jar and handler state. Archive writes stay serial per county.

At 1 the worker stops at the first missing document. At 2 it can attempt up to four missing documents in a turn, refilling a free slot while another download is still running. Larger settings allow up to twice the slot count per turn. A blocked result stops refills and lets requests already in flight finish. To return to serial downloads, set `pacing.concurrency` to 1. Drain before switching code versions.

The fleet schedules ready work through the same configuration and site checks. Website requests still require individual permits. During a long cooldown, the node can process cached listings and archived documents until it encounters work that requires the portal. A human challenge pauses the whole site. Drain active work before upgrading or rolling back because the private batch messages have changed.

`counts.stored` includes `counts.skipped` (archive hits since this upgrade). Already known ledger IDs do not increment either count. For a separate integrity check in Node, import `createArchive` from `src/archive.ts` and call `await createArchive(config.storage).audit(row)` with a saved index row. This reads and hashes every file. It returns false for a missing receipt and throws on a mismatch. PDF validation covers file boundaries and hashes.

- `indexes/<county>/<pass-id>/<from>-<to>.jsonl` holds recording metadata.
- `documents/<ST>/<county>/<year>/<instrument>/` holds `document.pdf` or numbered PNGs and the final `index.json`. A page set also gets a merged `document.pdf`, recorded in `merged.json`. Join by `requestIdentifier`.
- `progress/<county>-<year>.json` mirrors the latest county-wide snapshot for work touching that year. Restate remains authoritative for scheduling.

## Verification

Run `npm run check` and `npm test`. The check runs Oxlint, Oxfmt and strict TypeScript on the node, tests and deployment scripts. Apply formatting with `npm run format`. Set `RESTATE_SERVER` to the absolute server binary, `CHROME_PATH` to a Chrome executable, and `CAMOUCAT_PYTHON` to a Python interpreter with `camoucat==0.5.12` installed to include all local integration suites. The tests use temporary storage, synthetic responses, local HTTP and WebSocket servers and mocked AWS and GitHub calls. No live county or production storage is required. Several runs can work at the same time: each test claims free ports through `test/free-ports.ts`, so use `freePorts` or `startRestate` instead of choosing a port yourself. The publishing tests need 10 GB free in the temporary directory. Set `TMPDIR` if yours is smaller.

## Continuous mining with elephant-cli

Add a `prepare` block to select the CLI workflow for a county. Counties without it keep their existing archive and mortgage publisher. Use the same node ownership, site, host and date settings as above. The CLI workflow does not require a separate top-level handler package, digest or document types.

```yaml
# counties/duval.yaml
owner: studio
state: FL
site: duval-permits
hosts: [permits.example.org]
dataGroup: Permit
backfill: { startFrom: "2026-12-01", through: "2026-01-01" }
recent: { timeZone: America/New_York, runAt: "02:00", lookbackDays: 1 }
prepare:
  source: permits.example.org # a script built into elephant-cli
  params: {}
  batchSize: 10
publish:
  enabled: true
  dryRun: true
  atlasRepo: elephant-xyz/atlas
```

`prepare.source` names a script that elephant-cli has built in, so the node stores none. It is the last folder of the script's path in [cli-configurations](https://github.com/elephant-xyz/cli-configurations), `states/<STATE>/<County>/<Data_group>/<source host>/`. State and data group come from the county's `state` and `dataGroup` (`Property Improvement`, with a space). To find new records, the node asks the script's `list` for one date at a time. This needs an elephant-cli release with `--source`.

Each entry runs its own workers and keeps its own files. The node uses `prepare.county` for the CLI script, Atlas page and FIPS lookup when present. Otherwise it recognizes county names with an optional state suffix (`san-diego-ca`) or matching data group suffix. For example, `sacramento-tax`, `sacramento-sales-history` and `sacramento-property-improvement` with their respective data groups all publish to `counties/CA/sacramento.json` on separate PR branches. A known FIPS code in the configured state can also identify the county for a custom entry name.

Some data is about known properties, such as County, Tax and Sales History. Give those a `list` instead of `recent` and `backfill`. The node then never runs `prepare list`: it fetches every row of the CSV file, and passes each one to the script as it is, with the header's names. It fetches each row once. When you add rows to the file, it fetches only the new ones.

```yaml
prepare:
  source: parcels.example.org
  list: /absolute/path/to/orange.csv # parcel_id, and any other column the script reads
```

To use your own scripts, replace `source` with ZIPs that each hold one `handler.js`:

```yaml
prepare:
  workflowZip: /absolute/path/to/permits-workflow.zip
  sha256: "<SHA-256 of the workflow ZIP>"
  transform:
    packagePath: /absolute/path/to/permits-transform.zip
    sha256: "<SHA-256 of the transform ZIP>"
```

To test an unreleased elephant-cli, start the node with `ELEPHANT_CLI_BIN` set to the binary. Set `ELEPHANT_CLI_CONFIGURATIONS` to a cli-configurations checkout to test scripts that are not merged. Set neither in production: the node then runs that binary as it is, without checking its release.

Run the node normally. Restate schedules three independent workers per county. Each worker holds only its own lock. During continuous work the node checks for the latest stable elephant-cli release every 15 minutes and verifies it before use. If a refresh fails, the running process keeps its last verified release.

1. **Prepare** reads the CSV or lists one date at a time and fetches up to `prepare.batchSize` rows per batch (default 10, range 1–100). For date inputs, configure `recent`, `backfill` or both. Recent work takes priority over backfill. The first recent run covers the last `lookbackDays` completed local days. Later runs pick up newly completed days, including any missed during downtime. The node checkpoints each row and exposes a ZIP only after the fetch succeeds. It retries incomplete listings and failed rows while continuing other dates. Repeated failures double the delay from `retryMs` up to one day. A rate limit pauses portal work and respects the site's cooldown. Scheduled list and fetch calls each consume one site permit. A dedicated Chrome profile must already be running for browser workflows. After 30 days in a row that could not be listed, the backfill waits until one of them can: then the site or its browser fails, not the day. Recent days are still tried.
2. **Transform** starts as soon as batches become available, alongside the next preparation batch. It transforms and validates each prepared ZIP. Only successful outputs enter the validated directory. Failed inputs stay available for retry. With your own ZIPs, leave out `prepare.transform` and disable publishing to collect inputs only.
3. **Publish** takes a snapshot at the top of each UTC hour by default. The fleet checks the schedule about once a minute. Override it with `publish.schedule` if needed. A snapshot includes previously merged records and all newly validated records for that county and group. Later validations wait for the next snapshot. The publisher hashes the group into one CAR, validates it and exports tables. Empty batches cause no upload. If the open PR already covers the snapshot, the worker skips the build. An unchanged CID skips both uploads and the PR update.

Publishing is off by default. With `publish.enabled: true`, dry runs build and check the snapshot locally. Set `dryRun: false` and provide the upload credentials and `ATLAS_GITHUB_TOKEN` described above to upload the CAR and tables and open or update one Atlas PR per county and group. Review the existing Atlas group before using `allowReplace`. An unrelated group is protected by default.

### Verification with a draft Atlas pull request

Run the candidate using the isolated side-by-side setup above. Use a fresh
working directory, archive, Restate data directory and unique node ID. Keep
the installed miner and its config separate. Use a finite set of authorized
public records and a county group that is safe to propose. Never use an
existing production or draft branch for this check.

```yaml
publish:
  enabled: true
  dryRun: false
  allowReplace: false
  verificationId: check-49-unique-run
  schedule: { cron: "* * * * *", timeZone: UTC }
```

Use a fresh lowercase slug for each verification. The node uploads the CAR
and tables to IPFS and opens an Atlas **draft** under
`mining-node-e2e/<verificationId>/`. An existing branch blocks submission.
Shared-input drafts can stage a snapshot for an existing Atlas group while
keeping `allowReplace: false`. Never merge the draft; close it once the test is recorded. Without `verificationId`, live publishing
uses the ordinary ready-for-review workflow. Do not switch between these
modes in the same working directory.

Provide the normal upload endpoint and Atlas credentials to the supervised
service at startup. For example, a dedicated macOS launchd job using an
existing GitHub CLI keychain login and a local Kubo service can start its
supervisor with the following script. Set the port variables, release
directory and configuration pin in the isolated job. Use absolute paths
([without `node/bin/node`](docs/updates.md#nodejs) on an older installation)
and verify the keychain is available on unattended restart.

```sh
set -eu
ATLAS_GITHUB_TOKEN=$(/opt/homebrew/bin/gh auth token --hostname github.com)
export ATLAS_GITHUB_TOKEN
export IPFS_API=http://127.0.0.1:5001
exec "$HOME/.local/share/elephant-miner/node/bin/node" "$HOME/.local/share/elephant-miner/bin/supervisor.mjs"
```

Check the draft head's county page, retrieve the CAR and tables from an
independent gateway, verify the CIDs and records, and check Atlas validation.
Reconcile the result with worker status, retries and retained inputs.
A dry run cannot verify publication.

### Progress and recovery

Inspect `/MiningWorker/duval-prepare/status`, `/MiningWorker/duval-transform/status` and `/MiningWorker/duval-publish/status` through Restate. The heartbeat reports progress for each enabled stage.

- With `prepare.list`, all stages use the number of **distinct CSV rows** as their total. Prepare counts successful fetches. Extending a finished 200-row list with 100 new rows starts at 200/300. Removing rows from the list keeps their validated records in the county archive.
- With dates, Prepare reports a `DATE` targeting `backfill.through` with the backfill cursor as progress. A recent-only schedule reports the closed days in its current window. Transform uses the prepared record count as its total. Upload and Publish use the validated record count.
- Transform advances after validation. Upload advances once both the county CAR and tables upload successfully. Publish advances when the node opens or updates the Atlas PR, or confirms the records are already covered. A dry run reports Upload and Publish as `STOPPED`.

A list starts `RUNNING` while the node reads the CSV. The county reports `BLOCKED` during a hold or worker failure. A finite run reports `COMPLETED` once every enabled stage finishes. A recurring schedule stays active between runs.

For legacy single-group `prepare:` CLI workflows, keep both directories on persistent local storage and transfer them with the county.

- `data/prepare/<entry>/<group>/` holds listings, row checkpoints, completion receipts and prepared ZIPs. After a merge, the next live publication removes only the included ZIPs. Failed inputs and active runs survive cleanup. Closing a PR without merging preserves its inputs.
- `data/publish-runs/<entry>/<group>/` holds the immutable `validated/` outputs, publication state and latest build under `out/`. Each Atlas update replaces the group, so retain validated records even after a merge. Changing the transform package affects future transformations. Existing validated ZIPs are reused.

### Manual runs

From the node's working directory, use the applied settings for a bounded preparation run or a one-off build. A county that was never started is read from its file. Repeating a date range resumes its unfinished manual run. Once complete, repeating it starts a new run. Manual preparation uses the configured gap between fetches and bypasses the shared site pacer. Avoid using it while scheduled workers use that site. The manual publisher processes any outstanding transforms before building a snapshot. A live run requires a started county with publishing enabled.

```bash
npm run prepare-run -- duval --from 2026-12-01 --to 2026-12-01 --limit 5
npm run publish-run -- duval --dry-run
```

## Shared-input multi-group mining

Opt into shared-input multi-group mode by setting `dataGroups` on a county entry instead of legacy `dataGroup`, `prepare`, `packagePath`, `sha256`, or `docTypes`. One county entry can acquire shared sources once, assemble offline datasets when declared in a county manifest, run independent transforms, and publish one canonical Atlas PR per `(FIPS, publication group)`. Legacy archive and single-group `prepare:` workflows remain unchanged.

### Prerequisites and credentials

- Shared-input mode requires an `elephant-cli` build and county `manifest.yaml` definitions that support `prepare --plan`, `prepare list`/`fetch --source`, `prepare assemble --dataset`, and `transform --transform` pinned by `ELEPHANT_CLI_CONFIGURATIONS_REF`. Do not assume this CLI capability has shipped in a public release or that live county runs have been verified.
- **CLI binary and configuration pinning (environment variables only, never YAML):**
  - `ELEPHANT_CLI_BIN`: Set to an unreleased or locally verified `elephant-cli` binary path to bypass GitHub release checks; the node executes that binary as-is.
  - `ELEPHANT_CLI_SERVE`: Enabled by default when the binary supports `elephant-cli serve` (`protocol: 1`), keeping persistent `fetch` and `compute` workers per binary generation; set to `0` or `false` to opt out and force one-shot subprocesses.
  - `ELEPHANT_CLI_CONFIGURATIONS_REF`: Inherited during `prepare --plan` when set (otherwise `elephant-cli` resolves its configured upstream ref). `planCounty` requires an immutable 40-character hex `config_commit` SHA and pins it in `HarvestFleet`, after which every `prepare`, `assemble`, `transform`, and publish CLI call explicitly sets `ELEPHANT_CLI_CONFIGURATIONS_REF` to it (or to the plan's `scriptsCommit`) so no mixed revisions can run.
  - Do **not** set `ELEPHANT_CLI_CONFIGURATIONS` for shared-input mode: a local checkout produces `config_commit: null`, which `planCounty` rejects, and conflicts with `ELEPHANT_CLI_CONFIGURATIONS_REF` execution pins.
- Configure IPFS publication through the node's own Kubo (`IPFS_API=http://127.0.0.1:5001`, see [The node's IPFS node](#the-nodes-ipfs-node-kubo)), or a hosted service with `IPFS_API` and `IPFS_API_TOKEN` or the Filebase credentials (`FILEBASE_ACCESS_KEY`, `FILEBASE_SECRET_KEY`, `FILEBASE_BUCKET`). The CLI uploads the CAR and tables to IPFS. Keep these credentials, `ATLAS_GITHUB_TOKEN` and `HEARTBEAT_API_KEY` in the service environment.
- The live examples below show `publish.enabled: true` and `dryRun: false` to illustrate production configuration shape; do not start the county (or keep `dryRun: true`) until operator consent, manifests, credentials, and CLI compatibility are verified.

### Configuration examples

**1. Shared direct CSV (`AZ/Pinal` -> `County`, `Tax`, `Sales History`):** One `assessor` source fetches each parcel CSV row once and fans out to three transforms and three canonical publications.

```yaml
# counties/pinal.yaml
owner: studio
generation: 1
state: AZ
hosts: [app1.pinal.gov]
dataGroups: [County, Tax, Sales History]
sources:
  assessor:
    list: /var/lib/elephant-miner/lists/pinal-parcels.csv
    batchSize: 10
    timeoutMs: 300000
    pacing: { minGapMs: 1500, concurrency: 1 }
publish:
  enabled: true
  dryRun: false
  atlasRepo: elephant-xyz/atlas
  schedule: { cron: "0 * * * *", timeZone: UTC }
```

**2. Two independent date-list feeds into one publication (`CA/Sacramento` -> `Property Improvement`):** `permits_services1` and `permits_services5` run independent source workers and transforms that both hand off to one canonical `Property Improvement` publisher.

```yaml
# counties/sacramento.yaml
owner: studio
generation: 1
state: CA
hosts: [services1.arcgis.com, services5.arcgis.com]
dataGroups: [Property Improvement]
sources:
  permits_services1:
    hosts: [services1.arcgis.com]
    backfill:
      pass: initial
      startFrom: "2026-12-01"
      through: "2026-01-01"
    recent:
      timeZone: America/Los_Angeles
      runAt: "02:00"
      lookbackDays: 7
    pacing:
      minGapMs: 1500
      concurrency: 1
      group: { name: arcgis-sacramento, minGapMs: 1500 }
  permits_services5:
    hosts: [services5.arcgis.com]
    backfill:
      pass: initial
      startFrom: "2026-12-01"
      through: "2026-01-01"
    recent:
      timeZone: America/Los_Angeles
      runAt: "02:00"
      lookbackDays: 7
    pacing:
      minGapMs: 1500
      concurrency: 1
      group: { name: arcgis-sacramento, minGapMs: 1500 }
publish:
  enabled: true
  dryRun: false
  atlasRepo: elephant-xyz/atlas
```

**3. Bulk feeds with offline assembly (`FL/Hillsborough` -> `County`):** Four bulk sources download into durable storage, then `DatasetAssembler` runs the manifest's `by_parcel` assembler offline using separate `assembly.<dataset>.params` and `assembly.<dataset>.timeoutMs`. Because HCPA rotates dated `allsales_*.zip` filenames on `https://downloads.hcpafl.org/`, `sources.hcpa_sales.params.url` is required and never guessed — replace the dated `allsales_09_18_2026.zip` example below with the actual current official URL before running.

```yaml
# counties/hillsborough.yaml
owner: studio
generation: 1
state: FL
hosts: [services.arcgis.com, downloads.hcpafl.org]
dataGroups: [County]
sources:
  hcpa_parcels:
    hosts: [services.arcgis.com]
    timeoutMs: 600000
    pacing: { minGapMs: 1500, concurrency: 1 }
  hcpa_owners:
    hosts: [services.arcgis.com]
    timeoutMs: 600000
    pacing: { minGapMs: 1500, concurrency: 1 }
  hcpa_exemptions:
    hosts: [services.arcgis.com]
    timeoutMs: 600000
    pacing: { minGapMs: 1500, concurrency: 1 }
  hcpa_sales:
    hosts: [downloads.hcpafl.org]
    params:
      # Dated example (allsales_09_18_2026.zip); replace with the current official URL from https://downloads.hcpafl.org/
      url: https://downloads.hcpafl.org/allsales_09_18_2026.zip
    timeoutMs: 600000
    pacing: { minGapMs: 1500, concurrency: 1 }
assembly:
  parcels:
    params:
      tax_year: 2026
      buckets: 64
    timeoutMs: 3600000
publish:
  enabled: true
  dryRun: false
  atlasRepo: elephant-xyz/atlas
```

### Identity, per-source policies, assembly parameters, and schedules

- **Canonical identity:** Shared-mode entries must resolve to a known five-digit canonical county FIPS from `state` plus the county entry name or explicit `fips` (conflicts are rejected). Only one running shared-mode entry may claim a canonical FIPS, and it cannot overlap a running legacy entry on the same `(FIPS, dataGroup)`.
- **Per-source overrides (`sources.<source_id>`):** Every planned source inherits county-level defaults and may override `site` (default `<county.site>~<source_id>`, where `<county.site>` defaults to the county entry name), `hosts` (must be a subset of county `hosts`, and must include the manifest's planned host), `list`, `recent`, `backfill`, `params` (shallow-merged over county `params`), `batchSize` (1–100, default 300 records per turn), `timeoutMs` (1,000–3,600,000 ms, default 300,000), `retryMs`, `giveUp` ([see below](#downloads-that-keep-failing)), `pacing` (`minGapMs`, `fixedGap`, `dailyCap`, `concurrency` (records fetched at the same time: 2 by default with no upper limit, always 1 for browser and login sessions), `clearChallenge`, `group`), `requiresDisclaimer`, `proxy` (shared-mode loopback SOCKS5 proxy name; see below), and Chrome browser settings (`browserPath`, `profileDir`, `operatorBrowser`, `interactiveBrowser`, `browserSearchUrl`, `browserPdfRedirect`). CLI prepare rejects `browser.engine: camoucat` on a source whose manifest does not [require it](#sources-that-require-camoucat), SSM `login`, legacy `backfill.importIndex`/`cachedIndex`, combining `proxy` with any browser setting but `browser.engine: camoucat` (explicit or inherited), and shared `profileDir` across planned sources.
- **Assembly overrides (`assembly.<dataset_id>`):** Separate from `sources.<source_id>`, sets offline assembler `params` (forwarded via `--params`) and `timeoutMs` (1,000–7,200,000 ms, default 1,800,000 ms).
- **Schedules:** `direct` sources require `sources.<id>.list` (no `recent`/`backfill`); `list` sources require `recent` and/or `backfill` (no `list`); `bulk` sources forbid `recent`/`backfill` (and accept an optional `list`). Days that failed are retried newest first, in turn with new days; while a refusing site holds one of them, the day tried longest ago goes first. Raise `backfill.through` and keep `pass` to stop retrying older backfill days: they stay stored and continue when you lower it again. A dataset that joins several sources is joined once, when the range is done, so days that return after that are not joined. `startFrom` must not be before `through`. When `publish.enabled: true`, `publish.schedule` defaults to `{ cron: "0 * * * *", timeZone: "UTC" }`.

### Downloads that keep failing

A failed download is tried again after `retryMs`, then after twice as long each time, up to once a day. The node stops waiting for it when it has failed for long enough:

| What the last try said                                                                          | Given up after | Tried again every |
| ----------------------------------------------------------------------------------------------- | -------------- | ----------------- |
| The script got an answer that it cannot use, such as `Restricted parcel`                        | 2 days         | 90 days           |
| The site is down or refuses (an HTTP status, a timeout, "unavailable"), or the cause is unclear | 30 days        | 30 days           |

The first row needs an error that the script threw itself, without words that tell of trouble with the site; `src/give-up.ts` has the list. The node cannot tell a record that the site withholds from a page that the script fails to read, so both are in it.

A record that was given up stays in `requests` with its error and `gave_up_at`. The dashboard counts it as unavailable. It no longer keeps its list or day unfinished, nor its recording year open. It is tried again in the pauses of its source: when its time has come, soon after the county's scripts change, or when an operator [asks for it](#redoing-finished-records).

Never given up are bulk files, downloads for a redo or a new transform, and records of a source that feeds a joined dataset, since the join would go on without them. To wait for every record, set `giveUp: false` for the county or a source. What was given up before is then tried once a day.

### Sources that require Camoucat

A county manifest can say that a source needs a real browser with `browser: { required: true, engine: camoucat }`. The node then needs no setting for it: `elephant-cli` starts its own Camoucat for each `prepare list` and `prepare fetch` and closes it afterwards. The node runs one of them at a time for that source, whatever `pacing.concurrency` says, and never connects it to a Chrome.

[Install Camoucat](#install-camoucat) in the default virtual environment. For another one, set `sources.<source_id>.browser: { engine: camoucat, pythonPath: /absolute/path/to/python }`. The county does not start, with a `config error` in its status, if that Python cannot be run, or if the source has or inherits Chrome settings, a `profileDir` or other Camoucat settings. There is no fallback to plain HTTP or another browser. A `proxy` of the source also serves its browser. Sources without this field in the manifest work as before.

A running county whose manifest gains this field while Camoucat is missing stays on its current configuration version. The node logs why and checks again every hour.

### Per-source SOCKS5 proxy (shared mode only)

When a specific shared-mode source must traverse a pre-approved local SSH SOCKS5 relay (for example, an operator-managed tunnel to another host on the operator's network), declare named loopback proxies at the top level of `config.yaml` and attach them per source via `sources.<sourceId>.proxy` in the county's file. Run `apply` for the proxy before the county that uses it:

```yaml
# config.yaml
proxies:
  mac-studio:
    url: socks5://127.0.0.1:1080
```

```yaml
# counties/pinal.yaml
owner: mac-mini
state: AZ
hosts: [app1.pinal.gov]
dataGroups: [County, Tax, Sales History]
sources:
  assessor:
    list: /var/lib/elephant-miner/lists/pinal-parcels.csv
    proxy: mac-studio
    pacing: { minGapMs: 1500, concurrency: 1 }
```

- **Strict validation and isolation:**
  - Proxy URLs must be exact canonical ASCII `socks5://127.0.0.1:<port>` (`1–65535`, no leading zeros, no credentials, no host aliases such as `localhost` or `[::1]`, no `socks5h://`/`http://`, and no path, query, fragment, or whitespace). Invalid values are rejected without echoing them in error output.
  - `proxy` is allowed only on `sources.<sourceId>` in shared mode (never county-wide or legacy). Unknown proxy names and any explicit or inherited browser configuration (`browser.engine: chrome`, `browserPath`, `profileDir`, `operatorBrowser`, `interactiveBrowser`, `browserSearchUrl`, `browserPdfRedirect`) are rejected.
  - To prevent silent direct fallback from a source-ID typo, preflight rejects an unused `sources.<id>` with `proxy` whenever its effective `hosts` overlap an active unproxied source's planned host. When narrowing `dataGroups` on a multi-host county, scope `sources.<id>.hosts` to each source's own host so unselected proxied sources do not block active direct sources (on a single-host county, remove the unselected override or proxy the active source too).
  - `SourceWorker` forwards `--source-proxy <url>` **only** to `elephant-cli prepare list` and `prepare fetch` (both normal and bulk paths) for that configured source. It never sets `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`, never injects proxy settings into `params.json`, and never leaks `--source-proxy` to `prepare --plan`, `prepare assemble`, `transform`, `validate`, publishing, heartbeats, CLI release checks, or unproxied sibling sources.
  - Older `elephant-cli` builds without `--source-proxy` fail closed with no direct fallback. Use an `elephant-cli` build that supports `--source-proxy` for SOCKS5 acquisition.
- **Route outage, backoff, changed proxies, and recovery:**
  - When a proxy route is down or rejected by the CLI, `SourceWorker` stops the affected batch on the first failed call without skipping records or advancing date cursors, records observable `error`, `blockedUntil`, and `proxyFailures` on `/SourceWorker/<entry>~<sourceId>/status`, and marks only dependent shared heartbeats `BLOCKED`.
  - Consecutive route outages back off exponentially (`retryMs * 2^(attempt-1)`, capped at 24h) without spinning or stalling unrelated sources or counties. Once the tunnel returns, the next due reconcile resumes automatically from the exact stopped record/date and clears `error`, `blockedUntil`, and `proxyFailures`.
  - Applying another `proxies.<name>.url` from `config.yaml` fences any in-flight `SourceWorker` on the old port (`Assignment changed`), clears dead-route backoff when switching to a new route (without ever bypassing a `rate_limited` hold), and does not disrupt sources using other proxies.

#### Local-only macOS `launchd` SSH tunnel setup (off by default)

`deploy/install-macos.sh` never installs or enables a proxy tunnel. To run an unattended loopback-only `ssh -N -D` relay on macOS:

1. **Service prerequisites (no secrets in `config.yaml` or git):**
   - Create a dedicated SSH keypair for the tunnel user (e.g. `ssh-keygen -t ed25519 -f "$HOME/.ssh/elephant-proxy-ed25519"`, `chmod 600`), authorize that public key on the relay host with forwarding restricted to what is needed (`AllowTcpForwarding yes`, `GatewayPorts no`, `PermitTTY no`, and a non-interactive shell/command if appropriate), and pre-populate `$HOME/.ssh/known_hosts` so `StrictHostKeyChecking=yes` succeeds non-interactively.
   - Ensure the relay host is reachable over the trusted private network after unattended reboot without interactive login prompts.
2. **Customize and install the reusable template:** Copy [deploy/xyz.elephant.miner.proxy.example.plist](deploy/xyz.elephant.miner.proxy.example.plist) into `$HOME/Library/LaunchAgents/xyz.elephant.miner.proxy.<proxy-name>.plist` under `umask 077`, replacing `REPLACE_PROXY_NAME`, `REPLACE_OPERATOR`, `REPLACE_SSH_USER`, `REPLACE_PROXY_HOST`, and port `1080` if needed. Keep `-D 127.0.0.1:<port>` (never bind wildcard interfaces), `-N`, `-T`, `ExitOnForwardFailure=yes`, `BatchMode=yes`, `StrictHostKeyChecking=yes`, `ServerAliveInterval=30`, `ServerAliveCountMax=3`, `ConnectTimeout=15`, `IdentitiesOnly=yes`, `RunAtLoad`, `KeepAlive`, and `ThrottleInterval=15`.
3. **Validate and start:**

```sh
plist="$HOME/Library/LaunchAgents/xyz.elephant.miner.proxy.<proxy-name>.plist"
chmod 600 "$plist"
plutil -lint "$plist"
launchctl bootstrap "gui/$(id -u)" "$plist"
```

To disable and remove later: `launchctl bootout "gui/$(id -u)/xyz.elephant.miner.proxy.<proxy-name>"`.

4. **Unattended restart and failure recovery:** `RunAtLoad` starts the tunnel after reboot/login; `ServerAliveInterval=30` + `ServerAliveCountMax=3` tears down silent dead connections within ~90s; `ExitOnForwardFailure=yes` ensures a failed loopback bind exits rather than idling; `KeepAlive` + `ThrottleInterval=15` restarts the tunnel without tight-looping while `SourceWorker` backs off and resumes automatically when the tunnel returns.
5. **Proxy verification:**

```sh
# 1. Confirm the LaunchAgent is loaded and running
launchctl print "gui/$(id -u)/xyz.elephant.miner.proxy.<proxy-name>"

# 2. Confirm the listener is bound strictly to loopback (127.0.0.1, never *)
lsof -nP -iTCP:1080 -sTCP:LISTEN

# 3. Confirm remote DNS resolution and expected relay egress IP
curl -fsS --socks5-hostname 127.0.0.1:1080 https://checkip.amazonaws.com/

# 4. Inspect SourceWorker status (error/blockedUntil/proxyFailures clear on recovery)
curl -sS -X POST http://127.0.0.1:18080/SourceWorker/<entry>~<sourceId>/status
```

### Bounded verification subsets

To verify a few public parcels with the scheduler, configure `verification_ids` in shared-input mode. Use the [draft Atlas setup](#verification-with-a-draft-atlas-pull-request) for E2E. A local dry run checks only the steps before upload.

- **Selector contract:** Configure `verification_ids` on `assembly.<dataset>.params` (and optionally on matching `sources.<source>.params` for source handlers that filter upstream) as a non-empty array of `1..25` distinct ASCII alphanumeric strings (`1..32` characters, `/^[A-Za-z0-9]{1,32}$/`). All configured `verification_ids` arrays on a county must represent the identical set of IDs (array order may vary and is passed unchanged to handlers). Full bulk sources without `verification_ids` remain unfiltered and are narrowed during assembly.
- **Rejected placements:** County-level `params.verification_ids` is rejected as ambiguous. Any `sources.<source>.params.verification_ids` without a matching planned assembled dataset (`assembly.<dataset>.params.verification_ids`), or `assembly.<dataset>.params.verification_ids` naming an unknown or non-assembled dataset, is rejected.
- For local checks, set `publish.dryRun: true` and omit `verificationId`. A manual invocation cannot override this setting.
- For E2E, set `publish.enabled: true`, `publish.dryRun: false`, `publish.allowReplace: false` and a fresh `publish.verificationId`. Every producer must use a selected dataset. A group snapshot larger than the number of selected IDs is blocked. Schedule publication after all expected records have settled. The first snapshot creates a single draft per group. If it is incomplete, start a fresh run. Public IPFS uploads persist even if the draft is closed.
- The draft can show a partial group in place of an existing Atlas entry **only on its isolated branch**. Production proposals remain untouched. Subsets always forbid `allowReplace: true`. Never merge the verification draft.
- **Fail-closed scope isolation:** When `verification_ids` is present, the node binds an opaque SHA-256 digest of the canonical ID set and, for a draft, the verification ID (never raw selectors in markers or errors) to `progress/owners/<county>.json`, the pinned `HarvestFleet` plan fingerprint, and `data/publish-shared/<fips>/<groupKey>/verification-scope.json`. Normal county-wide runs keep existing markers and fingerprints unchanged. Switching between a dry run and a draft, changing the verification ID, removing `verification_ids`, changing selected IDs, or adding `verification_ids` to existing county-wide state fails closed across reloads, restarts, in-flight execution, and legacy adoption so sampled artifacts cannot be promoted to production and county-wide state cannot be reused with partial inputs.
- **Dedicated runtime requirement:** Every distinct verification subset — and any separate full-county run — **must** use a fresh dedicated storage root, owner/state files, Restate instance, and local working directory (`data/`).

### Local storage, cleanup and ownership transfer

- **Durable artifact storage** under the local archive root (`storage.provider: filesystem`)
  - `artifacts/v1/<fips>/<configCommit>/sources/<sourceId>/s-<hash>.zip` — raw source input archives (deleted automatically once every planned reader has completed or skipped it).
  - `artifacts/v1/<fips>/<configCommit>/datasets/<datasetId>/a-<hash>.zip` — assembled dataset archives (deleted automatically once every downstream transform has completed or skipped it).
  - `artifacts/v1/<fips>/<configCommit>/transforms/<datasetId>/<transformId>/t-<hash>.zip` — durable validated transform outputs retained for canonical publication (never deleted with the inputs).
- **Persistent local publisher catalog:** `data/publish-shared/<fips>/<groupKey>/` stores `catalog.sqlite`, build outputs under `out/`, a `cars/` cache for groups with incremental publishing, and any one-time adopted `legacy-validated/` files. Keep this directory on persistent local storage and transfer it with the county.
- **Old versions among adopted files:** a publisher before this one can have published a record that the node has since made again. For a group without an identity in `publication_identities`, both stay in the CAR. If you know which records those are, list them in `replaced-legacy.json` in the group's directory, as `{"<name in legacy-validated/>": "<slot id of the newer version>"}`. Once the newer version is on Atlas, the next CARs leave the old one out. All other adopted files stay in, and every ZIP stays on disk. To put an old one back, remove its entry. The file has no effect in a group with an identity. If the group gets one later, the node refuses to publish because the left out records are missing, and deletes nothing.
- **County database:** `data/counties/<fips>.sqlite` holds the rows still to fetch, every fetched record with its readers, and each source's progress. Keep it on persistent local storage and transfer it with the county: it is what prevents fetching the same record twice.
- **Scratch files:** `data/transform-work/` (also used while listing and fetching) and `data/assembly-work/` hold files of work in progress. They are removed when that work ends; what a crash leaves behind is garbage-collected. A finished split of a bulk file is used again after a restart; an unfinished one starts again.
- **Earlier releases** kept fetch progress in `data/prepare-sources/<entry>/<sourceId>/<configCommit>/`. Those files are no longer written or read by the source workers; leave them in place as the backup of that progress.
- **Reader-based cleanup:** The county database lists every planned reader of an input ZIP (`assemble:<datasetId>` or `transform:<datasetId>:<transformId>`) in `steps`. Once all of them have completed or skipped it, the node checks active ownership and the exact location, hash and size, then deletes the ZIP. A failed deletion is retried with exponential backoff and explained in `cleanup_error` and `cleanup_retry_at` of the `records` table.
- **Owner transfer:** Stop the county and drain the old owner, advance `generation` in `progress/owners/<county>.json` and the county's file, move `data/counties/<fips>.sqlite` and `data/publish-shared/<fips>/<groupKey>/` (plus Restate state if preserving pacing/retry state) and that file to the new owner, then start it on the new node. Stop the old node before copying the database, and copy any `-wal` file next to it too. The publisher blocks if the database is older than what it already published.
- **Configuration changes keep progress.** When the fleet pins another plan (a new `configCommit`, or other `dataGroups`), the county goes on with it. Sources, datasets and transforms are matched by their id in the plan:
  - Downloads, finished and skipped steps, cursors, open requests and outputs stay, even if a script changed. Nothing finished is fetched or transformed again.
  - Failed, blocked and rejected steps are tried again, since the change may be the fix. Blocked and rejected ones wait until their dataset has no records left that were never tried.
  - A new source starts from its beginning. A new transform runs on every record its source already has; if the input ZIP is deleted, the record is fetched again into the same record, after all records that are still missing.
  - A source whose `mode` or `host` changed lists its records again and skips those it has.
  - Ids that left the plan stop. Their rows and published data stay, and they go on if the id returns.
  - If the sources, datasets, transforms and publications of the plan are the same, or it only adds sources that the county never had, with datasets and transforms of their own to groups that are there, no row moves, and only failed, blocked and rejected steps are written. A join that is running goes on. `pinnedPlan` shows the new version as `scriptsCommit`, and `configCommit` stays the version that the rows are under. Use `scriptsCommit` for `RecordRedo`, and `configCommit` in queries and for everything else.
  - Otherwise all rows move to the new version, and `scriptsCommit` is gone again.
  - `config_commit` and `publications.listed_under` name the version that the rows are under. What made something is in `publications.config_commit`, `steps.made_commit` and `records.fetched_commit`. The last two are empty if it is the row's own version, or the one in the ZIP's path.
  - Until the move is done, which can take an hour for a very large county, the fleet reports `switching to the new configuration` and starts nothing for it. A failed move shows as `config error: ...` and is tried again after `retryMs`. The same runs once after a county's old progress has moved to its database: work of its older versions joins the pinned one.
- **Automatic `cli-configurations` updates and unattended legacy migration (on by default):**
  - Every 15 minutes (ETag-cached), the node checks whether a running `dataGroups` county's own directory (`states/<ST>/<County>/`) changed on `elephant-xyz/cli-configurations` `main`. Unrelated county commits do nothing. When a county's tree changes and the new plan passes validation (including existing host consent), the fleet drains active source workers and adopts the new `configCommit` while keeping progress. Invalid or unconsented updates are skipped and the county stays on its pinned commit.
  - When a compatible Manifest v1 lands for an enabled legacy county (`prepare.source` or archive/mortgage `HarvestCounty`/`MortgagePublisher`), the node pauses new legacy fetches, drains untransformed raw downloads into validated outputs, transfers CSV fetched rows or date cursors into `data/counties/<fips>.sqlite`, writes adoption hints so `SharedPublisher` preserves existing validated ZIPs (`publish-runs/` or `publish/*/loans/*/transformed.zip`) and CID history, backs up replaced county YAML files as `counties/<name>.legacy.bak`, and switches the county to `dataGroups` mode automatically. Migration leaves legacy data directories intact on disk; once `SharedPublisher` adopts and verifies them, garbage collection reclaims them after `garbageCollection.retention.adoptedLegacyHours` (default 24 hours; set to `null` to retain them indefinitely for manual rollback to `counties/<name>.legacy.bak`).
  - A legacy entry of a county that already runs in `dataGroups` mode joins that county in the same way: its group and its sources are added, its progress and validated ZIPs are kept, and the county then switches to the new plan. The running county keeps its own settings, rows and progress. Its previous file is kept as `counties/<name>.before-join.bak`. Both entries need no edits that are not applied, and the same publish settings; the log says if those differ.
  - The node never visits a website that the operator has not approved. If the group now also uses another website, the log says `<website> is not in the hosts of <entry>` and nothing moves. To approve it, add it to `hosts` of the legacy entry, in the dashboard or in `counties/<entry>.yaml` followed by `elephant-miner apply <entry>`. The new website is then listed over the same dates: from yesterday back to the `through` date of the entry's `backfill`, and each later day once it is over.
  - Set `cliConfigurations: false` in `config.yaml` to opt out. Explicit `ELEPHANT_CLI_CONFIGURATIONS_REF` / `ELEPHANT_CLI_CONFIGURATIONS` environment pins and `verificationId` / `verification_ids` runs always stay pinned and never auto-update.

### Disk pressure and garbage collection

The fleet checks free space on the work and archive volumes. The smaller available space controls acquisition. A GB means 1,000,000,000 bytes.

| Free space                   | Fleet action                                                                                                          |
| ---------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| Below 100 GB                 | Start a cleanup pass on the next pressure check. Repeat while low.                                                    |
| Below 10 GB                  | Also stop dispatching new acquisition batches. Already running work, transforms, publishing and cleanup can continue. |
| At least 30 GB after a pause | Resume acquisition. Continue pressure cleanup until free space reaches 100 GB.                                        |

The following settings of `config.yaml` show the defaults. The cron schedule uses UTC. Set `garbageCollection.dryRun` to `true` to inspect scheduled sweep candidates while keeping the pressure controls active. Setting `enabled` to `false` disables this collector, its pressure controls and publication file retirement. Existing reader-based input cleanup and replacement of build workspaces still operate.

```yaml
garbageCollection:
  enabled: true
  dryRun: false
  packCars: true
  dropPublishedYears: true
  schedule: "0 * * * *"
  diskPressure:
    enabled: true
    checkIntervalMinutes: 5
    lowWatermarkGB: 100
    criticalWatermarkGB: 10
    resumeWatermarkGB: 30
  retention:
    abandonedScratchHours: 24
    temporaryFilesHours: 24
    adoptedLegacyHours: 24
    previousCarDays: 0
    logsDays: 7
    cliVersions: 2
    nodeVersions: 2
    failedInputsDays: null
  limits:
    maxConcurrentDeletes: 4
    batchSize: 1000
```

Use `POST /GarbageCollector/<nodeId>/status` on Restate ingress for the disk samples and last sweep. A `diskPressure.level` of `critical` pauses acquisition. The fleet reports `disk-pressure` for affected counties and their prepare stage reports `BLOCKED`. The node checks space again on the next reconciliation after a sweep. If a pressure sweep frees no bytes, the node waits an hour before another pressure sweep unless free space falls into the critical range. Scheduled sweeps continue independently.

The result counts eligible and deleted items, logical bytes, skips and errors. Removing a hard link may free no physical space.

The sweeper recognizes disposable group and hashed ZIPs, expired temporary files, adopted legacy `publish-runs/`, `publish/`, and `prepare/` workspaces after `adoptedLegacyHours`, abandoned transform attempts, rotated miner logs, obsolete managed CLI installs and old node releases. It skips locked workspaces and never follows symlinks. Adopted legacy directories are removed only when no configured legacy county still references them, the adopting shared-publisher catalog verifies every adopted record is intact (by SHA-256 before deletion) or was published in a CAR that has replaced its ZIPs and that is still complete, and no untransformed or un-adopted ZIP remains. Set `adoptedLegacyHours` to `null` to keep adopted legacy directories indefinitely (restoring a `counties/<name>.legacy.bak` file after cleanup restarts legacy state from scratch). When deleting retired installations it unlinks npm executables in `node_modules/.bin` along with their containing release. It protects the running, pending and rollback releases, CLI binaries in use and possible mortgage replay pins. The supervised macOS layout uses `logs/` and `releases/` beside `data/` when `MINING_RELEASES` identifies that installation. Active logs, county databases and their backups, source ledgers, Restate state and failed inputs have no age-based deletion. Only `null` is supported for `failedInputsDays`.

The node does not estimate the space of a build. It passes `criticalWatermarkGB` to the CLI as `--keep-free`, and `hash` and `export-tables` stop before they use this reserve, at the start or while they write. The group then shows `Insufficient disk space` with the available GB and, if the CLI knows it, the needed GB. It keeps its CARs and ZIPs and is tried again at its next scheduled publish: every hour by default, or a day later for a publish that only follows a backfill. Releases of elephant-cli before 2.18 do not know the option and build without this check. If the artifact storage is on another disk, the node checks the reserve itself while it copies the ZIPs of a build. Successful live proposals discard disposable hash and table outputs. A dry-run publication keeps its results for inspection.

When many new ZIPs wait, one build takes only as many as fit into half of the free space above `criticalWatermarkGB`, but at least 5 GB. The node checks the CAR, deletes the ZIPs that are in it and builds the next CAR from it, until all are in. The ZIPs that came first go in first, and records adopted from an earlier publisher all go into the first CAR. So if two outputs give one record different facts, the later one wins, as it does between two scheduled builds. Inside one build the CLI refuses that. The node can also have several outputs of one document, when a listing described it in another way the second time: their rows have the same `request_identifier` but different keys. A build takes only the first of them and the next build the later one, which replaces it. Only the last CAR gets tables, and the node uploads and proposes only that one. If a build stops in between, the next one goes on with the ZIPs that are left. With `previousCarDays` above 0, the CAR of every part is kept for that time. A top-level `buildInputGB: <number>` sets the limit, and `buildInputGB: false` takes all ZIPs at once. This applies only to groups that build from the previous CAR and whose CAR replaces its ZIPs.

Mortgage CARs contain the scanned documents, so they can have more than 100 GB, and one new record would mean uploading all of it again. The node therefore always publishes the Mortgage group of a `dataGroups` county as one package per recording year, whatever its size. Its Atlas page has the CID of a small list of these packages, and one set of tables for all years. A group that Atlas still has as one file changes to packages with its next new record. The former setting `packageByYearGB` is ignored.

- The node uploads only the packages whose records changed. After a failure it goes on with the packages that are missing.
- Each year must fit into one request to Filebase, which takes at most 100 GiB.
- The CAR of all years stays on this machine, as the next build starts from it. The packages are read out of it during the upload and take no space of their own.
- The scanned documents are nearly all of it, and a build does not need those of finished years. So the node deletes them, [one year at a time](#documents-of-finished-years).
- The node cannot rebuild the CAR from its packages. If the file is lost, the group blocks until you restore it from a backup.
- Atlas must know package lists before the first one is published. Releases of elephant-cli without `export-tables --by-year` cannot publish mortgages.

#### Documents of finished years

`garbageCollection.dropPublishedYears` deletes the scanned documents of a year from the CAR on this machine. The records stay, and with them every CID and the tables. The documents are then only on IPFS. The node does this between builds, for one year at a time, and only if all of this holds:

- The year ended at least 60 days ago (in UTC), as its last mortgages come in after its end. It is not the oldest one of the group: the backfill goes back in time, so that one can still grow.
- The county has nothing left to do for it: no day to list or to list again, also none before `through`, no record to download, transform or make again, and no output that the CAR lacks. Work whose year is not known keeps all years. The log says once why a year stays.
- None of its records were rejected, unless `garbageCollection.dropYearsWithRejected: true` is set. Then rejected records count as done. If a later script accepts them, the node downloads the documents of that year from IPFS once and uploads the year again with the new ones.
- No proposal is open, and no change to a mortgage of that year waits. Changes to other years can wait: the next build takes them in.
- Its upload is confirmed: the Atlas repository names the current list of packages, and a gateway serves that list and the root of the year's package. On a hosted service such as Filebase this is enough, as an upload ends only once the service has pinned the whole package. A node that uploads to its own Kubo also waits until the public Atlas index names the list, because until then the only copy is on this machine. The node does not read the documents back.
- The new CAR has the same root and passes `validate`. Only then does it replace the old one. If this fails, nothing is deleted and the node tries that year again a day later. Each of the two steps may take six hours, as does every step that reads a whole CAR.

If a mortgage of such a year changes later, the node first downloads the other documents of that year again, because a package goes up as a whole. That needs the space of one year until the upload has ended. The new documents then stay until the year qualifies again.

On APFS, Btrfs and XFS the new CAR shares its data with the old one and needs almost no space while both exist. It keeps the length of the old file, with holes in it: `du` shows its real size, and a tool that does not know holes copies it at full length. Files under `prepare/` are not touched. With `dropPublishedYears: false` no more documents are deleted. Those that are gone stay gone. Releases of elephant-cli without `hash --drop-sources` delete nothing.

The node builds up to six publication groups at once. Uploads have their own limit: one CAR below 5 GB and one larger CAR at a time, so a large upload never delays builds or small uploads. A top-level `publishConcurrency: <number>` changes only the number of builds, and `publishConcurrency: false` lifts both limits. A change applies without a restart.

The node works on 16 downloads of a county at once. Most of that time a download waits for the disk, so a county with a long queue goes faster with more: set `recordConcurrency: <number>` in the county's file and `apply` it. `transformConcurrency` still limits the transforms of all counties together.

### Publishing from the previous CAR

Define record keys once in `cli-configurations`, alongside the transforms in `states/<ST>/<County>/manifest.yaml`. In this example each parcel has one County record and one Tax record containing its tax history.

```yaml
publications:
  County: [property]
  Tax: [taxes]

publication_identities:
  County: [parcel_identifier]
  Tax: [parcel_identifier]
```

When the next year arrives, the county transform supplies the parcel's complete history again. The CLI replaces the whole record as supplied. Leave Tax out of `publication_identities` until the source and transform can provide that history.

Use the exact publication label, including spaces and capitalization. Every transform feeding that group must produce the same ordered key. Each field must resolve to one distinct nonblank string or integer across the packed entities. Missing, ambiguous or duplicate keys stop the build. A changed key creates a new record. An omitted record stays in the CAR.

`elephant-cli prepare --plan` returns the keys for selected groups in `publication_identities`. The fleet stores them as `plan.publicationIdentities` with the pinned `configCommit`. The publisher automatically uses incremental builds for these groups. Other groups keep full ZIP-based builds.

Install a compatible CLI and mining node before distributing manifests with the new field. The CLI must support the new plan field, `hash --base-car`, `--base-cid`, `--identity-field`, `--no-output-zip` and `validate --expected-root`. A running county keeps its pinned plan until it replans. To adopt a newer manifest, drain the county, advance the owner generation in both the storage marker and the county's file, `apply` it and check `HarvestFleet/<nodeId>/pinnedPlan` before publishing. A new configuration commit [keeps the county's progress](#local-storage-cleanup-and-ownership-transfer).

Remove any experimental `publish.carBaseline.identity` settings from the county's file. Use the same ordered fields in the manifest to preserve compatibility with existing CARs. Omit `carBaseline` entirely to use the default IPFS gateways: Filebase (`https://ipfs.filebase.io`), where Atlas CARs are pinned, then `https://ipfs.io` if Filebase fails or serves a copy that does not validate. A download that breaks off keeps the records that arrived. The node then asks the same gateway for only the missing ones, four at a time, before it tries the next gateway. The only node-local option is `publish.carBaseline.gateway`, an HTTPS base URL that replaces both.

The CLI reconstructs a temporary identity index from a verified DataGroupIndex v2 CAR. It merges new and replacement records and emits a complete CAR and regenerated tables. The node checks the reported base CID, identity fields, counts and output root before proposing the result. An authorized takeover of an existing Atlas group starts from its current CID. A mismatch with the previously confirmed Atlas head stops publication.

If the published CAR is missing or corrupt locally, the node rebuilds it from the published ZIPs and applies the changes to that copy. This moves a group from full builds to record keys without a download. It needs every published ZIP, intact by SHA-256, and a CAR this node made with a full build. A CAR that took over another publisher's records, or one whose ZIPs were already retired, needs a verified copy from the IPFS gateway instead. So does the last CAR of the old mortgage publisher, because adoption can lack some of its loans. The rebuilt CAR may have another root than the one on Atlas if the CLI or a schema has changed since. Before anything is uploaded, every published and changed record must be in the new CAR, replaced by a newer record with the same key, or reported by the CLI as a copy with the same facts or from a source the manifest ranks lower. Otherwise, for example if the CLI leaves out a change because the source of the published record is unknown, the publisher blocks and keeps the input ZIPs. Two published records with one key and different facts stop the build and delete nothing. A version that an earlier full build replaced stays.

Once a live build has passed every check, its CAR is the original of all records in it. The node flushes it to disk, records it in `catalog.sqlite` and then deletes the ZIPs of these records, including adopted copies, without waiting for the upload. A group that still has an open proposal of an earlier release starts with this after the proposal is settled. Releases up to v0.1.281 could publish a CAR without a change that the CLI had left out. ZIPs that are left of such a version therefore go through one more build before they are deleted. A ZIP that such a build cannot check, because its output has a newer version, stays on disk. From then on:

- The next version is built from this newest CAR and the new ZIPs, whether or not the CAR has been published. If a proposal is closed, its records go out with the next version.
- A newer CAR replaces one that still waits for its upload. A failed upload sends the same file again, and records that arrive meanwhile wait for the next version.
- A CAR that waited an hour or longer for its first upload takes the new records once, just before the upload starts.
- The node keeps at most three CARs per group: the published, the proposed and the newest one. A build or a download needs space for one more.
- The published CAR goes as soon as a newer one is checked, without waiting for its upload or merge. Every record of it is in the newer one, from which all later builds start. Before that, an IPFS gateway must serve its root, or its list and the root of every yearly package. Otherwise it stays, and the next clean-up asks again.
- If the newest CAR is missing or damaged, the node uses its other link in `out/`, or downloads it if it was uploaded. Otherwise the group blocks until you restore `cars/<cid>.car` from a backup.
- If a build would leave out a record, the group blocks, nothing is published and the ZIPs stay.
- If another publisher's group appears on Atlas, the group blocks even with `allowReplace`, because the newest CAR lacks its records. Before the first merge, `replaceGroups` can allow it by CID.

Dry runs, verification drafts and nodes with `garbageCollection` off or in `dryRun` delete no ZIPs. Groups without record keys also keep theirs.

To free the space of a large CAR for a while, pause its group in the county's file:

```yaml
publish:
  pausedGroups: [Mortgage]
```

Mining goes on, and the validated ZIPs wait for the next build. The node does not build, upload, propose or pack this group. Other groups of the county are published as before.

To take the CAR away:

1. Check that all of it is on Filebase and that you can restore the same file.
2. `apply` the county's file and wait until no build, upload or clean-up of this group runs.
3. Delete `cars/<cid>.car`. A file in `out/` can be a second link to it. The space is free only when both are gone.

Put the same file back in `cars/` before you remove the setting and `apply` the file again. Otherwise the next build downloads it. That takes a build slot. What has not arrived after an hour is fetched record by record, which can take hours for a CAR of 50 GB. Before a rollback to a release that does not know the setting, remove it and `apply` too.

For groups with record keys, `allowReplace` keeps the other publisher's records, because the first CAR starts from that group's CAR. The CLI can do this only with a `DataGroupIndex` v2 archive. For groups without record keys, `allowReplace` drops those records: every build has only this node's records. To replace an older archive, or one whose records your sources already cover, name its exact CID for that group instead:

```yaml
publish:
  allowReplace: false
  replaceGroups:
    County: baguqeera... # the CID on the Atlas page now
```

The new group then has only this node's records, plus any that an earlier `allowReplace` build already took over. The node does not compare the two, so first check that every record of the old group is in yours. If Atlas lists another CID that this node did not publish, the group blocks, even with `allowReplace: true`. The setting does nothing once this node's group is on Atlas, so you can remove it then.

Keep `catalog.sqlite`, the `cars/` directory and pending inputs together across restarts and ownership transfers. The newest CAR can hold records that exist nowhere else, and the catalog says which ones. By default the publisher deletes superseded CARs as soon as a newer one is checked. Set `previousCarDays` above zero to keep them for that many days. Then you can still go back to the published version without a download. The node itself cannot join yearly packages from IPFS into one CAR again. The publisher does this under its group lock, separately from the scheduled sweep. A group that was published before it had a record key is built once more with the key, even without new records, and only then do its ZIPs go. If that gives another CID, the node proposes it to Atlas. This needs the published CAR on the disk, or every published ZIP to rebuild it. Otherwise the ZIPs stay until new records come. A damaged ZIP stays too. Until a group has its first such CAR, an exact merged Atlas snapshot with a verified local CAR and no unresolved proposal authorizes retirement of its ZIPs. Original legacy `publish-runs/.../validated/` inputs stay available to legacy publishers until no legacy county references them and garbage collection reclaims the adopted directory after `adoptedLegacyHours` (or indefinitely when `adoptedLegacyHours: null`).

From elephant-cli 2.21 on, a build writes its CAR compressed (`hash --compress-car`), so the disk never has to hold all of it. `out/<county>-<group>.car` and `cars/<cid>.car` are then zstd files, and all commands of the CLI read them. Such a file stays as it is until it is replaced.

A CAR that an older CLI built, or that came from a gateway, is packed between builds. Once it was uploaded, `cars/` holds it as `<cid>.<hash>.car.zst`. Most shrink to about a third. A CAR that would stay above 80 % of its size, like those of mortgages, is left as it is. The node packs one CAR at a time in a process with a low priority, usually within minutes of the upload. Right after an update from a release that cannot read packed CARs, it waits an hour. The original goes only after the packed copy is on the disk and has given the same bytes back. From elephant-cli 2.21 on, a build reads its packed base directly, so the unpacked base takes no space. With an older one, if the CLI refuses the packed file, or for a group whose catalog has no newest CAR yet, it unpacks the base first. It keeps `criticalWatermarkGB` free while it does, and needs space for the unpacked base and the new CAR together. `packCars: false` stops both the compressed builds and the packing. Compressed CARs are still read. Before you start a release that does not know `.car.zst` files, unpack them all: see [Packed CARs](docs/updates.md#packed-cars).

After a live identity-based build, changing or removing that manifest key or switching Atlas destinations requires a migration. A rollback must retain the same record key and a compatible CLI. After a change of the pin the publisher reads the county's list of outputs again, and the newest output of each record counts, whichever version made it. If a changed output's ZIP is missing, the publisher blocks. Restore the exact archive or make the record again before retrying. Test identity choices in a dry run before enabling live publication.

### Shared-mode heartbeats

`heartbeats()` emits one beat per canonical five-digit FIPS and selected publication group (`data_group` in snake_case, e.g. `sales_history` or `property_improvement`; never falls back to `mortgage`). Multiple producers for one group aggregate into one beat, shared inputs are counted once per dependent group, and failures stay isolated to dependent groups. Stopping a county sends one `STOPPED` per group after successful HTTP delivery without suppressing sibling groups.

- **Prepare stage:** All-`direct`/`bulk` groups report `COUNT`; all-`list` groups report `DATE` (earliest `target_date`, lagging `done_date` once every source has progressed); mixed `direct`/`bulk` + `list` groups report `COUNT` combining finite totals with discovered date-list counts while keeping status governed by every source and assembly. For bulk assembly, `prepare` tracks source archive acquisition and stays `RUNNING` (or `BLOCKED` on assembly failure/backoff) until assembly completes, while `transform`, `upload`, and `publish` scale to the assembled record count.
- Shared-mode `stages.transform` sends only `status`, `progress_type: "COUNT"`, `expected_count`, and `done_count`. Only validated successes increment `done_count`. Inspect outcome counts and per-record reasons locally through loopback Restate ingress. Heartbeats omit reason text, error diagnostics, archive and record IDs, private details, and secrets.
- **Skips, rejections, blocks, retries, and publisher scaling:**
  - Skipped records never enter `publications` or create dummy slots. Once upstream sources and assembly finish and all expected records have completed, been skipped or been rejected, `transform` reports `COMPLETED` even if `done_count` is below `expected_count`.
  - `upload` and `publish` scale to valid outputs only (excluding settled `skipped` and `rejected` records from remaining upstream expectations so valid outputs are never miscounted). An all-skipped group with no prior published slots reports `upload` and `publish` as `RUNNING` (`0/0`) until `SharedPublisher` confirms `stage: "empty"` on the active pin, then settles to `COMPLETED` (`0/0`) with no upload or Atlas PR. If slots from an earlier pin are still published, `stage: "unchanged"` settles it the same way.
  - `upload` and `publish` count the same records as `prepare` and `transform`: those this node mined under the active pin, each once, and done only when their latest output is in the CAR or the Atlas PR. Records inherited from an earlier mining system or an earlier pin raise neither number, although the publication still contains them. An inherited record mined again counts once. An upload whose proposal failed keeps its count until the next upload, unless records were only replaced since. If the publisher cannot read its catalog on the active pin, the beat is `BLOCKED` and leaves both stages out.
  - `BLOCKED` means the group's mining cannot advance. A paused transform branch sets both `transform` and overall status to `BLOCKED`. So does a finished acquisition whose only remaining transform work is retries still in backoff; the status returns to `RUNNING` when a retry is due.
  - Rejected records (including `VALIDATION_FAILED` and `RETRY_EXHAUSTED`) are settled data-quality outcomes and never set `BLOCKED`. Neither do failed records awaiting retry while acquisition or other records can still advance. A group with retries left never reports `COMPLETED`. Use the local outcome counts below to monitor rejections.
  - Unrelated sibling groups and already-published valid outputs retain their own status. A group with rejections and no valid output never triggers `empty` completion, so with live publishing `publish` and the overall status stay `RUNNING`.
  - Operator reprocessing clears stale `blocked`/`rejected` status, reasons, and idle worker errors, and the group reports `RUNNING` while reprocessed records run.
- **Completion and dry-run guards:** Missing or stale `HarvestFleet` plans, `0/0` uninitialized state, delayed or failed assembly, queued/retrying/blocked transforms, stale `SourceWorker`/`SharedPublisher` pins, `pinCursor` lag, site/provider holds, and `dryRun -> live` transitions never report false `COMPLETED`. Recurring `recent` schedules keep overall status `RUNNING` unless blocked. When `publish.dryRun: true`, `upload` and `publish` report `STOPPED`.

- **While a county's progress moves into its database** after an upgrade, the beat reports the last counts from the previous release and never `COMPLETED`. If those counts are unavailable, the beat has no `stages`. A database that cannot be read reports `BLOCKED` without `stages`.

### County database and the one-time migration

Each shared-mode county keeps its progress in one SQLite database, `data/counties/<fips>.sqlite`: what was fetched, what is left to fetch, every processing step and its result, and the validated outputs in order. The ZIPs stay in the artifact storage.

Releases before this one kept that progress in Restate objects and in files under `data/prepare-sources`. The first time the fleet meets such a county it moves the progress over, one county at a time:

1. The county shows `migrating` in the fleet status and gets no other work. The move starts after the new version's first complete fleet pass, so a release that fails its startup check has moved nothing.
2. Its unfinished calls from the previous release are stopped. A publisher that is running is waited for; one that only keeps failing to resume is stopped.
3. The old progress is copied, then read a second time and compared with the copy, field by field and in both directions. ZIP files that should exist are checked for their size.
4. Only an exact match marks the county as migrated, and work starts at once.

The old state and files are never changed, so nothing has to be downloaded again. A county without old progress passes straight through. Do not go back to the previous release after a county has been migrated: it would not know about newer work.

```bash
curl -sS -X POST "http://127.0.0.1:18080/CountyDatabase/04021/status"
```

| `state`    | Meaning                                                                                                                                                                                                              |
| ---------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `running`  | Being copied and compared. A county with 500,000 records can take 15 minutes.                                                                                                                                        |
| `waiting`  | A publisher is still at work, or old calls were still arriving. Tried again on a later fleet pass.                                                                                                                   |
| `failed`   | `reason` says why. `differences` counts what did not match and `samples` lists the first 20, as store, id and field names. The county stays stopped and is tried again on a later fleet pass, at most once a minute. |
| `migrated` | Done. `counts` holds the rows per table.                                                                                                                                                                             |

### Operator inspection and recovery

All shared-mode state is inspectable read-only over loopback Restate ingress (`http://127.0.0.1:18080`) using the exact Restate object keys (`groupKey` lowercases spaces to `_`, e.g. `sales_history`, `property_improvement`):

| Path                                        | Body        | Information                                                                                                                                                                                                                                                                                                                                                                        |
| ------------------------------------------- | ----------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `/HarvestFleet/<nodeId>/status`             | _(none)_    | Last reconcile, county state, plan/config/owner errors                                                                                                                                                                                                                                                                                                                             |
| `/HarvestFleet/<nodeId>/pinnedPlan`         | `"<entry>"` | Active `{ plan, fingerprint }`, pinned `configCommit`, `fips`, graph IDs                                                                                                                                                                                                                                                                                                           |
| `/SourceWorker/<entry>~<sourceId>/status`   | _(none)_    | Active `configCommit`, `expected`/`prepared`, `listDone`/`bulkDone`, `cursor`/`recent`/`retries`, `blockedUntil`, `proxyFailures`, `error`                                                                                                                                                                                                                                         |
| `/SitePacer/<site>/status`                  | _(none)_    | Durable challenge hold (`challengedAt`), cooldown (`next`), learned spacing (`gap`), and daily use (exact with a `dailyCap` below 9007199254740991, otherwise as of the last save; active leases live in-process)                                                                                                                                                                  |
| `/ProviderPacer/<group>/status`             | _(none)_    | Shared provider-group cooldown timestamp (`next`)                                                                                                                                                                                                                                                                                                                                  |
| `/SharedPublisher/<fips>~<groupKey>/status` | _(none)_    | `stage`, `activePin`, `errorPin`, `fenceBlocked`, `pinCursor`, `counts`, open PR (`pending`) distinct from merged PR (`last`), `lastBuild`, `lastUpload`, `error`, `nextRetryAt`, `legacyAdoption`. `mined` counts this node's own `records` and how many are `published` (in the open or merged PR); `slotCount` and `slots` are the full publication size with inherited records |

What happened to each record is in the county's database, `data/counties/<fips>.sqlite`. Open it with `sqlite3 -readonly`; the node can keep running. `DatasetTracker`, `DatasetAssembler`, `TransformWorker`, `PublicationHandoff` and `InputArchive` keep the state from before the move to the database and no longer change.

Example inspection flow (discover `configCommit` and IDs from `pinnedPlan`, then inspect workers, exact outcome reasons, open vs merged PRs, and archive cleanup):

```bash
INGRESS=http://127.0.0.1:18080

# 1. Plan, pinned configCommit, and county errors
curl -sS -X POST "$INGRESS/HarvestFleet/studio/status"
curl -sS -X POST -H 'content-type: application/json' -d '"pinal"' \
  "$INGRESS/HarvestFleet/studio/pinnedPlan"

# 2. Source progress, site holds, and shared provider waits
curl -sS -X POST "$INGRESS/SourceWorker/pinal~assessor/status"
curl -sS -X POST "$INGRESS/SitePacer/pinal~assessor/status"
curl -sS -X POST "$INGRESS/ProviderPacer/arcgis-sacramento/status"

# 3. Publisher status (pending = open PR, last = merged PR)
curl -sS -X POST "$INGRESS/SharedPublisher/04021~county/status"

DB="data/counties/04021.sqlite"

# 4. Records per transform and outcome, and the next retry
sqlite3 -readonly -box "$DB" "
  SELECT consumer_id, status, count(*) AS records,
         datetime(min(next_retry_at) / 1000, 'unixepoch') AS next_retry
  FROM steps WHERE config_commit = '<configCommit>' GROUP BY 1, 2"

# 5. Why records failed, were rejected or block a transform
sqlite3 -readonly -box "$DB" "
  SELECT consumer_id, status, reason, last_error, archive_id FROM steps
  WHERE config_commit = '<configCommit>' AND status IN ('blocked', 'rejected', 'failed') LIMIT 25"

# 6. Joined datasets: finished sources and assembly state
sqlite3 -readonly -box "$DB" "
  SELECT dataset_id, status, completed_sources, last_error, job FROM datasets
  WHERE config_commit = '<configCommit>'"

# 7. Validated outputs per group. The publisher's pinCursor counts how many it has taken
sqlite3 -readonly -box "$DB" "
  SELECT publication_group, count(*) AS outputs FROM publications
  WHERE listed_under = '<configCommit>' GROUP BY 1"

# 8. One input ZIP and its cleanup
sqlite3 -readonly -box "$DB" "SELECT * FROM records WHERE archive_id = '<archiveId>'"
```

Transform results are kept in the county database, `data/counties/<fips>.sqlite`. `RecordFeeder/<fips>/drain` processes ready records in-process in waves of up to 200 records (up to 16 concurrent records at once), each with all of its transforms in parallel. A free place goes to the dataset with the fewest records running, so a long queue in one dataset never holds up the others. If a transform reports `blocked`, it pauses for every record of that `configCommit` until an operator reprocesses the blocked record; the other transforms continue. The node looks once a minute for records with something to do and starts it if needed. For a county that has moved to its database, `DatasetTracker`, `TransformWorker` and `InputArchive` only show its progress from before the move. Use queries 4 to 8 above instead.

To trigger a publisher pass manually (note: mutates publisher state, and `{"dryRun":true}` leaves `stage` at `dry-run` until the next live pass):

```bash
curl -sS -X POST -H 'content-type: application/json' -d '{"dryRun":true}' \
  "$INGRESS/SharedPublisher/04021~county/run"
```

To explicitly reprocess one retained `rejected` (including `RETRY_EXHAUSTED` / `VALIDATION_FAILED`) record or resume a `blocked` transform branch on the **pinned `configCommit`** (only after fixing the underlying issue; never refetches sources, re-assembles datasets, repeats sibling transforms, resurrects skipped/claimed/deleted inputs, or replaces validated outputs):

```bash
curl -fsS -X POST -H 'content-type: application/json' \
  -d '{
    "requestId": "op-20261220-001",
    "county": "pinal",
    "owner": "studio",
    "generation": 1,
    "configCommit": "<40-hex-configCommit>",
    "archiveId": "<s-... or a-...>",
    "expectedStatus": "blocked",
    "expectedReason": "INCOMPATIBLE_HANDLER"
  }' \
  "$INGRESS/TransformWorker/04021~parcels~taxes~<configCommit>/reprocess"
```

- **Exact fields:** `requestId` (`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`, unique per distinct operator recovery attempt; replaying the exact same `requestId` and payload under the same active owner, generation, and pinned plan is idempotent and returns `"duplicate": true` even after a repeat rejection/block, while reusing a `requestId` with different fields fails with HTTP `409`), `county`, `owner`, `generation`, `configCommit`, `archiveId`, `expectedStatus` (`"rejected"` or `"blocked"`), and optional `expectedReason`.
- **Guards and behavior:** Fails closed with HTTP `400` (malformed input/key), `403` (stopped county, owner/generation/storage marker mismatch, or conflicting county ownership), `404` (unknown archive/consumer), `409` (stale/missing/mismatched pinned plan, `requestId` conflict, input already deleted or being deleted, or validated output already present for `(configCommit, slotId)`), `412` (status/reason precondition mismatch), or `503` (the county is still being moved to its database). On success, resets the unknown-error attempt budget to a fresh 3 attempts, resumes a paused transform **only** when `expectedStatus` is `"blocked"` and no other blocked records remain on it (`branchResumed: true`), and immediately starts `RecordFeeder` (`woken: true`) when nothing is blocked.

#### Redoing finished records

A new configuration version never repeats finished work. After a fix in a script, `RecordRedo` makes finished records again with the current one, and only when an operator asks. Start with the preview, which changes nothing:

```bash
REDO='{
  "requestId": "tax-fix-1",
  "county": "pinal",
  "owner": "studio",
  "generation": 1,
  "configCommit": "<scriptsCommit of pinnedPlan, or configCommit if it has none>",
  "transform": "taxes"
}'
curl -fsS -X POST -H 'content-type: application/json' -d "$REDO" "$INGRESS/RecordRedo/04021/preview"
# {"records":15510,"downloads":15102,"withoutInput":0,"unfinished":0}
```

`records` will be made again, and `downloads` of them need a new download because their input ZIP was cleaned up. The same body starts the redo. Stop it with a `requestId` of its own:

```bash
curl -fsS -X POST -H 'content-type: application/json' -d "$REDO" "$INGRESS/RecordRedo/04021/start"
curl -fsS -X POST "$INGRESS/RecordRedo/04021/status"
curl -fsS -X POST -H 'content-type: application/json' -d "${REDO/tax-fix-1/tax-fix-1-stop}" "$INGRESS/RecordRedo/04021/stop"
```

- **What is redone:** `"transform"` repeats that one output for completed and skipped records. `"source"` instead downloads the source's records again and then runs all their transforms. Both take only work done under another configuration version than the active one.
- **Trying it first:** `"recordKeys": ["r-..."]` (up to 1000) limits preview and start to those records. Find the keys with `sqlite3 -readonly data/counties/04021.sqlite "SELECT record_key, row FROM records WHERE row LIKE '%<parcel>%'"`.
- **While it runs:** new records go first, and downloads obey the usual pacing, site holds and retries. A record keeps counting as finished, and its old output stays published until the new one is validated. If the redo is rejected or skipped, the old output stays for good. `status` reports how much `remaining` there is per transform and lists the first 100 `problems` with their reasons, including failed downloads that will be tried again. Heartbeats don't include redos.
- **Stopping:** finished redos keep their new output, the rest keep the old one. A stop covers the whole transform or source. Starting again under a new `requestId` picks up what is left and retries what was rejected, skipped or blocked. Records that a source redo has already downloaded again are not downloaded twice, so start their transforms instead.
- **A blocked redo** pauses the other redos of its transform, never its new records. Start the transform again once the cause is fixed.
- **Left out:** `withoutInput` counts records whose input is gone and cannot be downloaded again, such as the cleaned-up records of a joined dataset. `unfinished` counts records that a source redo skips because a transform rejected or has not yet finished their last download. That ZIP is kept. A source that feeds a joined dataset is refused with HTTP `409`.
- **Rejected records whose ZIP is lost:** a transform that rejected with `Missing artifact` cannot be reprocessed, as there is nothing to read. Name the record in a `"source"` redo with `recordKeys`: if its ZIP is really gone, it is downloaded again under any configuration version, and only its rejected transforms run. They wait as `pending` steps, so `status` does not list them and a stop does not end them. A ZIP that is still there, also a damaged one, is never replaced, and a redo without `recordKeys` leaves lost ones out.
- **Downloads that were given up:** they have no record yet, so a redo does not reach them. The same body with a `"source"`, sent to `RecordRedo/04021/retryGivenUp`, lets [those](#downloads-that-keep-failing) be tried once more, all or only the `recordKeys`, and returns how many `records` that are.
- **Guards:** as for `reprocess`: HTTP `400` (malformed), `403` (owner, generation or assignment), `404` (unknown transform, source or record key), `409` (another configuration version, a county that is switching to one, or a `requestId` reused with other fields), `503` (county not moved to its database yet). Repeating the same request returns the first answer with `"duplicate": true`.
