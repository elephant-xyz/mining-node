# Elephant mining node

The first release discovers mortgage recordings, downloads PDFs or page images, and keeps their original index records. A single Node.js process hosts seven Restate services. Operators control it through local YAML and use the Restate UI for inspection.

## Standalone installation

Use Node.js 24.10+ and Restate Server 1.8.1. Start with an empty county map. In a private working directory, keep this file as `config.yaml`.

```yaml
nodeId: mac-studio
storage:
  provider: filesystem
  root: /absolute/path/to/archive
counties: {}
```

For development, install with `npm ci --ignore-scripts`. Start the server with `restate-server -c deploy/restate.toml`, then start the node with `npm start` from the same directory. Set `MINING_CONFIG` for a different YAML path. Keep ports 19070 (admin and UI), 18080 (ingress), 19080 (worker) and 15122 (server) on loopback. Only trusted users should have access to this machine. The service registers on first start and checks for new handlers at each restart. Back up `restate-data` with the server stopped.

On macOS use the following first-install sequence from a reviewed checkout. Place the checksum-verified arm64 server in `$HOME/.local/share/elephant-miner/bin/restate-server` first.

```sh
root="$HOME/.local/share/elephant-miner"
release=$(git rev-parse --short=12 HEAD)
mkdir -p "$root/releases/$release"
git archive HEAD | tar -xf - -C "$root/releases/$release"
(cd "$root/releases/$release" && npm ci --omit=dev --ignore-scripts)
printf '%s' "$release" > "$root/releases/current"
bash deploy/install-macos.sh
```

The installer creates two per-user launch agents. They start after login and restart on failure. Data, logs, configuration, and the supervisor live outside versioned releases. Monitor disk capacity, rotate logs and arrange an independent liveness check. Use a trusted tunnel for remote inspection. See [signed GitHub updates](docs/updates.md) for application and handler feeds.

## Configure a county

Replace the empty county map using an atomic file rename. This example stays disabled. The address and digest are placeholders.

```yaml
counties:
  duval:
    enabled: false
    owner: mac-studio
    generation: 1
    state: FL
    site: duval-acclaim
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
    pacing:
      { minGapMs: 1500, concurrency: 1, dailyCap: 10000, clearChallenge: 0 }
```

- Obtain county access approval and the operator's explicit consent to any disclaimer before enabling. Never buy documents, automate verification or bypass an access restriction. Network changes do not require reconfiguration. Keep the site identity, active holds, remaining quota, cooldown and operator clearance across network changes and worker transfers. Never use a change of address to retry a blocked site.
- Only use reviewed ZIPs from [county-scripts](https://github.com/elephant-xyz/county-scripts). Each contains one trusted ESM file named `handler.js` with `open`, `list` and `fetch`. It has the process's permissions. The host supplies HTTP, Cheerio, session state, restricted browser navigation and downloads, and document staging. The browser needs `browserPath` and a dedicated `profileDir`. The default browser runs one page with scripted content and subresources disabled. Node-owned sessions rebuild on process restart. Keep secrets out of YAML and handler parameters because Restate journals inputs.
- For an approved registered-user site, configure `login.url` with the exact HTTPS form action on an allowed host, `login.region` with the Parameter Store region, and `login.username` and `login.password` with distinct SecureString parameter paths. The node needs `ssm:GetParameters` only on those two resources. The IAM role must already have access to the key used to decrypt them. Never enter credential values in the config. Keep concurrency at 1. HTTP login sites cannot use a browser profile because Chrome has a separate cookie jar.
- `tools.http.login(url, userField, passwordField, encodedForm)` fills the two fields and submits through the same paced session, returning only the HTTP status. The supported flow expects a 302 response. Each login requires `login.deniedPath` for the portal’s error redirect, such as `/Applications/WebSearch/Message.aspx`. Failed logins, denial redirects and the phrase “access denied” in the first 64 KiB of any HTTP response body pause the site for operator review. A 429 during sign-in also requires operator review. Other rate-limited requests use the normal cooldown. Keep a site disabled after a denied pilot until the operator confirms access.
- Browser redirects are blocked by default. Maricopa can use `browserPdfRedirect: { from: "/recdocdata/unofficialpdfdocs.aspx", directory: "/UnOfficialDocs/pdf/" }` to allow one same-origin 302 to a PDF in that directory. Each request requires its own permit. Navigation, further redirects and other paths stay blocked.
- For S3, replace storage with `{provider: s3, bucket: elephant-mortgage-documents-904370092316, region: us-east-2}` after verifying the AWS account, permissions and credential renewal. Credentials come from the AWS SDK provider chain. Use a distinct Restate data directory for a different archive. Identity and storage changes need a restart.
- Stop and drain the old miner and disable its scheduled restart before enabling a county. Every node must have a unique identity and share the same authoritative archive. A conditional write creates `progress/owners/<county>.json` on first assignment. For transfer, pause and drain the old owner, then replace that file conditionally with the new compact JSON object containing `nodeId` and a higher `generation`. Verify the new file before enabling the new owner. Keep the same Restate state for the site. If it cannot be transferred, leave the site paused until its limits and holds have been reconciled. Independent local filesystems and legacy miners cannot coordinate through this mechanism.
- The fleet checks configuration every five seconds and between work batches. Set `enabled: false` to stop admissions. Use the same site and pacing settings across counties sharing a portal. Each request has a five-minute permit. A challenge pauses the site and writes a warning. Advance `clearChallenge` for all counties on that site only after human review and clearance. An HTTP 429 triggers a 15-minute cooldown. Exhausting the daily quota pauses the site until UTC midnight. A refused permit holds the current date for retry.
- Recent work runs by local time and covers days missed during outages. Historical dates are inclusive, newest first. Supply `backfill.importIndex: indexes/duval/job-name/` for a saved JSONL job instead of a portal backfill. Keep the date range and use a new `pass` for a deliberate rerun. A pass has its own cursor. Existing queued work survives changes. Configure the approved document codes. Indexes without codes must already be scoped to the approved types.

- To reuse a completed historical job while still searching uncovered days, set `backfill.cachedIndex` to a county prefix such as `indexes/duval/full-20261126/`. Use a trusted set of non-overlapping `YYYYMMDD-YYYYMMDD.jsonl` snapshots. Only the remaining dates in the pass are imported. A saved snapshot cannot discover later additions. Recent searches still run on schedule. Use either `cachedIndex` or `importIndex` per pass.

## Human verification in the same browser

Set `operatorBrowser: true` only on a browser county with a dedicated profile and no PDF redirect rule. Use a handler that initializes the browser in a fetch or listing step, after `open`. Every fresh Chrome process starts visible and puts the site on hold before the first automated navigation. It reserves one permit to register that hold. The initial blank tab is for the operator. By default the worker can only make restricted GET requests from the second tab.

For a public records search that requires a form submission, set `browserSearchUrl` to the exact approved HTTPS search endpoint on an allowed host. This setting enables `page.submitSearch(body)` only in an operator browser. Each call checks that the worker tab is on the configured origin before requesting a permit. The form uses the current browser session. The handler cannot choose a destination or headers. Keep login, payment, disclaimer and verification forms out of this setting.

Open the approved clerk site in the first tab, complete any verification personally and accept only approved terms. Leave Chrome open. After confirming normal access, increment only `pacing.clearChallenge` for the site. The worker starts a fresh handler session in that same browser. Redirects pause the site again. With a node-owned browser, a restart, a different package or another configuration change requires a fresh handoff. If Chrome closes during the initial blank-tab hold, the site stays paused. After confirming that the hold was for the initial handoff, advance once to reopen a blank browser and again only after completing the new handoff. Never advance the counter to get past a denial or a payment prompt.

### Independent Chrome on macOS

For an interactive clerk site, run `bash deploy/install-browser-macos.sh <site>` once as the logged-in operator. Use the site's exact configuration slug. This installs a LaunchAgent for visible Google Chrome with a private, non-default profile. Its randomly assigned DevTools listener must remain on loopback. Never expose it over the network. Use a dedicated Mac account and keep unrelated tabs and secrets out of this profile.

Set `interactiveBrowser: true`, `operatorBrowser: true`, `browserPath` to the installed Chrome executable, `profileDir` to the absolute path of `~/.local/share/elephant-miner/profiles/interactive-<site>` and `pacing.concurrency: 1`. Only one enabled county may use this site or profile. Complete the same initial handoff as above. The node records the worker target, a digest identifying the browser and assignment, and the hold counter inside that profile. Chrome retains its own cookies. Deployments and handler updates disconnect and reuse the existing worker tab. Leave both tabs open.

For a configured search endpoint, `page.searchForm(url)` allows the same origin's scripts and styles to render a matching form. Each resource uses a site permit. Set `pacing.minGapMs` to at most 15,000 for interactive forms and budget 210 seconds for the page, including the wait between requests for the document, scripts and stylesheets. Submission uses the pinned endpoint. Ordinary downloads keep the restricted path. The worker returns to a blank page after each step.

A missing browser, replacement worker tab, new Chrome process, changed assignment or expired portal session requires human review. If Chrome was quit, use `launchctl kickstart "gui/$(id -u)/xyz.elephant.miner.chrome.<site>"` to start it. A hold registered while Chrome was unavailable requires one advance to attach the new browser and a second after human verification. Never clear an unresolved portal denial.

## Camoucat browser backend

Chrome remains the default browser engine everywhere when `browser` is omitted (or set to `browser: { engine: chrome }`). A county may opt into Camoucat at runtime through `config.yaml` (no build-time or deploy-time flags) for portals that require a full JavaScript and WebSocket browser session. Older node releases enforce a strict YAML schema and reject unknown keys, so upgrade the node runtime before adding `browser` to `config.yaml`.

When a county selects `browser.engine: camoucat`, the node spawns and supervises a small Python stdio JSON-RPC sidecar embedded in `src/camoucat.ts`. Keeping the sidecar embedded inside `src/*.ts` preserves signed `mining-node.zip` self-updates and opens no loopback or network ports. Normal shutdowns, config/handler reloads, and parent exit close Camoucat through its context manager; on an RPC timeout or forced kill, the sidecar is terminated and Firefox exits when its driver pipe closes.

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

This example stays disabled (`enabled: false`). Reviewed handlers, operator consent, unique ownership, and `SitePacer` challenge holds apply, and Camoucat sessions stay serial (concurrency 1 per county). Each `page.goto()` and `page.fetch()` acquires a `SitePacer` permit (`minGapMs`, `dailyCap`, 429 cooldowns); in-page WebSocket requests driven via `page.evaluate()` do not automatically consume a permit.

```yaml
counties:
  example:
    enabled: false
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
    pacing:
      { minGapMs: 1500, concurrency: 1, dailyCap: 10000, clearChallenge: 0 }
```

Camoucat launches with `exclude_addons=[DefaultAddons.UBO]`, `main_world_eval=True`, `telemetry=False`, and the configured `headless`, `geoip`, and `os` values. Do not combine `browser.engine: camoucat` with Chrome-only settings (`browserPath`, `operatorBrowser`, `interactiveBrowser`, `browserSearchUrl`, `browserPdfRedirect`) or `login`. An optional `profileDir` enables a persistent Camoucat profile; omitting it uses a clean per-session profile.

### Operational notes

- **Readiness signal**: Target portals such as Texas PublicSearch no longer set `globalThis.socket`. Pass `{ waitForWebSocket: true }` to `page.goto(url, options)` so readiness keys off a new WebSocket connection opened by that navigation rather than `globalThis.socket`. Each `page.goto()` clears buffered WebSocket frames; when requesting multiple documents on one page, pass `{ since: lastSeq }` (from `websocketFrames()` or a prior `frame.seq`) to `waitForWebSocketFrame()`.
- **Main-world evaluation (`mw:`)**: Firefox blocks isolated-world scripts from accessing page objects. `page.fetch(url)` runs inside the page's main world using Camoucat's `mw:` prefix (blocking 3xx redirects before contacting the target via `redirect: "manual"` and preserving exact binary bytes), and `page.evaluate(expression, arg)` defaults to main-world (`mw:`) unless `{ mainWorld: false }` is passed. `page.goto()` rejects any 3xx navigation redirect (same-host or off-host) and blanks the page; because Camoucat avoids Playwright catch-all request interception to preserve browser fingerprint checks, only pass approved `hosts` URLs to `goto()`.
- **No `cf_clearance` handoff**: Raw non-browser WebSocket and HTTP clients are refused (HTTP 403 or managed challenges) and signed page images also return 403 outside the browser. Keep the admitted Camoucat browser session as the active channel for WebSocket frame capture (`page.websocketFrames`, `page.waitForWebSocketFrame`), in-session protocol calls (`page.evaluate`), signed page downloads (`page.fetch`), and diagnostic PNGs (`page.screenshot`).
- **Fail-closed challenge handling**: Non-interactive JS checks may auto-clear passively during landing readiness wait, but any interactive human check (`Verify you are human`, `Performing security verification`, `needs to review the security of your connection`, `Press & Hold`, `Unusual activity`, `Attention Required`, or `.cf-turnstile`) immediately records a `SitePacer` challenge and pauses the site for operator review. Challenges are never clicked, solved, or retried through; never use CAPTCHA solvers or proxy rotation.

## Status heartbeats

To report each county's mining status, add a `heartbeat` block. The node finds each county's five-digit FIPS code from its `state` and config name (`hillsborough` in `FL` is 12057), using the US county list in `src/fips.ts`. Set `fips` on a county only when its config name is not the county's name:

```yaml
heartbeat:
  url: https://<account-domain>/system/flows/heartbeat-ingest/invocations
  intervalMs: 60000
counties:
  dallas-or:
    state: TX
    fips: "48113"
```

The node detects its public IPv4 from `checkip.amazonaws.com` and rechecks it hourly. Set `ipAddress` to send a fixed address instead; while no address is known, no heartbeat is sent. Set `HEARTBEAT_API_KEY` in the node's environment. Never put the key in YAML. Every interval, the node sends one heartbeat per owned county with a known FIPS code: `RUNNING` while it works, `BLOCKED` during a challenge, cooldown or hold, `COMPLETED` once a backfill without a recent schedule has finished and drained, and one `STOPPED` after a county is disabled. Backfill discovery is reported as the `prepare` stage, with `target_date` at `backfill.through` and `done_date` at the current cursor. Heartbeats run outside Restate. A failed heartbeat is logged and never affects mining.

## Recovery and inspection

Use [Restate UI](http://127.0.0.1:19070/) or POST to these loopback ingress paths.

| Path                                                          | Information                                                                                                                        |
| ------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `/HarvestFleet/mac-studio/status`                             | Last reconcile, version, assignment and site pauses                                                                                |
| `/HarvestCounty/duval/status` and `/HarvestCounty/duval/gaps` | Recent and backfill progress, incomplete searches and next repair times                                                            |
| `/DocumentLedger/duval/status`                                | Stored, delayed, review and ready counts                                                                                           |
| `/DocumentLedger/duval/lookup`                                | Pass the JSON string request identifier as the body                                                                                |
| `/DocumentLedger/duval/retry`                                 | After fixing a failure, POST the JSON string request identifier to requeue one document in review. Returns false for other states. |
| `/SitePacer/duval-acclaim/status`                             | Leases, challenge, spacing and daily use                                                                                           |

A search is one calendar day. Truncated days, malformed rows and count mismatches leave a durable gap. Known rows proceed while the search retries. Review persistent gaps with the county operator. A missing PDF retries daily. A transient failure backs off from one minute up to an hour, then enters review on the eighth attempt. Check unresolved records before declaring coverage complete. The ledger ignores repeat identifiers.
For S3, the node lists object keys once per bucket, county, year and ownership generation. It saves instrument IDs under `data/inventory` in the service working directory. Either `document.pdf` or `index.json` is enough to skip a document. This uses the normalized storage path as identity. Skips make no per-document S3 or portal requests. A PDF without a receipt also counts as present, even if a receipt upload failed. They do not certify a receipt, checksum or complete page set. Filesystem archives retain their metadata checks.

The single county writer adds each new PDF or page-set receipt to the inventory at upload. It uses conditional writes for PDFs and receipts. If the process loses the response to that write, the next run rebuilds the affected year from a bulk listing. Keep other writers off the prefix. The node does not detect external deletions. After an external import, drain the worker and move the corresponding local inventory files aside before restarting. The ledger still retains completed IDs. Use a new ownership generation for a transfer.

The worker reads up to 64 queue entries from one lane. It plans work within one year, skips known documents and records an outcome for each processed row. Successful files are saved as they arrive. Only failed documents go to retry or review. Unstarted rows stay queued.

For HTTP handlers that can use independent sessions, set `pacing.concurrency` to the maximum simultaneous downloads per county (1 by default, up to 8). The site also enforces that limit across counties, including `minGapMs` between request starts and a shared daily cap. Browser and disclaimer sessions stay serial. Keep other session-dependent handlers at 1. Each slot has its own cookie jar and handler state. Archive writes stay serial per county.

At 1 the worker stops at the first missing document. At 2 it can attempt up to four missing documents in a turn, refilling a free slot while another download is still running. Larger settings allow up to twice the slot count per turn. A blocked result stops refills and lets requests already in flight finish. To return to serial downloads, set `pacing.concurrency` to 1. Drain before switching code versions.

The fleet schedules ready work immediately through the same ownership, configuration and site checks. Website requests still require individual permits. During a long cooldown, the node can process cached listings and archived documents until it encounters work that requires the portal. A human challenge pauses the whole site. Drain active work before upgrading or rolling back because the private batch messages have changed.

`counts.stored` includes `counts.skipped` (archive hits since this upgrade). Already known ledger IDs do not increment either count. For a separate integrity check in Node, import `createArchive` from `src/archive.ts` and call `await createArchive(config.storage).audit(row)` with a saved index row. This reads and hashes every file. It returns false for a missing receipt and throws on a mismatch. PDF validation covers file boundaries and hashes.

- `indexes/<county>/<pass-id>/<from>-<to>.jsonl` holds recording metadata.
- `documents/<ST>/<county>/<year>/<instrument>/` holds `document.pdf` or numbered PNGs and the final `index.json`. Join by `requestIdentifier`.
- `progress/<county>-<year>.json` mirrors the latest county-wide snapshot for work touching that year. Restate remains authoritative for scheduling.

## Extract loan fields (macOS)

The node can read loan fields from archived documents with the free macOS OCR engines, Apple Vision and LiveText, and a rule-based parser (`src/parser.ts`). No document leaves the machine. Install the Xcode command-line tools (`xcode-select --install`) so `swiftc` is on the service `PATH`. On first use the node compiles `src/mac-ocr.swift` into `data/bin/` in the service working directory. LiveText is reached through a private Apple class, as the `ocrmac` package does. If a macOS update removes it, extraction continues with Vision alone and each record lists the engines it used.

```yaml
extraction:
  enabled: true
  counties: [duval, tarrant]
  years: { from: 2026, through: 2019 }
  pages: 2
  concurrency: 2
```

- Each listed county needs an entry under `counties` for its state. Downloads for that county may stay disabled.
- `DocumentExtractor/<county>` walks `documents/<ST>/<county>/<year>/` newest year first, in batches of `batch` (32). It processes documents without a record, then waits `idleMs` (one hour) before the next pass. The node starts each county's loop from its poll on macOS.
- It reads the first `pages` pages. A short first page without any instrument wording counts as a county cover sheet and is skipped.
- `parcel_id` is the parcel or tax account number as the instrument prints it ("APN #", "Parcel ID Number", "Tax Parcel Number", "Assessor's Parcel No.", or "PIN" in the header). If the first pages do not show it, the node also checks a skipped cover sheet and the next page. `method.parcelPage` records where it was found. About half of recorded mortgages print one; the format follows the county's own numbering, so normalize it before joining to parcels.
- It writes `extracted/<ST>/<county>/<year>/<instrument>.json` and never overwrites one. Fields: `loan_amount`, `note_amount`, `note_date`, `end_date`, `term_months`, `mortgage_type`, `prepayment_penalty_indicator`, `mers_min`, `parcel_id`, plus `lender_name` and `borrower_names` as read from the document. The county index stays the source for parties.
- Each field comes from Vision, or from LiveText when Vision left it blank. `sources` names the engine per field. A missing loan amount, note date or maturity date, or a disagreement between the engines on one of them, sets `needs_review` and lists the reasons. Values are never guessed.
- A document that fails three times gets a record with `needs_review` and the reason. To redo one, delete its record.
- `/DocumentExtractor/<county>/status` reports the current year, passes and counts.

### County readiness gate

Before enabling extraction for a county, check that the parser reads it without changes. The gate uses no model: it extracts a reproducible random sample and reports how often each field was filled and how often a record contradicts itself or the county index.

```sh
curl 127.0.0.1:18080/ExtractionGate/duval-1/run/send --json '{"county":"duval","size":50}'
curl -X POST 127.0.0.1:18080/ExtractionGate/duval-1/status
```

- The sample comes from the last three years by default (`years` overrides it) and depends only on the gate key or `seed`. Its records go to `gates/<county>/<parserVersion>/<gate>/records/`, never to the extraction output, and the report to `report.json` beside them.
- Every extracted record carries `checks`: the loan amount in figures against the amount written in words, the note date against the recording date and the maturity, a whole-year term, and agreement between Vision and LiveText.
- The verdict is PASS when at most 1 amount disagrees with its words, at most 1 document has impossible dates, at most 3 have engine disagreements, at most 2 cannot be read, and loan amount, note date and maturity are each filled on at least 60% of documents. Override any limit with `thresholds`.
- After a parser change, gate the county on a new sample (a new key), then replay every enabled county's saved sample with `bases` from its report and `baseline` set to its gate prefix. Any field that was filled before and now differs or is blank fails the gate.
- Gate samples hold real documents' fields. Keep them in the archive, not in the repository.

### Build the Mortgage group for Atlas

```bash
set -a; . ~/.config/oracle/filebase-mortgage.env; set +a   # FILEBASE_ACCESS_KEY, _SECRET_KEY, _BUCKET
node src/mortgage-group-cli.ts --state FL --county duval --pin
```

This turns a county's extraction records into `data/groups/<county>/`, one directory per
parcel, written entirely from the documents (no lookups):

- `parcel` `{"parcel_identifier"}` in the county's published form, from the county's
  county-scripts handler (`parcelIdentifier(printed)`; Duval adds an `R`, Hillsborough and
  Wake rearrange their PINs). A county whose handler has no rule has its loans held back →
  `parcel_has_loan` → `loan`. Identical content gives the identical CID, so the loan joins the
  county's parcel by design (checked on Duval: same CID as the published parcel).
- `loan` → `loan_has_file` → `file`: every stored page pinned to IPFS (`ipfs_url`), read back
  through the gateway and checked by sha256 before its CID is used; `original_url` is the
  county's document URL
- `person` / `company` → `*_has_loan` → `loan`: the borrowers as printed, with the lexicon's
  fields, so a borrower written as the county writes the owner is the same CID
- `source_http_request` → `source_http_request_has_source_document` → `source_document`: the
  OCR text the loan was read from, inline (gzip)
- Seed: the printed address → `address_has_parcel` → the same parcel

A loan without a parcel number in the county's form, or without a printed address, goes to
`data/groups/<county>.held.json` with its reason. Without `--pin` the files keep
`ipfs_url: null`: a dry run, never publish it. A county that already publishes a `mortgage`
group is refused unless `--allow-replace`, because a new archive replaces the old one. Then
validate and publish the directory with the Oracle's `elephant-cli` sequence.

## Verification

Run `npm run check` and `npm test`. The check runs Oxlint, Oxfmt and strict TypeScript on the node, tests and deployment scripts. Apply formatting with `npm run format`. Set `RESTATE_SERVER` to the absolute server binary, `CHROME_PATH` to a Chrome executable, and `CAMOUCAT_PYTHON` to a Python interpreter with `camoucat==0.5.12` installed to include all local integration suites. The tests use temporary storage, synthetic responses, local HTTP and WebSocket servers and mocked AWS and GitHub calls. No live county or production storage is required.
