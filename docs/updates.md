# County handler updates

Omit `updates` to keep the configured local packages. To opt in, add this top-level block and replace the example values. Obtain the Ed25519 public key through a trusted channel independent of the release.

```yaml
updates:
  repository: team/handlers
  directory: /var/lib/mining-node/handlers
  publicKey: |
    -----BEGIN PUBLIC KEY-----
    <base64 SPKI public key>
    -----END PUBLIC KEY-----
```

Give one node and one Restate object key exclusive write access to this persistent directory. All workers for that node need the same paths. Keep the configured county ZIP and SHA-256 as the initial fallback. Updates use GitHub and local disk independently of archive storage.

For private repositories, supply a read-only, repository-scoped `GITHUB_TOKEN` through the service environment. Leave it unset for anonymous access. The updater sends it only to `https://api.github.com`. It follows one asset 302 to `release-assets.githubusercontent.com` or `objects.githubusercontent.com` over HTTPS without credentials. Tokens, signed URLs, response bodies and exception text stay out of updater logs and Restate results. Signed handlers run as trusted Node code and can access the process environment. Protect the signing key accordingly.

## Release contents

Publish a complete snapshot on the repository's latest GitHub Release. Attach a ZIP named `<county>.zip` for every listed county and an asset named `mining-node.json`. Use the exact configured county slug. Include only a nonempty regular `handler.js` at each ZIP root. Limit both the ZIP and its uncompressed entry to 8 MiB. Test the handler's `open`, `list` and `fetch` exports before signing. The updater checks the declared API and archive structure without executing code.

Construct a UTF-8 JSON payload like this, using the lowercase SHA-256 of the complete ZIP bytes.

```json
{
  "repository": "team/handlers",
  "sequence": 42,
  "handlerApi": 1,
  "handlers": {
    "duval": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  }
}
```

Use the exact repository spelling and a strictly increasing positive integer sequence. Keep all previously active counties in the snapshot. Only handler API 1 is supported.

Sign the exact payload bytes with Ed25519. Serialize this envelope as `mining-node.json` (maximum 1 MiB). The example uses Node's `crypto.sign` with an offline private key and a payload object.

```js
import { sign } from "node:crypto";

const bytes = Buffer.from(JSON.stringify(payload), "utf8");
const envelope = JSON.stringify({
  payload: bytes.toString("base64"),
  signature: sign(null, bytes, privateKey).toString("base64"),
});
```

## Polling and recovery

Fleet checks send an internal `NodeUpdater.reconcile` call. Restate throttles attempts to one every 15 minutes per node, including failures. Downloads share a 60-second timeout. The latest release response must fit in 4 MiB and include every asset in its asset list. Rate limits, missing assets, invalid signatures, incompatible snapshots and download failures leave the previous activation intact.

The updater stages verified ZIPs by digest and atomically renames the signed snapshot to `active.json` last. Resolve once at each county batch boundary and retain the chosen path and digest throughout that batch. The runner checks the digest again. A missing snapshot or unlisted county uses the configured fallback. Invalid local metadata fails closed. An identical release can repair missing or damaged ZIPs. Retain old ZIPs for pending work and replays. There is no automatic cleanup or runtime health rollback.

Read the shared `NodeUpdater/<nodeId>/status` handler for the last attempt time (`checkedAt`, Unix milliseconds), `result` (`active` or `failed`) and the last successful sequence and payload SHA-256 (`id`). Before the first attempt it returns null. Both the signed local snapshot and Restate state guard against older releases and conflicting payloads at the same sequence. Protect both stores. A fresh node without either record cannot detect replay of an older valid release. To restore previous code, publish its ZIP in a new signed snapshot with a higher sequence.

## Application updates

Supervised installations automatically follow signed releases from `elephant-xyz/mining-node`. The application includes the trusted Ed25519 public key. The supervisor supplies an absolute `MINING_RELEASES` directory and a communication channel for restarts. The Mac installer already supplies both. Standalone processes without the supervisor skip application updates.

Omit `platform` or set `platform: true` for the official feed. Set `platform: false` to opt out. Like all shared settings, `platform` and `updates` take effect with the [`apply` command](../README.md#settings-files-and-commands). A custom `platform` block accepts the same three keys as `updates`. Supply the repository, an independently trusted public key and a directory matching `MINING_RELEASES`. A mismatch disables that feed. A staged version is valid only for the repository, key, directory and running version that checked it. County handler feeds are separate.

Older installations that have no active application feed need a one-time upgrade to a release containing these defaults. Keep the existing working directory, downloads, Restate data and configuration. Operators already using an explicit feed can keep it. Use `platform: false` only on versions that support the boolean setting.

For a supervised test of an unreleased checkout, set `platform: false` in its isolated config to keep the candidate pinned. The version in a checkout can be lower than the latest published release.

Cut a release with `npm run release`, or with Run workflow on `main` in the Actions tab. It releases the current `main` once the checks pass. The release keeps the major and minor version from `package.json`, uses the workflow run number as the patch version and tags the commit `vX.Y.Z`. The PEM Ed25519 `RELEASE_SIGNING_KEY` lives in the repository's `releases` environment, which only `main` can use. GitHub Actions publishes `platform.json` and `mining-node.zip`. Only release changes compatible with the existing Restate service signatures, state and paused invocations through this channel. On startup the node compares Restate’s registered handler names with a dry run and refreshes the existing deployment for additions. A rollback can leave extra names in the registry; if you roll back to a release that predates an added exclusive handler such as `RecordFeeder/drain`, `SourceWorker/advanceBatched`, `SharedPublisher/compact` or `HarvestFleet/sharedCompactDone` (including after an automatic startup rollback), cancel any queued invocations for that handler in Restate so older handlers on the same key are not blocked behind them, drain or cancel any unfinished `HarvestFleet/reconcile` invocations before reverting an accepted release whose passes may have journaled compaction commands, and note that active sources or compactions may remain behind `busy:cli:source:*` or `busy:cli:compact:*` leases (24 h expiry) until cleared or resumed while all downloaded data stays intact. Removing handlers or changing signatures requires planned maintenance. The compatibility field is a publisher assertion. A breaking change needs a coordinated offline migration and an explicit change of compatibility generation.

Restate polls the application feed every 15 minutes when running under the supervisor. It checks the repository, signature, version, compatibility and ZIP digest, then installs production dependencies using the lockfile with install scripts disabled. A candidate needs access to the npm registry or a populated npm cache. While a candidate is staged, the node starts no new builds or compactions, and the downloads go on until the running builds and uploads have finished, for three hours at most. It does not wait for the upload of a CAR whose records are in the group's catalog if that upload has yet to begin or began less than 30 minutes ago: the new version sends the same file again. Each file is cut like this only once. Then the downloads stop, and when all admitted county batches have finished the supervisor starts the candidate. After three hours the node no longer waits for them, and Restate repeats their unfinished steps in the new version. The `update` field of `HarvestFleet/<nodeId>/status` shows the version and since when it waits. The old version ends itself once its shutdown is done, without Node.js's own cleanup, which can hang. A successful fleet reconcile within 60 seconds commits it. A startup failure restores the previous release and records the rejected version. The next release retries with a higher version. This check covers startup only. Keep the previous release and Restate data for recovery. Replace the supervisor and Restate server during controlled maintenance.

Inspect `NodeUpdater/<nodeId>/platformStatus` and the supervisor's `current`, `pending` and `rejected` files. The latter two files only exist during an upgrade or after a failure.

## Node.js

A release does not contain Node.js. Up to December 2026 the installer took Homebrew's, whose SQLite makes all threads wait for each other. A node that runs on it says so in its log at each start. To switch, run the [install command](../README.md) again. On an installed node it:

1. downloads the official build, checks its SHA-256 and links it as `~/.local/share/elephant-miner/node`,
2. puts it into `bin/start-node.sh`, or into the node's launch agent if that starts Node.js directly: the path to run and, first in `PATH`, its folder,
3. prints the command that restarts the node. Until then, or until the next login, the node runs on as before.

Downloads, databases, settings and Restate data stay where they are. An agent or start script that differs from what the installer writes is left alone: change the path to Node.js there. An agent made by hand is switched only if it runs `node` with `bin/supervisor.mjs` and nothing else. Before the switch there is no `./node/bin/node`: in commands that name it, use `$(brew --prefix node@24)/bin/node`.

Homebrew's Node.js stays installed. To go back, restore both in the same place and restart the node.

## Settings files

The first start of a version with the [`elephant-miner` command](../README.md#settings-files-and-commands) moves an installation that has all counties in `config.yaml`. It needs no edit, and the same counties go on with the same settings:

1. The node starts on `config.yaml` as before.
2. After its first successful fleet pass, and once the supervisor has accepted the release, it writes each county to `counties/<name>.yaml`. It never replaces a file that is already there.
3. Last, it writes `config.applied.json`. From then on that file counts, and `config.yaml` only for shared settings that you `apply`.

If the start fails or is interrupted before step 3, nothing has changed: `config.yaml` still decides, and the next start goes through the steps again. If the files cannot be written, for example in a read-only folder, the counties go on, commands are refused, the log says why, and the node tries again after each fleet pass.

`config.yaml` itself is never changed. The counties left in it are ignored, but keep them while the supervisor may still restore an older release: that release reads them, with `enabled` as it was at the upgrade. To go back to an older release later, stop the node and copy `config.applied.json` over `config.yaml` first, so that the older release gets the current settings. When you upgrade again, delete `config.applied.json` and move the `counties` folder away while the node is stopped, or the changes made in between are not used.

`config.applied.json` belongs in the backup of the node, and is as private as `config.yaml`. Without it the next start goes back to the counties of `config.yaml`. If it is damaged the node does not start, rather than run on other settings. Restore it from the backup. In an emergency you can also edit it with the node stopped: it has the layout of the old `config.yaml`, with `enabled` for each county.

The supervised node also puts the `elephant-miner` command in place at each start, and logs one line about it. After a rollback to a release from before these commands, `elephant-miner` says so and changes nothing.

## Publisher catalogs

A CAR replaces the ZIPs of its records as soon as it is checked (see [Publishing from the previous CAR](../README.md#publishing-from-the-previous-car)). With the first such CAR of a group, its `catalog.sqlite` changes to version 2. Releases up to v0.1.281 build from the ZIPs, so they refuse that catalog: after a rollback they report `Publisher catalog has invalid schema metadata (2)` for the group, publish nothing for it and delete none of its data. Mining and all other groups go on. Do not edit the version by hand, because the older release would then publish an incomplete set. After the next upgrade the group goes on by itself, with the records mined in between.

## County databases

Each county has one SQLite database, `data/counties/<fips>.sqlite` in the node's working directory. To change its tables:

1. Edit `src/county-schema.ts`.
2. Run `npm run db:generate`.
3. Commit the new folder in `migrations/` and `src/county-migrations.ts` with the edit. Never edit or remove a migration that was released.

A release may only add tables, columns and indexes. A new column must be nullable or have a default, and a unique index needs a new table. When a release fails its health check, the supervisor starts the previous one on the already updated databases, so that release must still work with them. CI fails when the migrations are missing or not additive.

On deployment the new version updates every existing database before it accepts work. For each database with pending migrations it:

1. checks for free space of twice the database size,
2. writes a complete copy to `data/counties/backups/<fips>-<last migration it contains>.sqlite`,
3. applies all pending migrations together, or none of them,
4. keeps that county's three newest backups and deletes older ones.

If any step fails, the database stays as it was, the start fails with the county's FIPS code in the error, and the supervisor restores the previous release. This work shares the 60-second health check. On APFS the copy is a clone, which takes no time and little space at first: 19 databases of 22 GB in all got a new column and a small index in 8 seconds on a busy Mac mini. Elsewhere, or while a reader keeps a part of a database in its log, every byte is copied. That took more than four minutes for the same 22 GB, so check a Linux node with large databases before you release a migration. An index on all steps adds up to 9 seconds for 1.5 million of them.

A damaged or unrelated file in `data/counties/` also stops the start. The node never replaces it. The start does not scan every page, because that can take most of the 60 seconds. Run `PRAGMA quick_check` on a copy if you suspect damage.

To restore a backup by hand:

1. Stop the node.
2. Move `<fips>.sqlite`, `<fips>.sqlite-wal` and `<fips>.sqlite-shm` out of `data/counties/`, whichever exist. A leftover `-wal` file would damage the restored database.
3. Copy the backup to `data/counties/<fips>.sqlite`.
4. Start the node. It applies the migrations the backup lacks. Anything recorded after the backup was made is missing from it, so keep the files you moved.

## Packed CARs

Releases that do not know `cars/<cid>.<hash>.car.zst` files miss the CAR in them. They try to download it and publish nothing for the group until that works. An automatic rollback cannot lead there from the first release that packs: it only happens before a release is accepted, and packing starts after that. To leave time to go back by hand, packing waits an hour when the supervisor first tries a release and `current` still names one that cannot read packed CARs. The next restart ends that wait. Without a readable `current`, packing waits an hour after every start.

To go back by hand, stop the node first. Unpack everything with the release that packed it, in the folder with `data/` and `releases/` ([without `./node/bin/node`](#nodejs) on an older installation):

```sh
./node/bin/node releases/<version>/src/pack-car.ts unpack data/publish-shared
```

It needs the space of the unpacked CARs and always leaves 2 GB free. It only unpacks `.car.zst` files. A `cars/<cid>.car` that elephant-cli wrote compressed can stay: older node releases can use it with elephant-cli 2.21 or newer, and a node never goes back to an older CLI. It ends with `No CAR is packed`, or names each file that is still packed and keeps it. You can run it again. If you have set `garbageCollection.packCars`, remove it from `config.yaml` and `config.applied.json` as well, because older releases refuse a setting they do not know. Then start the older release.

## CARs without the documents of finished years

Once the node has [deleted the documents of a year](../README.md#documents-of-finished-years), an older release takes the CAR of that group for a damaged one. It deletes nothing and publishes nothing for the group until you start a release that knows such CARs again. The node deletes no documents in the first hour after a start or while an update waits to be accepted, so an automatic rollback never gets there. The setting `garbageCollection.dropPublishedYears` has to be removed from `config.yaml` and `config.applied.json` before you start an older release.
