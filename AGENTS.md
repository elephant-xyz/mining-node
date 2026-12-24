# Mining node

## What belongs where

The CLI does one job correctly. The node decides when jobs run. The
configuration describes the county.

- **`elephant-cli`** owns everything inside one operation: fetching, transforming,
  validating, deduplicating, building files and uploading. That includes the
  output format, the disk space and child processes it needs, cleaning up its own
  unfinished files, and a clear error when it cannot finish.
- **`mining-node`** owns everything between operations: which county and group
  runs, when, how many in parallel, the pace per site, retries, limits such as
  the free space to keep, stored downloads and their cleanup, and Atlas proposals.
- **`cli-configurations`** owns what is specific to a county: sources, scripts,
  record identities and source priority.

The node passes settings to the CLI and acts on its result or error. It never
predicts, repeats or corrects what the CLI does. If the CLI gives a wrong or
incomplete result, fix the CLI. The CLI never schedules work and does not know
about other counties or earlier runs. It uses only what it is given.

To decide, ask: would someone who runs the CLI by hand, without a node, need
this? Then it belongs in the CLI.

## Defaults and data preservation

Enable every feature by default. Supply working defaults so an existing
installation picks up new functionality without a configuration edit. Use
configuration for overrides and explicit opt-outs. Test the omitted setting
as well as the override.

Backward compatibility is optional. Preserving downloaded data is mandatory.
An upgrade, rollback or configuration change must keep existing downloads
intact and usable, including the state needed to find them and resume work.
If a format changes, migrate or retain the existing data and verify recovery
before removing the old copy. Never require wiping the archive or downloading
the same records again to upgrade.

## Testing before a merge

Most changes need green checks and a clean ponytail review loop. A full
end-to-end run is not required for any PR.

Add one short test on the Mac mini when a PR does either of these:

- deletes, moves, converts or recovers stored data
- changes how a running node starts, updates or takes over unfinished work

Test only that risk, on a copy or on test data, before the merge. The agent
that wrote the change runs it. Put the revision, the steps, the result and
what was not tested in the PR.

When asking to merge, tell the user what the risk is and name any missing
review or test. Never merge, publish or deploy without authorization.

After each release, watch the production node: the version it runs, failed
work, CPU, free disk space and the first publications.

### Test safety

- Never test on the production node. Use a separate configuration and data
  folder with `platform: false`, so a published release cannot replace the
  candidate.
- Do not open Atlas pull requests for tests, and never update a production
  proposal from one.
- Never use a relay, a proxy or a change of address to get past a blocked
  site. Report the site as blocked.
- Say plainly what was replaced by a mock, saved input or a manual step.
- Redact credentials and personal data in the evidence.

## Releasing

Merging to `main` ships nothing. Cut a release by hand only when the user asks. Supervised nodes check for signed application releases by default, including installations without a `platform` block. A release can restart the entire fleet. Operators can set `platform: false` to opt out.

To release the current `main`:

1. Check that the work is merged to `main` and that its checks are green.
2. Run `npm run release`. It needs `gh` signed in with write access to this repository. The same thing is available as Run workflow on `main` for the "Mining node" workflow in the Actions tab.
3. Wait for that run to finish. Its `release` job publishes `platform.json` and `mining-node.zip` as release `vX.Y.Z` and creates the tag on the released commit.

The dashboard in `ui/` has releases of its own, `ui-vX.Y.Z`, and never needs a node release. Run `npm run release:ui`, or Run workflow on `main` for the "Dashboard" workflow. Installed dashboards take it within 15 minutes and restart only themselves.

Rules:

- A dashboard release must never be the repository's latest release: every node and the installer take that one for the node's own. The job checks this. If it fails, mark the newest `v*` release as latest at once.
- Never push a `v*` or `ui-v*` tag or bump the patch version by hand. The release job sets the patch to the workflow run number, so patch numbers skip.
- Change the version in `package.json` only to start a new minor or major line.
- A release can only come from `main`. The `releases` environment, which holds the signing key, refuses every other ref.
- Do not release a change that removes or renames a Restate handler or changes a handler signature. Nodes refuse it at startup and roll back. That kind of change needs planned maintenance, described in [docs/updates.md](docs/updates.md).
- Change county database tables only by adding, and commit the generated migration with the change. See [docs/updates.md](docs/updates.md#county-databases).

After a release:

- A node checks the feed every 15 minutes, stages the new version, and restarts into it once its county batches finish. Expect about 20 minutes on an idle node.
- Confirm on a node with the `NodeUpdater/<nodeId>/platformStatus` handler and the `current` file in its `MINING_RELEASES` directory.
- A node that fails to start a version writes it to the `rejected` file and returns to the previous one. Fix the cause and release again; the next release has a higher version and is tried afresh.
