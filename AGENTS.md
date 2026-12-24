# Mining node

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

## Mandatory E2E before every merge

**Nothing may be merged before full E2E passes**, except the low-risk changes
below. This applies to every other PR, including standalone changes and each
layer of a stack. Test the unmerged
candidate on any Mac host and record the evidence before any merge.
If the candidate changes, rerun E2E on the new revision. If a step is blocked
or fails, stop before merging or releasing and report the gap.

**A dry run is never E2E.** Local artifacts, CI, an empty-fleet startup and
a draft PR alone are partial verification. Answer **no** if testing stopped
at any of those points.

### Low-risk changes may skip E2E

A PR may merge without E2E when its checks are green and it changes none of:

- the content or format of what gets published, or when it is published
- how data is deleted, moved, migrated or recovered
- Restate handlers, journaled steps, scheduling or concurrency
- startup, updates, releases, credentials or network access

State in the PR that E2E is skipped and why the change is low risk. Tell the
user so when asking to merge. When in doubt, the change is not low risk.

## What counts as end-to-end (E2E) verification

Reserve **E2E passed** for one reproducible run of the actual mining node on
any Mac host, from fresh live acquisition through scheduled publication
and independent verification at the intended external destination.
Separate successful component tests cannot be combined into an E2E pass.

- Before starting an unreleased candidate under the supervisor, set
  `platform: false` in its isolated test configuration so a published release
  cannot replace it. Verify the running revision at the start and finish.
  Report default-on updates separately as an isolated integration check.
- Start the candidate node and CLI through the documented operator setup.
  Use the intended county configuration and real Restate scheduler. The
  service must have everything it needs after an unattended restart, including
  credentials, network access and any proxy configuration.
- Let the node schedule and execute every applicable step. Trace the same
  records through listing and fetching, durable storage, assembly, transforms,
  validation and scheduled publication. Verify the result independently at the
  destination and reconcile it with node status, retries and cleanup.
- For IPFS and Atlas, the scheduled node must upload the real CAR and tables
  and create a **draft Atlas PR from the outset**. Never open a ready-for-review
  PR, update a production proposal, mark the draft ready, or merge it for E2E.
  If draft creation cannot be guaranteed, stop before submission.
- Independently retrieve the uploaded content by CID and check its integrity
  and records. Verify the intended county and group reference those CIDs on
  the draft PR's head commit. This is the E2E endpoint. Atlas's own checks are
  not required: they skip drafts.
- Once the evidence is recorded, close every draft Atlas PR the test created,
  unmerged. Close only those with this test's verification IDs. Production
  rollout and post-merge cleanup are separate. Never merge, publish or deploy
  without authorization.

If the node gets HTTP 403 and a manually launched CLI succeeds with a temporary
relay or an injected `HTTPS_PROXY`, **node E2E is blocked**. Identify the
missing capability, then rerun from the start once the supported setup works.
Label direct CLI or helper calls, manually supplied downloads, state edits,
saved-input replays, mocks and synthetic fixtures as partial or integration
tests. Disclose each bypass and the steps it leaves unverified.

Report the host, node and CLI revisions, configuration pin, counties, sources,
groups and tested endpoint. Include reproducible steps, record counts and
traceable evidence such as run IDs, CIDs and draft PRs. Redact credentials
and personal data. Report blocked or untested paths separately.

## Releasing

Merging to `main` ships nothing. Cut a release by hand only when the user asks. Supervised nodes check for signed application releases by default, including installations without a `platform` block. A release can restart the entire fleet. Operators can set `platform: false` to opt out.

To release the current `main`:

1. Check that the work is merged to `main` and that its checks are green.
2. Run `npm run release`. It needs `gh` signed in with write access to this repository. The same thing is available as Run workflow on `main` for the "Mining node" workflow in the Actions tab.
3. Wait for that run to finish. Its `release` job publishes `platform.json` and `mining-node.zip` as release `vX.Y.Z` and creates the tag on the released commit.

Rules:

- Never push a `v*` tag or bump the patch version by hand. The release job sets the patch to the workflow run number, so patch numbers skip.
- Change the version in `package.json` only to start a new minor or major line.
- A release can only come from `main`. The `releases` environment, which holds the signing key, refuses every other ref.
- Do not release a change that removes or renames a Restate handler or changes a handler signature. Nodes refuse it at startup and roll back. That kind of change needs planned maintenance, described in [docs/updates.md](docs/updates.md).
- Change county database tables only by adding, and commit the generated migration with the change. See [docs/updates.md](docs/updates.md#county-databases).

After a release:

- A node checks the feed every 15 minutes, stages the new version, and restarts into it once its county batches finish. Expect about 20 minutes on an idle node.
- Confirm on a node with the `NodeUpdater/<nodeId>/platformStatus` handler and the `current` file in its `MINING_RELEASES` directory.
- A node that fails to start a version writes it to the `rejected` file and returns to the previous one. Fix the cause and release again; the next release has a higher version and is tried afresh.
