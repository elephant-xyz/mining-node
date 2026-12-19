# Agent guidelines

## Releasing

Merging to `main` ships nothing. Nodes update only from a published release, and a release is cut by hand. Cut one only when the user asks for it, because every node with a `platform` block restarts into it.

To release the current `main`:

1. Check that the work is merged to `main` and that its checks are green.
2. Run `npm run release`. It needs `gh` signed in with write access to this repository. The same thing is available as Run workflow on `main` for the "Mining node" workflow in the Actions tab.
3. Wait for that run to finish. Its `release` job publishes `platform.json` and `mining-node.zip` as release `vX.Y.Z` and creates the tag on the released commit.

Rules:

- Never push a `v*` tag or bump the patch version by hand. The release job sets the patch to the workflow run number, so patch numbers skip.
- Change the version in `package.json` only to start a new minor or major line.
- A release can only come from `main`. The `releases` environment, which holds the signing key, refuses every other ref.
- Do not release a change that removes or renames a Restate handler or changes a handler signature. Nodes refuse it at startup and roll back. That kind of change needs planned maintenance, described in [docs/updates.md](docs/updates.md).

After a release:

- A node checks the feed every 15 minutes, stages the new version, and restarts into it once its county batches finish. Expect about 20 minutes on an idle node.
- Confirm on a node with the `NodeUpdater/<nodeId>/platformStatus` handler and the `current` file in its `MINING_RELEASES` directory.
- A node that fails to start a version writes it to the `rejected` file and returns to the previous one. Fix the cause and release again; the next release has a higher version and is tried afresh.
