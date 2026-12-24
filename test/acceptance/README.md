# Acceptance workflows

The workflows behind [docs/acceptance.md](../../docs/acceptance.md). To repeat a test, copy the files to
`.github/workflows/` on a branch of a test repository and push that branch as `brigada-accept-<suite>`; the branch name
selects the workflow, for example `brigada-accept-chain`. A suffix `-arc` runs the same suite on the label of the ARC
installation it was compared with.
