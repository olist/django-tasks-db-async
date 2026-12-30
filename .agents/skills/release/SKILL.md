---
name: release
description: Release a new version of django-tasks-db-async. Prepares the changelog in a pull request and, after it is merged, tags the release and publishes it on GitHub, which publishes the package on PyPI.
disable-model-invocation: true
---

# Release django-tasks-db-async

A release has two stages: preparing the changelog in a pull request, and,
after the user merges it, tagging and publishing. Never merge the pull request
yourself. Publishing a release uploads the package to PyPI, which cannot be
undone: ask the user for confirmation before step 3.

Conventions:

- Versions follow Semantic Versioning. Tags are `v<version>`, such as `v0.1.0`;
  releases are named without the `v`, such as `0.1.0`.
- The package version comes from the tag, through hatch-vcs. There is no
  version to bump in the code.
- `.github/workflows/release.yml` builds the package and publishes it on PyPI
  when a GitHub release is published. Pushing a tag or editing a release does
  not trigger it.

## 1. Prepare the changelog

1. Start from an up-to-date, clean `main`: `git fetch origin`, check that
   `git status` is clean, and that the latest run of the `tests` workflow on
   `main` passed (`gh run list --branch main --workflow tests.yml --limit 1`).
2. Read the `[Unreleased]` section of `CHANGELOG.md`. Stop if it is empty.
   Also check that the latest tag has its own section. If it does not, some
   `[Unreleased]` entries may already be published: compare with
   `git log v<previous>..origin/main` and ask the user how to split them.
3. Propose the version, and wait for the user to confirm it: major for
   breaking changes, minor for additions and deprecations, patch for fixes
   only. Entries marked **Breaking** and entries under `Removed` count as
   breaking changes.
4. Create the branch `chore/release-<version>` from `origin/main`.
5. In `CHANGELOG.md`:
   - Add `## [<version>] - <today, YYYY-MM-DD>` right below `## [Unreleased]`,
     so the existing entries move to the new version and `[Unreleased]` is
     left empty.
   - At the end of the file, change the `[Unreleased]` link to
     `compare/v<version>...HEAD` and add, below it,
     `[<version>]: https://github.com/olist/django-tasks-db-async/compare/v<previous>...v<version>`.
6. If `src/django_tasks_db_async/.agents/skills/django-tasks-db-async-upgrade/SKILL.md`
   exists and has an `Unreleased` section, rename it to the version.
7. Commit with `🔧 prepare the changelog for <version>`, push the branch,
   and open a pull request to `main` with the same title, listing the version
   and the main changes.
8. Stop and ask the user to merge the pull request. Continue only after they
   say it is merged.

## 2. Tag the release

1. `git fetch origin`, then confirm the pull request is merged and find the
   release commit: `gh pr view <number> --json state,mergeCommit`. The
   repository allows merge, squash and rebase, so always use `mergeCommit`,
   never the hash on the release branch. Check that it is on `origin/main`
   (`git merge-base --is-ancestor <release commit> origin/main`) and that
   `CHANGELOG.md` in it (`git show <release commit>:CHANGELOG.md`) has the
   `[<version>]` section.
2. Wait for the `tests` workflow of the release commit on `main` to pass
   (`gh run list --commit <release commit> --workflow tests.yml`). Stop and
   report if it fails.
3. Create an annotated tag on the release commit, never on the release branch
   nor on the tip of `main`, which may have moved on:
   `git tag -m "v<version>" v<version> <release commit>`. Tags are signed by
   the git configuration (`tag.gpgSign`), which also requires the message;
   never pass `--no-sign`.
4. Check the version the build gets: `git checkout --detach v<version>`, then
   `hatch version` must print exactly `<version>`. Go back to the previous
   branch afterwards.

## 3. Publish

Ask the user to confirm before this step, naming the version and saying that
it publishes the package on PyPI.

1. Push the tag: `git push origin v<version>`. Check that
   `git ls-remote --tags origin v<version>` (the `^{}` line) points to the
   release commit.
2. Create the release only after the tag is on the remote. Without the tag,
   GitHub creates it on the tip of the default branch:

   ```console
   gh release create v<version> --verify-tag --title <version> --generate-notes --latest
   ```

3. Watch the `Build & Release` workflow run triggered by the release
   (`gh run list --workflow release.yml --limit 1`, then `gh run watch`), and
   report its result. When it passes, check that
   `https://pypi.org/pypi/django-tasks-db-async/<version>/json` exists.
4. Update the local `main` to `origin/main` and delete the release branch,
   locally and on the remote if GitHub did not.

## If something goes wrong

- If the tag points to the wrong commit and the release was not published,
  delete the tag on the remote and locally, then go back to step 2.3.
- If the release workflow fails, do not delete or recreate the release:
  report the failure and the run URL to the user. A version uploaded to PyPI
  can never be uploaded again, even after deleting it.
