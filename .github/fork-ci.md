# Fork CI for pull requests

CI for pull requests targeted at `master` and most feature branches runs in your fork, not in `apache/ozone`. Pushing to a branch of your fork starts the [build-branch](./workflows/post-commit.yml) workflow there. The `build-branch (fork)` check on the pull request mirrors the run for the latest commit of the PR and links to it. It may take 15 minutes or more to appear or to follow a new run.

## Set up your fork

1. Open the **Actions** tab of your fork and enable workflows.
2. You may want to disable these workflows in your fork, because they are only useful in `apache/ozone`:
   - `close-stale-prs`
   - `scheduled-label-pull-requests`

## Start from a tested commit

We recommend using the latest commit of `master` that passed the [scheduled CI](https://github.com/apache/ozone/actions/workflows/schedule-main-build.yml?query=is%3Asuccess), both for `master` of your fork and as the base of your branch. The commit is shown in the title of each run (`CI for <commit> on schedule`).

```
git fetch https://github.com/apache/ozone.git master
git checkout -b HDDS-1234 <commit>
git push origin <commit>:master  # origin is your fork
```

Skip the last command if `master` of your fork already has the commit.

Benefits:
- No failures caused by a broken commit on `master` that is unrelated to your change.
- More of the build may be served from the build cache, and the dependency cache created on `master` of your fork matches your branch.
- A branch that only changes files irrelevant for CI (e.g. docs) does not start `build-branch`, unless `master` of your fork is behind the base of the branch.

**Sync fork** in the GitHub UI updates `master` to the latest commit, which may not have been tested yet.

To update an existing branch, merge a tested commit the same way: `git merge --no-edit <commit>`.

## If the check finds no run

`build-branch (fork)` reports **No fork run for this commit**, **Workflows are disabled on the fork** or **Workflow not available on the fork** when it does not find a run in your fork for the latest commit of the PR. This is expected if the PR only changes files irrelevant for CI, e.g. docs. Otherwise:

1. Open the **Actions** tab of your fork. If it says "Workflows are not currently being run on this fork", re-enable workflows there. This can happen again later, without notice.
2. Start a run for the latest commit of the PR. Runs are not started retroactively for commits pushed while workflows were disabled. Either:
   - push a commit with a real change to the branch. The workflow has a path filter, so an empty commit does not start a run, nor does one that only changes files irrelevant for CI.
   - or run `build-branch` manually from the **Actions** tab, selecting your PR branch. This requires `master` of your fork to have the current workflows.
