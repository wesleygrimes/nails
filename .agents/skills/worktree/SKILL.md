---
name: worktree
description: The workflow for any change to Nails, from a fresh worktree to a merged pull request and cleanup. Use before the first edit of a change, and to land, watch, fix, merge or clean up a branch.
---

# Worktree workflow

Every change runs in its own git worktree, lands as one squash-merged pull
request, and ends with the worktree removed. The steps are `mise worktree:*`
tasks backed by [script/worktree](../../../script/worktree). Use them instead
of hand-run `git push`, `gh pr create` or `gh pr merge`.

## 1. Start

Make one worktree per issue, branched from `origin/main`. Run
`git fetch origin` from the main checkout first, so the branch starts from
the latest `main`:

- Claude Code: `EnterWorktree`, `claude --worktree NAME`, or
  `isolation: "worktree"` for a subagent.
- Anything else, from the main checkout:
  `git worktree add .claude/worktrees/NAME -b NAME origin/main`, then work
  inside it.

Then run `mise worktree:setup` inside the worktree. The session-start hook
runs it too, but not for a worktree made mid-session, and running it twice is
harmless. It creates `tmp/`, and with `NAILS_TEST_DATABASE_URL` set, it
gives this worktree its own `mise test:postgres` database, so parallel
worktrees can't drop each other's.

## 2. Work

- One change per branch. If the work grows a second change, stop and ask.
- Run `mise format` before each commit. It takes a second, while a
  formatting miss only shows up when `land` runs the full `mise check`.
- Commit messages follow the title rules in the
  [pull-request](../pull-request/SKILL.md#2-title) skill.
- To pick up changes from `main`, run `git merge origin/main`. Never rebase or
  force-push.

## 3. Land

Write the title and body with the [pull-request](../pull-request/SKILL.md)
skill, save the body under `tmp/`, then run:

```sh
mise worktree:land "fix: preserve edited migration files" tmp/pr-body.md
```

It refuses a dirty tree or a branch behind `origin/main`, runs `mise check`
unless the change only touches docs or agent tooling, pushes, opens or updates the PR, and
prints its URL. Run the matching `mise e2e` task first if the change affects
generated apps. Land again after every fix.

## 4. Wait for CI

Run `mise worktree:wait` as a background task. It exits when the checks finish
and lists any that failed.

- **Failure.** Read the log with `gh run view RUN_ID --log-failed`. If it looks
  flaky (a timeout, a network error, nothing to do with the diff), rerun it
  once with `gh run rerun RUN_ID --failed`. Otherwise fix it, commit, and land
  again. After 3 rounds of fixes, stop and report what still fails.
- **Conflict.** `git merge origin/main`, resolve, land again.
- **Review comment.** `wait` counts the comments and reviews posted since
  your last commit. Read them with `gh pr view --comments`. For each one,
  tell the user what it asks and your take, and wait for their answer before
  changing code.

## 5. Merge

When every check is green and `wait` reported no review comments since the
last push, or the user has answered each one, run `mise worktree:merge`
without asking. It merges only if the PR's head matches your HEAD and every
check passed, squash-merges, deletes the remote branch, fast-forwards `main`
in the main checkout, and drops the worktree's database.

## 6. Clean up

A session can't delete the folder it runs in. Leave the worktree
(`ExitWorktree` in Claude Code). The next `mise tidy` or session start in the
main checkout removes merged worktrees.

If the PR merged some other way, run `mise worktree:teardown NAME` from the
main checkout. It refuses a worktree with uncommitted changes, and keeps the
branch unless it merged.
