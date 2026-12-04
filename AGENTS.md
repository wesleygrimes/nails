# Working on Nails

For a fresh checkout, follow the [contributor setup](CONTRIBUTING.md#setup).
Run `mise tasks` from the repository root to list development commands. Use
the [crate map](CONTRIBUTING.md#how-the-code-is-laid-out) to place changes and
follow the [style rules](CONTRIBUTING.md#style). In particular, write a
comment only when it explains why; never restate the code.

## Skills

Shared skills live in [.agents/skills](.agents/skills). Use one when:

- [worktree](.agents/skills/worktree/SKILL.md): you start a change, or land,
  watch, fix, merge or clean up a branch. Every change follows it.
- [pull-request](.agents/skills/pull-request/SKILL.md): you write a pull
  request title or body.

## Rules

- Before picking new work, check `gh issue list --label ci-failure`. An
  open one means CI is failing on `main`, so fix that first.
- Work on one issue per worktree and branch, and finish with a merged pull
  request, as the worktree skill describes.
- Run plain commands, one per call, and keep scratch files under `tmp/`,
  which git ignores. Some agent sandboxes refuse long piped commands or
  writes outside the checkout, and `target/` is a link into the mbx build
  cache outside it.
- If a permission check blocks a command, stop and ask. Don't work around it.
