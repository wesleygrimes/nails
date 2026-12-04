# Working on Nails

For a fresh checkout, follow the [contributor setup](CONTRIBUTING.md#setup).
Run `mise tasks` from the repository root to list development commands.
Use the [crate map](CONTRIBUTING.md#how-the-code-is-laid-out) to place changes
and the [PR guidelines](CONTRIBUTING.md#pull-requests) when opening a pull request.

Shared agent skills live in [.agents/skills](.agents/skills). Use the
[pull-request skill](.agents/skills/pull-request/SKILL.md) when opening a pull request.

## Start and finish

Start each piece of work on a fresh branch from `origin/main` and run
`mise bootstrap`. Builds go through [mbx](https://mr-boxington.jdx.dev), so a
new checkout or worktree reuses compiled crates instead of rebuilding them.

Finish by running `mise check` (plus any `mise e2e` task the change needs),
opening the pull request, and then running `mise tidy`. It removes this
checkout's build folder and anything interrupted checks left in the temporary
directory or in Postgres. Run from the main checkout, it also removes agent
worktrees whose pull request has merged.

## Rules for agents

- Work on one issue per branch. When the work is done, open a pull request
  with the pull-request skill and leave merging to a maintainer.
- Merge `origin/main` to pick up changes. Never rebase or force-push.
- Run plain commands from the repository root, one per call, and keep scratch
  files under `target/`, which git ignores. Some agent sandboxes refuse long
  piped commands or writes outside the checkout.
- If a permission check blocks a command, stop and ask. Don't work around it.
- Follow the [style rules](CONTRIBUTING.md#style). In particular, write a
  comment only when it explains why; never restate the code.
