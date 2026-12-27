# Contributing to forgehand

forgehand is a personal project; contributions are welcome, and the bar is
whether they make a single-use VM per job more reliable.

Issues and changes are welcome on either forge:

- GitLab (canonical): https://gitlab.com/dunn.dev/forgehand
- GitHub (mirror): https://github.com/andrewdunndev/forgehand

GitHub pull requests land through GitLab; the mirror then marks them merged.

## Development environment

`mise install` provides Go, just, golangci-lint and promtool at the pinned
versions. No GitHub account or hypervisor is needed: tests run against fakes and
fleeting's dummy plugin.

```
just check   the everyday gate: just lint, then just test
just lint    golangci-lint and go vet
just test    the unit tests with the race detector, and the alert rule tests
just build   bin/forgehand
```

Run `just check` before opening a merge request. CI runs the same recipe.

Two slower suites are separate. The CI job `runner-release` starts a real
actions runner against a stand-in for GitHub. To do the same, unpack a
runner release for your machine and name its directory:

```
FORGEHAND_RUNNER_RELEASE=/path/to/runner go test -v -run TestRunnerRelease ./internal/runner/
```

The CI job `vm-suite` runs the daemon and fleeting-plugin-libvirt on real VMs,
again with a stand-in for GitHub. The tests are in `internal/vmtest`; they skip
without the libvirt that the plugin's `scripts/vm-suite.sh` sets up, and that
script is only for a throwaway machine. A merge request runs them with `-short`,
which leaves out those that wait minutes for a lease to run out. To run all of
them on a branch, start its pipeline by hand.

## Conventions

- Errors say what to do next, not only what went wrong.
- `plugin_config` belongs to the plugin: forgehand passes it through untouched
  and never requires or adds a key.
- Comments are sparse and explain why, never history.
- Tests assert something that fails when the behavior breaks; check a new test
  by breaking the code under it.
