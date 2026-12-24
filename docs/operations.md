# Operations

Commands here use `fh` from the [Quickstart](../README.md#quickstart), which runs a command as the service user:

```bash
fh() { sudo -u forgehand XDG_RUNTIME_DIR=/run/user/$(id -u forgehand) "$@"; }
```

- [The life of a VM](#the-life-of-a-vm), [signals](#signals), [restart](#restart)
- [Upgrade without waiting for jobs](#upgrade-without-waiting-for-jobs), [update the guest image](#update-the-guest-image)
- [Metrics](#metrics), [verify a release](#verify-a-release)

## The life of a VM

```mermaid
flowchart LR
  W["waiting for a VM"] --> S["runner starting"]
  S --> L["listening"]
  L --> J["running a job"]
  W -->|"instance_acquire_timeout"| D["VM deleted"]
  S -->|"listen_timeout"| D
  L -->|"idle_timeout"| D
  J -->|"job ends"| D
```

Each wait has its own timeout, and every path ends with the VM deleted.

### Failure breaker

It counts as a failure when the plugin returns an error for a VM, or when a runner cannot be started, exits before it has a job, or misses `listen_timeout`. Five in a row in one scale set trip the breaker, and a finished job resets the count. The whole daemon then takes no more jobs, lets running jobs finish and exits with code 1. The example unit starts it again, but gives up after five exits in ten minutes. Once the cause is fixed:

```bash
fh systemctl --user reset-failed forgehand
fh systemctl --user start forgehand
```

Two problems never trip the breaker, because waiting may solve them: no VM within `instance_acquire_timeout`, and a VM that gets no network address. The service then stays active while jobs wait, so watch the [metrics](#metrics).

Before a VM is handed to a job, its plugin checks its health. An idle VM that fails `failure_threshold` checks in a row is replaced.

### If the daemon dies

VMs and their jobs keep running. The VM itself stops a runner that has started no job within `listen_timeout` + `idle_timeout` + 5 minutes, or somewhat later on a slow machine, and says so in `runner.log` in `runner.dir`.

The libvirt plugin's `reap_after`, with its timer installed, deletes VMs whose daemon is gone. Set it to the longest job plus that time or more, or it can delete the VM of a running job. `check` and the log warn when it is too short for a job to start.

## Signals

| Signal | Running jobs | Idle VMs | Exit code |
|---|---|---|---|
| `SIGQUIT`, or `systemctl stop` with the example unit | finish | deleted | 0 |
| `SIGTERM`, `SIGINT` | stopped, within `shutdown_timeout` | deleted | 0 |
| `SIGUSR1`, only with a [fixed SSH key](configuration.md#a-fixed-ssh-key) in every scale set | keep running for the next process | runner removed, VM deleted | 0 |
| `SIGKILL`, or a crash | keep running | keep running | none |

- A breaker that trips during `SIGQUIT` or `SIGUSR1` does not cut it short, but makes the exit code 1. So does a stop that takes longer than `shutdown_timeout`.
- Without a fixed key, `SIGUSR1` is ignored and logged as an error. It is also ignored until every scale set has started: send it again then.
- While running jobs finish, only `SIGTERM` and `SIGINT` have an effect. They end the wait and stop the jobs:

```bash
fh systemctl --user kill --kill-whom=main -s SIGTERM forgehand
```

`TimeoutStopSec` in the unit, 6 hours 30 minutes, must be longer than your longest job. systemd kills the daemon after that.

## Restart

At start, forgehand retries for a few minutes when GitHub cannot be reached, answers with a server error or limits the rate. Most other errors end it at once. If one scale set cannot start, those already serving finish their running jobs, and the daemon exits with code 1. With `Type=notify`, as in the example unit, the service counts as started once every scale set is connected to GitHub.

Without a fixed SSH key, a start deletes the VMs that an earlier run left, and their jobs are lost. With one, it takes them over:

- A VM that runs a job keeps running until GitHub reports the job complete, even if its runner has already exited. forgehand then asks GitHub every 30 seconds.
- A VM whose runner has no job yet is deleted, and its runner is removed. GitHub offers a job assigned to it again.
- A VM kept ready by `idle_count` stays.
- New VMs wait until the old ones are counted, for 3 minutes at most. A `SIGTERM` in that time deletes every VM, but can leave runners registered on GitHub.

The state for this is in `$STATE_DIRECTORY/<scale set name>`. The example unit sets `STATE_DIRECTORY` to `~/.local/state/forgehand`, which systemd may make a link to `~/.config/forgehand`. With a fixed key, `run` refuses to start if that variable is not set. The files hold the guests' SSH private key, so only the service user and root can read them.

## Upgrade without waiting for jobs

This needs a [fixed SSH key](configuration.md#a-fixed-ssh-key) in every scale set. The old process hands its running jobs to the new one.

```bash
fh systemctl --user kill --kill-whom=main -s SIGUSR1 forgehand
```

Wait until `fh systemctl --user is-active forgehand` prints `inactive`: idle VMs go first, and runners that are just starting must settle. Install the new binary and unit as in the README, then:

```bash
fh systemctl --user daemon-reload
fh systemctl --user start forgehand
```

`--kill-whom=main` keeps the signal away from the plugin, which runs as a child process.

## Update the guest image

GitHub retires old runner versions, and then every job fails with `update actions/runner in the guest image`. Rebuild the image before that, on a schedule that suits you.

1. Follow [the recipe](configuration.md#build-a-guest-image) again, in a new directory, up to the pool commands.
2. Copy the result under a new name. Never overwrite an image while VMs run from it.

   ```bash
   sudo install -m 0644 golden.qcow2 /var/lib/libvirt/images/golden-2.qcow2
   sudo virsh pool-refresh images
   ```

3. Set `base_volume_name = "golden-2.qcow2"` in `/var/srv/forgehand/.config/forgehand/forgehand.toml`, then restart. Running jobs finish first.

   ```bash
   fh systemctl --user restart --no-block forgehand
   ```

4. Delete the old image once no VM uses it.

## Metrics

With `listen_address` set, forgehand serves Prometheus metrics at `/metrics`. There is no password, so keep the address on loopback or behind a firewall. Besides the metrics of the two GitLab libraries it uses, fleeting and taskscaler, there are these, each with a `scaleset` label:

| Metric | Meaning |
|---|---|
| `forgehand_waiting_jobs` | assigned jobs with no runner yet, up to `max_instances`; 0 while the daemon stops on request |
| `forgehand_started_jobs_total` | jobs that a runner started; one taken over after a restart is not counted again |
| `forgehand_last_poll_timestamp_seconds` | when GitHub last answered; about once a minute even when idle, and 0 before the first answer |
| `forgehand_prepare_failures_total` | VMs that never became ready, by `stage`: `connect_info` (no address or SSH port) or `ready_command` |
| `forgehand_prepare_consecutive_failures` | such failures since the last VM that became ready |
| `forgehand_admission_refusals_total` | VMs that the plugin's admission check refused; a refusal after other VMs of the same request were created is not seen |
| `forgehand_slot_failures_total` | failed attempts to run a job, by `reason`: `acquire_timeout`, `acquire`, `runner_start`, `runner_exit` or `listen_timeout` |

[examples/alerts.yml](../examples/alerts.yml) has two Prometheus alert rules, one for forgehand and one for a gitlab-runner with a fleeting plugin. Each fires after 30 minutes in which jobs wait and none starts, or in which the daemon is down or hears nothing from GitHub or GitLab. A host that is only full fires it too.

## Verify a release

Releases from v0.2.1 on are signed with [cosign](https://docs.sigstore.dev/cosign/system_config/installation/). In the directory with the downloaded binary, and with `VERSION` set as for the [install](../README.md#install):

```bash
curl -fLO "https://gitlab.com/api/v4/projects/dunn.dev%2Fforgehand/packages/generic/forgehand/$VERSION/forgehand-linux-amd64.bundle"
cosign verify-blob forgehand-linux-amd64 --bundle forgehand-linux-amd64.bundle \
  --key https://gitlab.com/dunn.dev/pipeline/-/raw/main/containers/estate.pub \
  --insecure-ignore-tlog=true
```

It prints `Verified OK`. The last option is needed because the signatures are not in a public transparency log.

The release page lists two files with this name. The one marked "signature" is the one above; the one marked "SLSA provenance" does not work with this command. For v0.2.0 and earlier, use the command in that tag's README.
