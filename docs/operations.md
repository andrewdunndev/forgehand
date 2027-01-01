# Operations

Commands here use `fh` from the [Quickstart](../README.md#quickstart), which runs a command as the service user:

```bash
fh() { sudo -u forgehand XDG_RUNTIME_DIR=/run/user/$(id -u forgehand) "$@"; }
```

- [The life of a VM](#the-life-of-a-vm), [signals](#signals), [restart](#restart)
- [Upgrade without waiting for jobs](#upgrade-without-waiting-for-jobs), [update the guest image](#update-the-guest-image)
- [Metrics](#metrics), [verify a release](#verify-a-release)

## The life of a VM

![forgehand waits for a VM, then for its runner, then for a job; each wait has a timeout key, and of the three timeouts only the runner's counts toward the five failures in a row that stop forgehand.](../diagrams/waits.svg)

### Failure breaker

A runner that cannot be started counts as a failure too, and so does one that exits while idle. The breaker counts each scale set on its own. When the breaker trips, the whole daemon takes no more jobs, lets running jobs finish and exits with code 1. The example unit starts it again, but gives up after five exits in ten minutes. Once the cause is fixed:

```bash
fh systemctl --user reset-failed forgehand
fh systemctl --user start forgehand
```

A VM that never becomes ready is not counted either, whether the plugin cannot create it, it gets no network address or `instance_ready_command` fails. The service then stays active while jobs wait, so watch the [metrics](#metrics).

### When the plugin cannot create VMs

If the plugin of a running scale set fails to create a VM, for example because its PCI device went back to its normal driver, forgehand tries again, first after 5 seconds and in the end every minute. It logs the reason once, and again only if the reason changes:

```
scale set cannot create VMs: trying it again: at_least_every=1m0s error="..."
scale set still cannot create VMs, for another reason: error="..."
VM created after earlier failures: after=12m30s
```

`systemctl status` shows `serving 1 of 2 scale sets` and names the scale set until it creates a VM again. With no job waiting, that can be long after the cause is fixed. The service stays active, running jobs go on, and no restart is needed once the cause is fixed. If jobs wait meanwhile, the alert `ForgehandNotServing` fires after about 30 minutes. A [full host](#the-log-while-a-host-is-full) is not such a failure and does not change the status.

### Health checks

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
- Without a fixed key, `SIGUSR1` is ignored and logged as an error. It is also ignored during the start, until each scale set has started or failed to: send it again then.
- While running jobs finish, only `SIGTERM` and `SIGINT` have an effect. They end the wait and stop the jobs:

```bash
fh systemctl --user kill --kill-whom=main -s SIGTERM forgehand
```

`TimeoutStopSec` in the unit, 6 hours 30 minutes, must be longer than your longest job. systemd kills the daemon after that.

## Restart

At start, forgehand retries for a few minutes when GitHub cannot be reached, answers with a server error or limits the rate. Most other errors end it at once, those that `forgehand check` finds among them: scale sets already serving finish their running jobs, and the daemon exits with code 1. With `Type=notify`, as in the example unit, the service counts as started once every scale set that could start is connected to GitHub.

If the plugin of one scale set does not start, for example because its PCI device is not ready or a `plugin_config` key is wrong, the others serve without it. forgehand logs the reason as `scale set cannot start` and tries again, first after 5 seconds and in the end every minute. A cause outside the configuration therefore needs no restart once it is fixed; a change to the configuration does. Meanwhile `systemctl status` shows `serving 1 of 2 scale sets` and names the one that is down, and the alert `ForgehandNotServing` fires for that scale set after about 30 minutes.

If no scale set can start, forgehand goes on trying too, but the service does not count as started: `systemctl start` waits, and systemd restarts the daemon every 10 minutes (`TimeoutStartSec`). Read the log if a start hangs. After a mistake in `plugin_config`, correct it and restart the service.

`systemctl stop` ends such a daemon at once, or within `shutdown_timeout` if a try is under way that does not succeed. VMs that an earlier run left, and their jobs, keep running. What the next daemon does with them depends on the SSH key, as described below.

A job queued while its scale set was down can start some minutes after the recovery. GitHub may have given up assigning it, which the log shows as `job completed` with an empty `runner` and `result=canceled`, and offers it again later. Leave it queued.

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

Wait until `fh systemctl --user is-active forgehand` prints `inactive`: idle VMs go first, and runners that are just starting must settle. If it prints `activating`, no scale set serves yet, and systemd starts the daemon again after the signal: use `systemctl --user stop` instead. Install the new binary and unit as in the README, then:

```bash
fh systemctl --user daemon-reload
fh systemctl --user start forgehand
```

`--kill-whom=main` keeps the signal away from the plugin, which runs as a child process.

## Update the guest image

GitHub retires old runner versions, and then every job fails with `runner retired`. Rebuild the image before that, on a schedule that suits you.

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
| `forgehand_waiting_jobs` | assigned jobs with no runner yet, up to `max_instances`; 0 while the daemon stops on request, and for a scale set that cannot start, whose jobs wait at GitHub unseen |
| `forgehand_started_jobs_total` | jobs that a runner started; one taken over after a restart is not counted again |
| `forgehand_last_poll_timestamp_seconds` | when GitHub last answered; about once a minute even when idle, and 0 before the first answer |
| `forgehand_prepare_failures_total` | VMs that never became ready, by `stage`: `connect_info` (no address or SSH port) or `ready_command` |
| `forgehand_prepare_consecutive_failures` | such failures since the last VM that became ready |
| `forgehand_admission_refusals_total` | VMs that the plugin's admission check refused; a refusal after other VMs of the same request were created is not seen |
| `forgehand_admission_refused` | 1 while jobs wait and the admission check refuses to create VMs; 0 once a VM is created, a create fails for another reason, no job waits, or creates have not been tried for 5 minutes |
| `forgehand_admission_refused_seconds_total` | seconds in which that was 1, however many jobs waited |
| `forgehand_job_queue_duration_seconds` | histogram of the time from a job's assignment to the scale set until it started on a runner, by GitHub's clock; a job without both times is left out, and so is one taken over after a restart |
| `forgehand_slot_failures_total` | failed attempts to run a job, by `reason`: `acquire_timeout`, `acquire`, `runner_start`, `runner_exit` or `listen_timeout` |

[examples/alerts.yml](../examples/alerts.yml) has three Prometheus alerts:

| Alert | Fires after 30 minutes in which |
|---|---|
| `ForgehandHostFull` | jobs wait, none starts, and the plugin now refuses to create VMs: the host has no room or no free PCI device |
| `ForgehandNotServing` | jobs wait and none starts for any other reason, a scale set cannot start, GitHub answers no polls, or the daemon is down |
| `GitlabRunnerNotServing` | the same for a gitlab-runner with a fleeting plugin; it cannot tell a full host from a broken one |

The two forgehand alerts share the recording rule `forgehand:not_serving`, so install all three rules together. When the cause changes during a wait, the alert changes with it and the 30 minutes do not start again. An `admit_command` that fails for any reason counts as a refusal, so if `ForgehandHostFull` fires on a host with room, read the cause in the log.

### The log while a host is full

forgehand logs one line when the plugin starts to refuse VMs for waiting jobs, one when the cause changes other than in its numbers, and one when a VM is created again, with the time waited:

```
jobs wait: the plugin refuses to create a VM: cause="admission refused for ..."
jobs still wait: the plugin refuses to create a VM for another reason: cause="admission refused for ..."
VM created after creates were refused: waited=12m30s
```

Meanwhile the autoscaler library's lines about each new try are left out. A failure for any other reason has [its own lines](#when-the-plugin-cannot-create-vms). A wait that ends because no job waits any more logs nothing.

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
