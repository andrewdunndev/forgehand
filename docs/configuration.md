# Configuration

forgehand reads one TOML file. [examples/forgehand.toml](../examples/forgehand.toml) is a complete one, and `forgehand check -c FILE` tests yours. Unknown keys are refused, so a typo fails at load. [README.md](../README.md) has the first setup.

A scale set is GitHub's name for a group of runners that share labels. Each `[[scalesets]]` entry makes one, for one repository.

## Keys

Durations are strings such as `"3m"`. In the tables below, `runner.dir` is the key `dir` in `[scalesets.runner]`, and so on.

### Whole daemon

| Key | Default | Meaning |
|---|---|---|
| `log_level` | `info` | `trace`, `debug`, `info`, `warn` or `error` |
| `listen_address` | none | address of the [metrics](operations.md#metrics), such as `127.0.0.1:9253`; unset serves none |
| `shutdown_timeout` | `30` | whole seconds, no string: how long a [stop](operations.md#signals) may take |

### Each scale set

| Key | Default | Meaning |
|---|---|---|
| `name` | required | see [Scale set names and labels](#scale-set-names-and-labels) |
| `url` | required | `https://github.com/<owner>/<repo>`, with no trailing slash or `.git` |
| `labels` | required | what a workflow puts under `runs-on` |
| `github_app.client_id` | required | the App's client ID, not its App ID |
| `github_app.installation_id` | required | the App's installation on the repository |
| `github_app.private_key_path` | required | path of the App's private key |
| `runner.dir` | required | where the guest image has actions/runner |
| `runner.listen_timeout` | `3m` | how long a started runner may take until it listens for a job |
| `runner.idle_timeout` | `5m` | how long a listening runner waits for a job before its VM is deleted |
| `autoscaler.plugin` | required | the fleeting plugin: the reference that fleeting-artifact installed, or a path |
| `autoscaler.max_instances` | required | the most VMs this scale set may hold at once |
| `autoscaler.plugin_config` | none | the plugin's own keys, passed on unchanged; see the [libvirt plugin](https://gitlab.com/dunn.dev/fleeting-plugin-libvirt) |
| `autoscaler.instance_ready_command` | none | command that must exit 0 in a new VM before it takes a job. `"true"` is enough to wait until SSH works; without it, a VM whose SSH is slow to start fails and is deleted |
| `autoscaler.instance_acquire_timeout` | `15m` | how long a job waits for a VM before the attempt is given up and repeated |

`max_instances` counts one scale set. The values add up across scale sets, and with any gitlab-runner on the same host. For a limit on the whole host, see `admit_command` and `memory_budget_mib` in the libvirt plugin. If other accounts share its `lock_file`, create that file with the right mode first, because the example unit makes new files private.

The plugin runs as the service user, so install only plugins that you trust. If you make a directory for its binary by hand on an SELinux host, run `sudo restorecon -RF` on it.

### How VMs are created and kept

`autoscaler.policy` keys go in one or more `[[scalesets.autoscaler.policy]]` tables. All of these keep the meaning they have in [GitLab Runner's autoscaler](https://docs.gitlab.com/runner/configuration/advanced-configuration/#the-runnersautoscaler-section), so most `[runners.autoscaler]` settings carry over. Few setups need more than `idle_count`.

| Key | Default | Meaning |
|---|---|---|
| `autoscaler.policy.idle_count` | `0` | VMs kept ready before any job asks |
| `autoscaler.policy.idle_time` | `0s` | how long a surplus idle VM is kept; 5m if there is no policy table |
| `autoscaler.policy.periods` | always | cron expressions for when this policy applies; the last policy that matches wins |
| `autoscaler.policy.timezone` | the host's | time zone of `periods` |
| `autoscaler.policy.scale_factor` | `0` | idle VMs to keep as a multiple of the VMs in use |
| `autoscaler.policy.scale_factor_limit` | none | the most idle VMs that `scale_factor` may ask for |
| `autoscaler.policy.preemptive_mode` | on with idle VMs, else off | give jobs only to VMs that are already idle |
| `autoscaler.scale_throttle.limit` | `100` | new VMs per second |
| `autoscaler.scale_throttle.burst` | `max_instances` | new VMs at once |
| `autoscaler.update_interval` | `1m` | how often the plugin is asked for its VMs |
| `autoscaler.update_interval_when_expecting` | `2s` | the same, while a change is due |
| `autoscaler.failure_threshold` | `3` | failed health checks in a row before an idle VM is replaced |
| `autoscaler.deletion_retry_interval` | `1m` | wait before a deletion is tried again |
| `autoscaler.shutdown_deletion_interval` | `10s` | wait between deletion checks at shutdown |
| `autoscaler.shutdown_deletion_retries` | `3` | deletion checks at shutdown |

### How forgehand reaches a VM

| Key | Default | Meaning |
|---|---|---|
| `autoscaler.connector_config.username` | the plugin's | the account in the guest that runs the jobs; the libvirt plugin takes `root` |
| `autoscaler.connector_config.timeout` | `10m` | how long to keep trying to connect |
| `autoscaler.connector_config.use_static_credentials` | `false` | see [A fixed SSH key](#a-fixed-ssh-key) |
| `autoscaler.connector_config.key_path` | none | the private key for it |
| `autoscaler.connector_config.protocol` | the plugin's | `ssh` |
| `autoscaler.connector_config.protocol_port` | `22` | the guest's SSH port |
| `autoscaler.connector_config.keepalive` | off | interval of SSH keepalives |
| `autoscaler.connector_config.use_external_addr` | `false` | connect to the VM's public address, for cloud plugins |
| `autoscaler.connector_config.os` | the plugin's | the guest's system |
| `autoscaler.connector_config.arch` | the plugin's | the guest's processor |

### Refused keys

- `capacity_per_instance` and `max_use_count`: each VM runs one job.
- `delete_instances_on_shutdown`: forgehand always deletes its VMs when it stops, except in a [handoff](operations.md#upgrade-without-waiting-for-jobs).
- `password`: secrets are read from key files only.

## Scale set names and labels

A name is one path segment: not `.` or `..`, with no `/`, `\` or control characters. It must be unique in the file.

GitHub fixes the labels when forgehand creates the scale set, at the first run. To change `labels`, change `name` too; `check` and `run` fail until you do. forgehand never deletes a scale set, so the old one stays on GitHub.

## Build a guest image

Every VM starts from a copy of one disk image. This recipe makes one from an unmodified Fedora Cloud image, with GitHub's newest runner in it. Run it on the host, in an empty directory, as your own user.

```bash
RUNNER=$(curl -fsSL https://api.github.com/repos/actions/runner/releases/latest | sed -n 's/.*"tag_name": "v\([^"]*\)".*/\1/p')
curl -fL -o golden.qcow2 https://download.fedoraproject.org/pub/fedora/linux/releases/45/Cloud/x86_64/images/Fedora-Cloud-Base-Generic-45-1.4.x86_64.qcow2
echo "50bdc5e70f6a24f540932d15411c1c6ae9fcfa40fb990d876d83c5cc823b2ad0  golden.qcow2" | sha256sum -c
curl -fL -o runner.tar.gz "https://github.com/actions/runner/releases/download/v$RUNNER/actions-runner-linux-x64-$RUNNER.tar.gz"
```

The plugin gives each VM a new SSH key at boot. These two files let the account `runner` accept it.

```bash
cat > runner-ssh.conf <<'END'
d  /home/runner/.ssh                 0700 runner runner
f^ /home/runner/.ssh/authorized_keys 0600 runner runner - ssh.authorized_keys.runner
END
cat > runner-key.conf <<'END'
[Service]
ImportCredential=ssh.authorized_keys.runner
END
```

Now put it together. Add the packages your jobs need to `--install`, and change `20G` if they need more disk.

```bash
qemu-img resize golden.qcow2 20G
virt-customize -a golden.qcow2 \
  --run-command 'growpart /dev/sda 3 && btrfs filesystem resize max /' \
  --install git,libicu,openssl3-libs \
  --run-command 'useradd --create-home runner' \
  --mkdir /etc/systemd/system/systemd-tmpfiles-setup.service.d \
  --copy-in runner-key.conf:/etc/systemd/system/systemd-tmpfiles-setup.service.d \
  --copy-in runner-ssh.conf:/etc/tmpfiles.d \
  --copy-in runner.tar.gz:/opt \
  --run-command 'mkdir /opt/actions-runner && tar -xzf /opt/runner.tar.gz -C /opt/actions-runner && rm /opt/runner.tar.gz' \
  --run-command 'chown -R runner:runner /opt/actions-runner'
```

Last, copy it into a libvirt storage pool named `images`. If libvirt already has a pool for that directory, skip the first three commands and use that pool's name here and in `pool_name`.

```bash
sudo virsh pool-define-as images dir --target /var/lib/libvirt/images
sudo virsh pool-start images
sudo virsh pool-autostart images
sudo install -m 0644 golden.qcow2 /var/lib/libvirt/images/
sudo virsh pool-refresh images
```

The account `runner` has no `sudo` in this image. Jobs that call it need a rule in `/etc/sudoers.d`.

### What any image needs

- [actions/runner](https://github.com/actions/runner) unpacked at `runner.dir`, writable by the account in `username`. forgehand switches its self-update off, so [keep it current](operations.md#update-the-guest-image).
- The libraries of the runner's .NET, `libssl.so.3` among them. On Fedora 45 and later that is `openssl3-libs`, not `openssl-libs`.
- `sh`, `setsid`, and the usual `sleep`, `head` and `tail` of coreutils or busybox.
- An SSH server that lets `username` in, with the plugin's key or a fixed one.
- For jobs with `container:`, a Docker-compatible command that the account can use, such as `podman-docker` with a rootful podman socket. If the guest runs SELinux, label the runner's work directory `container_file_t`.

## Guest network

forgehand cannot check a VM's SSH host key, so the network must stop one VM from taking another's address. Otherwise a job could receive the session meant for another VM. Keeping VMs apart with port isolation is not enough. With the libvirt plugin, set a filter:

```toml
[scalesets.autoscaler.plugin_config]
network_name = "default"
nwfilter = "clean-traffic"

[scalesets.autoscaler.plugin_config.nwfilter_parameters]
CTRL_IP_LEARNING = "dhcp"
DHCPSERVER = "192.168.122.1"
```

The first two keys go into the `plugin_config` table you already have. `DHCPSERVER` is the `<ip address>` that `sudo virsh net-dumpxml default` prints; the one here is libvirt's usual one. Leave out neither parameter: without `CTRL_IP_LEARNING = "dhcp"` the filter trusts the first address a VM sends from, which can be another VM's.

The filter does not cover a network card passed through with `pci_devices`.

## A fixed SSH key

By default the plugin makes a new SSH key each time forgehand starts. After a restart the old VMs are out of reach, so they are deleted and their jobs are lost.

With a fixed key, running jobs survive a restart. Set both keys in `[scalesets.autoscaler.connector_config]`, and keep `username` set:

```toml
use_static_credentials = true
key_path = "/var/srv/forgehand/.config/forgehand/guest-ssh"
```

The key file belongs to the service user with mode 0600. The image must already trust the matching public key for `username`, because the plugin no longer adds one. To add it to the image from [the recipe](#build-a-guest-image), run this before you copy the image into the pool, with the public key in `guest-ssh.pub`:

```bash
virt-customize -a golden.qcow2 --ssh-inject runner:file:guest-ssh.pub
```

You can also boot one VM from a copy of the image and pass the public key as the systemd credential `ssh.authorized_keys.runner`, as the plugin does with its own key. The image keeps the key. Then shut the VM down and clean the copy, or all VMs made from it share its machine ID and SSH host keys:

```bash
virt-sysprep -a copy.qcow2 --operations machine-id,ssh-hostkeys
```

The risk: whoever has that key can log in to every VM made from the image. [Operations](operations.md#restart) says what is kept on disk.

## Hardware

To offer VMs with a virtual TPM or a passed-through PCI device, add a scale set for each kind, with its own labels. The end of [examples/forgehand.toml](../examples/forgehand.toml) has one of each to uncomment. Their plugin keys are `tpm` and `pci_devices`.

- Give each scale set its own `name_prefix`. forgehand refuses one that is used twice, but cannot see a gitlab-runner on the same libvirt, which needs a different one too.
- With `pci_devices`, set `max_instances` no higher than the number of addresses listed, and list no address in two scale sets.
- A scale set whose device is not ready does not start, while [the others serve](operations.md#restart). A device that is back on its normal driver after a reboot is enough for that. If that happens while the scale set runs, forgehand [goes on trying to create VMs](operations.md#when-the-plugin-cannot-create-vms). The plugin's docs say [what the server needs](https://gitlab.com/dunn.dev/fleeting-plugin-libvirt/-/blob/main/docs/configuration.md#pci-devices).
- A passed-through device may keep state from one job to the next. Serve trusted repositories only.
