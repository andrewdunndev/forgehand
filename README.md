![hero](hero.svg)

# forgehand

[![pipeline](https://gitlab.com/dunn.dev/forgehand/badges/main/pipeline.svg)](https://gitlab.com/dunn.dev/forgehand/-/pipelines)
[![license](https://img.shields.io/badge/license-MIT-green)](LICENSE)
![built with GitLab](https://img.shields.io/badge/built_with-GitLab-FC6D26?logo=gitlab)

forgehand is a daemon that runs each GitHub Actions job on a virtual machine made for that job alone. It asks GitHub for jobs, starts GitHub's own runner on a fresh VM for each one, and deletes the VM when the job ends.

## How a job runs

![forgehand, a daemon on your host, asks GitHub for jobs over outbound connections only, creates a fresh VM for each job and deletes it when the job ends.](diagrams/how-a-job-runs.svg)

The runner connects out to GitHub too, so nothing has to reach your host from the internet.

A [fleeting](https://gitlab.com/gitlab-org/fleeting/fleeting) plugin is a small program that creates VMs on one kind of host or cloud. GitLab's runner uses the same plugins.

## Is it for you

It is, if you have a Linux host and want every job to start on a clean machine. Know these limits first:

- It serves repositories on github.com, not organizations or GitHub Enterprise Server. Each repository needs its own entry in the config, called a scale set.
- The VMs must run Linux.
- Do not connect a public repository whose fork pull requests can run without approval: they would run their code on your host's VMs. See [GitHub's guidance](https://docs.github.com/en/actions/reference/security/secure-use#hardening-for-self-hosted-runners).
- Before 1.0 a minor release may change the configuration. The release notes say how.

It has run real GitHub jobs on libvirt VMs, including restarts and upgrades in mid-job, UEFI Secure Boot, a virtual TPM and PCI passthrough. Other fleeting plugins should fit but are untested.

## What you need

- An x86-64 Linux host with systemd, KVM and [libvirt](https://libvirt.org) running, with libvirt's `default` network started. These steps are for Fedora: `sudo dnf install libvirt qemu-kvm guestfs-tools golang`, then restart the host, which starts libvirt and that network.
- A [GitHub App](https://docs.github.com/en/apps/creating-github-apps/registering-a-github-app/registering-a-github-app) with the repository permission **Administration: read and write** and the webhook off. Install it on the repository, then generate a private key and save it as `app.pem`.
- Two values from the App: its **client ID** (not the App ID), and the **installation ID**, the number at the end of the installation's settings URL.

## Install

Set `VERSION` to the newest tag on the [releases page](https://gitlab.com/dunn.dev/forgehand/-/releases). These steps are for x86-64; there is an arm64 binary too.

```bash
VERSION=v0.6.0
curl -fLO "https://gitlab.com/api/v4/projects/dunn.dev%2Fforgehand/packages/generic/forgehand/$VERSION/forgehand-linux-amd64"
sudo install -m 0755 forgehand-linux-amd64 /usr/local/bin/forgehand
```

You can [check its signature](docs/operations.md#verify-a-release) first. Then install the [libvirt plugin](https://gitlab.com/dunn.dev/fleeting-plugin-libvirt). The `chmod` lets the service user read it.

```bash
go install gitlab.com/gitlab-org/fleeting/fleeting-artifact/cmd/fleeting-artifact@latest
sudo FLEETING_PLUGIN_PATH=/usr/local/lib/fleeting/plugins "$(go env GOPATH)/bin/fleeting-artifact" install registry.gitlab.com/dunn.dev/fleeting-plugin-libvirt:0.6
sudo chmod -R go+rX /usr/local/lib/fleeting
```

## Quickstart

1. Build the disk image that every VM starts from: [the recipe](docs/configuration.md#build-a-guest-image) takes a few minutes and leaves `golden.qcow2` in a libvirt storage pool named `images`.

2. Fetch the example config and the systemd unit, in the shell where you set `VERSION`.

   ```bash
   curl -fLO "https://gitlab.com/dunn.dev/forgehand/-/raw/$VERSION/examples/forgehand.toml"
   curl -fLO "https://gitlab.com/dunn.dev/forgehand/-/raw/$VERSION/examples/forgehand.service"
   ```

3. Edit `forgehand.toml`. Set `url` to your repository, and `client_id` and `installation_id` to the App's. Leave `private_key_path`: step 4 puts the key there.

4. Create the service user and give it the files, with `app.pem` in the current directory. `fh` runs a command as that user.

   ```bash
   sudo useradd --system --create-home --home-dir /var/srv/forgehand --groups libvirt forgehand
   sudo loginctl enable-linger forgehand
   sudo systemctl start user@$(id -u forgehand).service
   fh() { sudo -u forgehand XDG_RUNTIME_DIR=/run/user/$(id -u forgehand) "$@"; }
   fh mkdir -p /var/srv/forgehand/.config/forgehand /var/srv/forgehand/.config/systemd/user
   sudo install -o forgehand -m 0600 forgehand.toml app.pem /var/srv/forgehand/.config/forgehand/
   sudo install -o forgehand -m 0644 forgehand.service /var/srv/forgehand/.config/systemd/user/
   ```

5. Check the setup, then start the service. `check` creates nothing and starts no VM. The last command returns once forgehand is connected to GitHub.

   ```bash
   fh FLEETING_PLUGIN_PATH=/usr/local/lib/fleeting/plugins /usr/local/bin/forgehand check -c /var/srv/forgehand/.config/forgehand/forgehand.toml
   fh systemctl --user daemon-reload
   fh systemctl --user enable --now forgehand
   ```

Keep it a user service, as here. On an SELinux host, libvirt refuses a system service.

## See it work

`check` ends with a line that starts with `ok:`. `fh systemctl --user status forgehand` reads `active (running)`, or `activating` while GitHub is out of reach. Add this workflow to the repository as `.github/workflows/hello.yml`, with the `labels` from your config under `runs-on`:

```yaml
on: workflow_dispatch
jobs:
  hello:
    runs-on: [self-hosted, example]
    steps:
      - run: uname -a
```

Start it from the repository's Actions tab and follow the log on the host. A VM is created, the job runs, and the log says `job completed`.

```bash
sudo journalctl -f _SYSTEMD_USER_UNIT=forgehand.service
```

## When it does not work

Read the log with the command above. The message usually names the next step.

| What you see | What to do |
|---|---|
| `check client_id, installation_id and the private key` | GitHub refused the App. Compare all three, and check that the App is installed on the repository. |
| `permission denied` on the libvirt socket | The service user joined the `libvirt` group after its session began: `sudo systemctl restart user@$(id -u forgehand).service`. |
| `labels are fixed at creation` | GitHub keeps a scale set's first labels. Give the scale set a [new name](docs/configuration.md#scale-set-names-and-labels). |
| The job stays queued and the log is silent | `runs-on` must name labels that the scale set has. |
| `connection preparation failed` | The VM got no address or its SSH port never opened. Check that the libvirt network is active and that `DHCPSERVER` is its address. |
| `ready up preparation failed` | SSH refused the login, or `instance_ready_command` failed. Compare `username` and the image with [what the image needs](docs/configuration.md#what-any-image-needs). |
| `the plugin refuses to create a VM` | The host has no room or no free PCI device, as `cause=` says. The jobs wait, and [a line says](docs/operations.md#the-log-while-a-host-is-full) when a VM is created again. |
| `no instance within instance_acquire_timeout` | The host is full, or the plugin cannot create VMs. Its errors are further up in the log. |
| `runner retired` | GitHub no longer accepts that runner version: [build a new image](docs/operations.md#update-the-guest-image). |
| `5 consecutive slots failed` | Jobs keep failing to start, so forgehand [stopped itself](docs/operations.md#failure-breaker). Fix the cause after `last:`. |

## Upgrade

Read the release notes, then repeat the download under [Install](#install) and step 2 of the [Quickstart](#quickstart) with the new `VERSION`. Install the unit together with the binary, and define `fh` again if this is a new shell.

```bash
sudo install -o forgehand -m 0644 forgehand.service /var/srv/forgehand/.config/systemd/user/
fh systemctl --user daemon-reload
fh systemctl --user restart --no-block forgehand
```

The old process finishes its running jobs before the new one starts. To upgrade [without waiting for them](docs/operations.md#upgrade-without-waiting-for-jobs), set up a fixed SSH key first. The plugin has its own releases: repeat its install command and the `chmod`, then restart. The runner in the guest image never updates itself, so [update the image](docs/operations.md#update-the-guest-image) regularly.

## Reference

- [docs/configuration.md](docs/configuration.md): every key, the guest image, the guest network, hardware
- [docs/operations.md](docs/operations.md): signals, restarts, failures, metrics, release signatures
- [SECURITY.md](SECURITY.md): reporting a vulnerability, and what is in scope

## Help and contributing

Questions, bugs and changes are welcome as issues or requests on either forge:

- GitLab (canonical): https://gitlab.com/dunn.dev/forgehand
- GitHub (mirror): https://github.com/andrewdunndev/forgehand

GitHub pull requests land through GitLab; the mirror then marks them merged. [CONTRIBUTING.md](CONTRIBUTING.md) has the development setup.

## License

[MIT](LICENSE).

Built by Andrew Dunn, 2026.
