---
sidebar_label: Monitor Machines and CI
description: "Set up a web page that shows what your test machines and GitHub Actions run, what waits, and why, and a queue that shares the machines."
---

# Monitor Machines and CI

This guide sets up the [Machines page](ui.md#machines) of the web UI: one page that shows what your Linux machines and GitHub Actions run, what waits and why, and the logs. It also sets up a queue, so that tests and benchmarks share the machines without disturbing each other.

You get:

- A wvlet server on one of the machines, which keeps 90 days of history
- The page at `http://localhost:9191/#/machines` on your Mac, through an ssh tunnel
- `wvlet job submit`, which runs a command on whichever machine has room

You need:

- **Linux machines** with Python 3.9 or later, `cron`, and `flock`, which you reach over ssh with a key and without a password prompt. No root access is needed. One of them, the *host*, also runs the server and needs JDK 25.
- **A Mac** with Python 3.12 or later and the [`gh` command](https://cli.github.com), signed in with `gh auth login`. It opens the tunnel and records GitHub Actions, so your GitHub login never goes to a machine.
- **JDK 25, Node.js 22 or later, and [pnpm](https://pnpm.io/installation)** on the Mac, to build the package.

:::warning
Commands from the queue run as the account that you connect with over ssh. Give the `submit` key of step 4 only to people who may use that account.
:::

## 1. Build the Package

The Machines page is newer than release 2026.12.1. Until the next release, build the package from the source:

```bash
git clone https://github.com/wvlet/wvlet.git
cd wvlet
./sbt cli/packArchiveTgz
ls wvlet-cli/target/wvlet-cli-*.tar.gz
```

Run the commands of the next steps in this folder too. The setup scripts are in `scripts/monitor`.

## 2. Describe Your Machines

Write a configuration outside the repository, since it holds your host names. This one has two machines. The server runs on `bench-1`.

```json title='~/.config/wvlet-monitor/config.json'
{
  "host": {
    "ssh": "user@bench-1.example.com",
    "folder": "wvlet-monitor-server",
    "port": 9191,
    "java_home": "/usr/lib/jvm/jdk-25"
  },
  "machines": [
    {
      "name": "bench-1",
      "ssh": "user@bench-1.example.com",
      "ssh_from_host": "",
      "disk": "/home",
      "locks": ["/home/user/bench.lock"],
      "tasks": { "cpus": 16, "memory": "48GB" }
    },
    {
      "name": "bench-2",
      "ssh": "user@bench-2.example.com",
      "ssh_from_host": "user@bench-2.example.com",
      "disk": "/home",
      "locks": ["/home/user/bench.lock"],
      "tasks": { "cpus": 16, "memory": "48GB" }
    }
  ],
  "github": { "repository": "myorg/myrepo" }
}
```

| Setting | Meaning |
|---------|---------|
| `host.folder` | A folder in the home folder of the host, for the server and its data |
| `host.port` | The port of the server on the host, and of the tunnel on your Mac |
| `ssh` | How your Mac reaches the machine |
| `ssh_from_host` | How the host reaches the machine. Leave it empty for the host itself |
| `disk` | A path on the disk whose free space is shown |
| `locks` | Lock files that people already use with `flock` to take turns. The page shows who holds them, and the queue respects the first one. Leave it out if you have none |
| `tasks` | The CPUs and memory that the queue may give out on this machine. Leave out what other programs need |
| `github` | The repository whose GitHub Actions are recorded. Without it, nothing is installed on your Mac, and you open the tunnel yourself: `ssh -N -L 9191:127.0.0.1:9191 user@bench-1.example.com` |

The host must reach the other machines without a password too. Check it from your Mac:

```bash
ssh user@bench-1.example.com ssh -o BatchMode=yes user@bench-2.example.com hostname
```

Without `tasks` on any machine, the page only shows the machines and there is no queue. The server then asks for no key, and everyone with an account on the host can use it as an admin. Do this only on a host that no one else can log in to.

## 3. Start Recording

```bash
scripts/monitor/install.py ~/.config/wvlet-monitor/config.json
```

It prints `installed` for each machine:

```bash
bench-1: installed
bench-2: installed
```

Each machine now records its load and tasks every 10 seconds, also while the server is down. The server reads what it missed when it is back.

## 4. Install the Server

```bash
scripts/monitor/server.py ~/.config/wvlet-monitor/config.json \
  --package wvlet-cli/target/wvlet-cli-<version>.tar.gz
```

This installs the server on the host, and the tunnel and the GitHub recorder on your Mac. All of them start again by themselves after a reboot. It also makes these keys in `~/.config/wvlet-monitor/keys/`:

| Key | What it allows |
|-----|----------------|
| `admin` | Everything. Use it for the page |
| `submit` | Running commands on the machines, and nothing else |
| `collector` | Recording. Only the installed programs use it |

Keep the keys out of repositories, chats, and command lines.

## 5. Open the Page

Wait about a minute, copy the admin key, and open [http://localhost:9191/#/machines](http://localhost:9191/#/machines). The page asks for the key once per browser tab.

```bash
pbcopy < ~/.config/wvlet-monitor/keys/admin
```

You see a track for each machine, and a row for each recent change in GitHub Actions. The runs of the last 14 days are filled in newest first.

## 6. Send a Command

The setup also installed a `wvlet` command that fits the server. Send a first command with it:

```bash
export WVLET_SERVER_TOKEN=$(cat ~/.config/wvlet-monitor/keys/submit)
alias wvq=~/.local/share/wvlet-monitor/cli/bin/wvlet

wvq job machines --server http://localhost:9191
wvq job submit --server http://localhost:9191 --name 'First task' --follow 'hostname; nproc'
```

`job machines` shows both machines as `connected`. The task appears on the page under its name, and its output in your terminal.

- **A test or a build** says what it needs: `--cpus 6 --memory 16GB`. It starts on the first machine that has this much free.
- **A benchmark** takes a machine for itself with `--exclusive`.
- **A command that needs one machine**, for example for its data, names it with `-m bench-1`.

[Commands on machines](remote-server.md#commands-on-machines) has the rules of the queue, and [`wvlet job`](cli-reference.md#wvlet-job) all options. To run several commands in order, write them as [stages of a flow](../syntax/flow.md#shell-commands-with-sh).

## Update or Remove

| To | Run |
|----|-----|
| Update the server | `server.py config.json --package <new package>` |
| Apply a changed configuration | `install.py config.json`, then `server.py config.json --scripts` |
| Stop the server, the tunnel, and the queue | `server.py config.json --remove` |
| Stop recording on the machines | `install.py config.json --remove` |

- Running commands go on during an update. `--remove` waits until they end.
- An update first copies the data to `backups/` in the folder of the host, and keeps the last two copies. An older server may not be able to read what a newer one wrote, so go back only together with its backup.
- `--remove` keeps the recorded data.

## Troubleshooting

| What you see | What to check |
|--------------|---------------|
| The page doesn't open | `~/.local/share/wvlet-monitor/tunnel.log` on your Mac, then `server.log` in the folder of the host |
| A machine is shown as not reachable | The ssh check of step 2, then `collector.log` in the folder of the host |
| A machine has gaps in its load | `~/wvlet-monitor/error.log` on that machine |
| GitHub Actions is old or empty | `gh auth status`, then `~/.local/share/wvlet-monitor/ci.log`. Nothing is recorded while your Mac sleeps, and the gap is filled in afterwards |
| A task waits with "no runner is connected" | `runner-<machine>.log` in the folder of the host |

The recorder uses the call limit of your GitHub login, 5,000 calls an hour, and leaves a part of it for your other tools.

The recorded data is in tables that you can query with Wvlet. [Monitoring machines and CI](https://github.com/wvlet/wvlet/blob/main/design/monitoring.md) describes them.
