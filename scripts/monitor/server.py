#!/usr/bin/env python3
"""Keeps a Wvlet server with the monitor's tables running on one Linux machine, and the CI collector on this Mac.

Usage: scripts/monitor/server.py <config.json> --package <wvlet-cli.tar.gz>   installs or updates both
       scripts/monitor/server.py <config.json> --scripts                      updates only the scripts and settings
       scripts/monitor/server.py <config.json> --remove                       stops both, and keeps the data

The machine is `host` in the configuration. It gets a folder in the home folder and two lines in the user's
crontab, which start the server and the collector of the machines within a minute after a boot or a crash. This
Mac gets two launchd agents: an ssh tunnel, which also opens the web UI at http://localhost:<port>, and the
collector of CI, since only this Mac has a login for GitHub. See design/monitoring.md
"""
import argparse
import json
import os
import plistlib
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

from collect import ssh
from install import archive, edit_crontab

SCRIPTS = Path(__file__).resolve().parent
MARK = "# wvlet-server-for-monitor"
AGENTS = Path.home() / "Library/LaunchAgents"
LOCAL = Path.home() / ".local/share/wvlet-monitor"
LABEL = "org.xerial.wvlet-monitor"

# Benchmarks run on the same machine, so the server gets few threads and the lowest priority
SERVER = """#!/bin/bash
cd "$(dirname "$0")" && echo $$ > server.pid
root=$PWD; cd work
exec nice -n 19 {java}/bin/java -Xmx{memory} -XX:ActiveProcessorCount=2 -XX:+ExitOnOutOfMemoryError \\
  --enable-native-access=ALL-UNNAMED -Dprog.home="$root/current" -Duser.home="$root/home" \\
  -cp "$root/current/lib/*" wvlet.lang.cli.WvletMain \\
  server --host 127.0.0.1 --port {port} --profile monitor -w "$root/work" \\
  --max-running-queries 4 --job-retention {job_retention}
"""
COLLECTOR = """#!/bin/bash
cd "$(dirname "$0")" && echo $$ > collector.pid
exec nice -n 10 python3 -u scripts/collect.py collect.json
"""
# A process that holds its lock is the one that wrote the pid
STOP = """stop() { flock -n $1.lock true || kill $(cat $1.pid) || true; for i in $(seq 120); do flock -n $1.lock true && return; sleep 0.5; done
  echo "$1 doesn't stop" >&2; exit 1; }
"""


def host_files(config):
    host = config["host"]
    folder = f"$HOME/{host['folder']}"
    profile = {"profiles": [{"name": "monitor", "connectors": [
        {"name": "wvlet", "type": "wvlet", "default": True},
        {"name": "monitor", "type": "oltp", "properties": {"schema": f"{folder}/schema.sql", "path": f"{folder}/data"}}]}]}
    machines = []
    for machine in config["machines"]:
        there = {**machine, "import": True}
        # How the host reaches the machine, which can differ from how this Mac does
        address = there.pop("ssh_from_host", None)
        there.pop("ssh", None)
        machines.append({**there, "ssh": address} if address else there)
    settings = {k: v for k, v in config.items() if k not in ("host", "github")}
    settings.update(server=f"http://127.0.0.1:{host['port']}", machines=machines)
    java = host["java_home"]
    return {
        "server.sh": SERVER.format(java=shlex.quote(java), memory=host.get("memory", "1g"), port=host["port"],
                                    job_retention=host.get("job_retention", "1d")).encode(),
        "collector.sh": COLLECTOR.encode(),
        "collect.json": json.dumps(settings, indent=2).encode(),
        "profiles.json": json.dumps(profile, indent=2).encode(),
        "schema.sql": (SCRIPTS / "schema.sql").read_bytes(),
        "scripts/collect.py": (SCRIPTS / "collect.py").read_bytes(),
        "scripts/sampler.py": (SCRIPTS / "sampler.py").read_bytes(),
    }


def crontab_lines(folder):
    start = [f"* * * * * cd {shlex.quote(folder)} && flock -n {name}.lock bash {name}.sh >> {name}.log 2>&1 {MARK}"
             for name in ("server", "collector")]
    # The server never deletes its log of queries, which gets a few hundred MB a day from the collectors
    logs = "home/.cache/wvlet/target/logs"
    return [*start, f"7 * * * * cd {shlex.quote(folder)} && find {logs} -name 'query-events-*' -mtime +2 -delete {MARK}"]


def install_script(folder, package):
    """Shell that reads the files from stdin. The programs stop only after the new files are there, and cron starts them"""
    lines = "\n".join(crontab_lines(folder))
    folder = shlex.quote(folder)
    unpack = ""
    if package:
        # A folder of its own, since the name can be that of the package that runs now
        unpack = f"""package={shlex.quote(package)}-$(date +%s); mkdir -p "packages/$package"
tar --warning=no-unknown-keyword -xzf new/package.tar.gz -C "packages/$package" --strip-components=1
rm new/package.tar.gz; test -d "packages/$package/lib"
"""
    link = ('ln -sfn "packages/$package" current; '
            'find packages -mindepth 1 -maxdepth 1 ! -name "$package" -exec rm -r {} +') if package else "test -d current"
    return edit_crontab(MARK) + STOP + f"""mkdir -p {folder}; cd {folder}
rm -rf new; mkdir -p new work home/.wvlet; tar -xf - -C new
{unpack}trap 'crontab "$old"; rm -f "$old" "$new"' EXIT  # what ran before starts again if a step fails
crontab "$new"
stop collector; stop server
{link}
sed "s|\\$HOME|$HOME|g" new/profiles.json > home/.wvlet/profiles.json; rm new/profiles.json
cp -r new/. .; rm -r new
for f in server collector; do [ ! -f $f.log ] || mv $f.log $f.log.old; done
printf '%s\\n' {shlex.quote(lines)} >> "$new"; crontab "$new"
trap 'rm -f "$old" "$new"' EXIT
"""


def remove_script(folder):
    return edit_crontab(MARK) + STOP + f"""crontab "$new"; cd {shlex.quote(folder)}; stop collector; stop server
"""


def agents(config):
    """The launchd agents of this Mac, by their labels"""
    host, port = config["host"], config["host"]["port"]
    path = ":".join(dict.fromkeys([os.path.dirname(shutil.which("gh") or ""), "/usr/bin", "/bin", "/usr/sbin", "/sbin"]))
    tunnel = ["/usr/bin/ssh", "-N", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ExitOnForwardFailure=yes",
              "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=3",
              "-L", f"127.0.0.1:{port}:127.0.0.1:{port}", host["ssh"]]
    collector = [shutil.which("python3"), "-u", str(LOCAL / "scripts/collect.py"), str(LOCAL / "collect.json")]
    return {f"{LABEL}-{name}": {
        "Label": f"{LABEL}-{name}", "ProgramArguments": command, "RunAtLoad": True, "KeepAlive": True, "ThrottleInterval": 10,
        "EnvironmentVariables": {"PATH": path}, "ProcessType": "Background",
        "StandardOutPath": str(LOCAL / f"{name}.log"), "StandardErrorPath": str(LOCAL / f"{name}.log")}
        for name, command in (("tunnel", tunnel), ("ci", collector))}


def launchctl(*args):
    return subprocess.run(["launchctl", *args], capture_output=True, text=True)


def install_agents(config):
    (LOCAL / "scripts").mkdir(mode=0o700, parents=True, exist_ok=True)
    for name in ("collect.py", "github.py", "sampler.py"):
        shutil.copy(SCRIPTS / name, LOCAL / "scripts" / name)
    settings = {"server": f"http://127.0.0.1:{config['host']['port']}", "github": config["github"],
                "keep_days": config.get("keep_days", 90)}
    (LOCAL / "collect.json").write_text(json.dumps(settings, indent=2))
    for label, agent in agents(config).items():
        remove_agent(label)
        file = AGENTS / f"{label}.plist"
        file.write_bytes(plistlib.dumps(agent))
        # The last one may still be ending
        for _ in range(10):
            done = launchctl("bootstrap", f"gui/{os.getuid()}", str(file))
            if done.returncode == 0:
                break
            subprocess.run(["sleep", "1"])
        else:
            sys.exit(f"{label}: {done.stderr.strip()}")


def remove_agent(label):
    launchctl("bootout", f"gui/{os.getuid()}/{label}")
    (AGENTS / f"{label}.plist").unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("config")
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--package", type=Path, help="made by ./sbt cli/packArchiveTgz")
    action.add_argument("--scripts", action="store_true")
    action.add_argument("--remove", action="store_true")
    args = parser.parse_args()
    config = json.loads(Path(args.config).read_text())
    host = config["host"]
    if args.remove:
        for label in agents(config):
            remove_agent(label)
        subprocess.run(ssh(host, "bash", "-c", remove_script(host["folder"])), check=True)
        print(f"removed. The data is still in {host['folder']}")
        return
    files, package = host_files(config), None
    if args.package:
        package = args.package.name.removesuffix(".tar.gz")
        files["package.tar.gz"] = args.package.read_bytes()
    subprocess.run(ssh(host, "bash", "-c", install_script(host["folder"], package)), input=archive(files), check=True)
    if "github" in config:
        install_agents(config)
    print(f"installed. The web UI is at http://localhost:{host['port']} within about a minute")


if __name__ == "__main__":
    main()
