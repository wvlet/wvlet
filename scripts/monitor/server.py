#!/usr/bin/env python3
"""Keeps a Wvlet server with the monitor's tables running on one Linux machine, and the CI collector on this Mac.

Usage: scripts/monitor/server.py <config.json> --package <wvlet-cli.tar.gz>   installs or updates both
       scripts/monitor/server.py <config.json> --scripts                      updates only the scripts and settings
       scripts/monitor/server.py <config.json> --remove                       stops both, and keeps the data

The machine is `host` in the configuration. It gets a folder in the home folder and two lines in the user's
crontab, which start the server and the collector of the machines within a minute after a boot or a crash. This
Mac gets two launchd agents: an ssh tunnel, which also opens the web UI at http://localhost:<port>, and the
collector of CI, since only this Mac has a login for GitHub. With `tasks` for a machine, the server also queues
commands for it, asks for a key, and a runner per machine runs beside it. See design/monitoring.md
"""
import argparse
import hashlib
import io
import json
import os
import plistlib
import secrets
import shlex
import shutil
import subprocess
import sys
import tarfile
import zipfile
from pathlib import Path

from collect import ssh
from install import archive, edit_crontab

SCRIPTS = Path(__file__).resolve().parent
RUNNER = SCRIPTS.parent / "runner/runner.py"
MARK = "# wvlet-server-for-monitor"
SERVER_FILES = "home/.wvlet/server"  # where the server looks for its settings, by fixed names
STATE = "work/.wvlet"  # the server's projects and jobs, in a folder that an update backs up
OLD_ITEMS = "home/.cache/wvlet/target/flow-runs/items.db"  # where builds before `server-state` kept the flows' items
SERVER_FILES_CLASS = "wvlet/lang/server/ServerFiles.class"  # reads them. Builds without it ignore the folder
OLD_BUILD = ("doesn't read the server's settings and keys, so it would start without keys. "
             "Nothing was changed. Pass --package with a newer build")
AGENTS = Path.home() / "Library/LaunchAgents"
LOCAL = Path.home() / ".local/share/wvlet-monitor"
LABEL = "org.xerial.wvlet-monitor"

# Benchmarks run on the same machine, so the server gets few threads and the lowest priority
SERVER = """#!/bin/bash
cd "$(dirname "$0")" && echo $$ > server.pid
root=$PWD; cd work
export WVLET_HOME=$root/home/.wvlet  # its server/ has the files of the server
exec nice -n 19 {java}/bin/java -Xmx{memory} -XX:ActiveProcessorCount=2 -XX:+ExitOnOutOfMemoryError \\
  --enable-native-access=ALL-UNNAMED -Dprog.home="$root/current" -Duser.home="$root/home" \\
  -cp "$root/current/lib/*" wvlet.lang.cli.WvletMain \\
  server start -w "$root/work"
"""
COLLECTOR = """#!/bin/bash
cd "$(dirname "$0")" && echo $$ > collector.pid
exec nice -n 10 python3 -u scripts/collect.py collect.json
"""
RUNNER_SCRIPT = """#!/bin/bash
cd "$(dirname "$0")" && echo $$ > {name}.pid && rm -f {name}.draining
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:$PATH  # cron's has only /usr/bin and /bin
exec python3 -u scripts/runner.py --server http://127.0.0.1:{port} --token-file keys/runner {options}
"""
# The runner's key is made on the host and never leaves it
RUNNER_KEY = """mkdir -p keys; [ -s keys/runner ] || head -c 32 /dev/urandom | base64 -w0 > keys/runner
sed -i "s/RUNNER_SHA256/$(sha256sum < keys/runner | cut -d' ' -f1)/" new/home/.wvlet/server/api-keys.json
"""
KEYS = ("admin", "submit", "collector")  # made on this Mac
# Resumed flow runs need the items of their earlier attempts
KEEP_ITEMS = f"""if [ -f {OLD_ITEMS} ] && [ ! -f {STATE}/jobs/items.db ]; then
  mkdir -p {STATE}/jobs
  for s in -wal -shm ""; do [ ! -f {OLD_ITEMS}$s ] || cp -p {OLD_ITEMS}$s {STATE}/jobs/items.db$s; done
fi
"""
# A process that holds its lock is the one that wrote the pid
STOP = """stop() { flock -n $1.lock true || kill $(cat $1.pid) || true; for i in $(seq 120); do flock -n $1.lock true && return; sleep 0.5; done
  echo "$1 doesn't stop" >&2; exit 1; }
"""
# A runner first waits for the commands it runs. cron starts the new one after that. A second signal would stop
# the commands, so each process gets one
DRAIN = """for f in runner-*.lock; do n=${f%.lock}
  [ ! -e $f ] || flock -n $f true || cmp -s $n.pid $n.draining || { cp $n.pid $n.draining; kill $(cat $n.pid) || true; }
done
"""


def queued(config):
    """The machines that take tasks"""
    return [m for m in config["machines"] if "tasks" in m]


def make_keys(folder):
    """The keys of this Mac by their names. Makes the missing ones"""
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    (folder / ".gitignore").write_text("*\n")  # the configuration can be in a checkout
    for name in KEYS:
        if not (folder / name).exists():
            with open(os.open(folder / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
                f.write(secrets.token_urlsafe(32))
    return {name: (folder / name).read_text().strip() for name in KEYS}


def queue_files(config, keys):
    """The server's machines, the hashes of the keys, what each key may do, and the runners"""
    machines = queued(config)
    hashes = {name: hashlib.sha256(key.encode()).hexdigest() for name, key in keys.items()}
    users = [{"sha256": hashes["admin"], "user": "admin", "admin": True},
             {"sha256": hashes["submit"], "user": "submit"},
             {"sha256": hashes["collector"], "user": "collector", "org": "monitor"},
             {"sha256": "RUNNER_SHA256", "user": "runner"}]
    collector = [("run_job", "org monitor"), ("usage", "catalog monitor"), ("usage", "schema monitor.main"),
                 ("read", "catalog monitor"), ("write", "catalog monitor")]
    grants = [{"privilege": p, "on": on, "to": "user collector"} for p, on in collector]
    for machine in machines:
        grants += [{"privilege": p, "on": f"machine {machine['name']}", "to": f"user {user}"}
                   for p, user in (("run_task", "submit"), ("serve", "runner"))]
    files = {"machines.jsonc": {"machines": {m["name"]: m["tasks"] for m in machines}},
             "api-keys.json": {"keys": users}, "access.json": {"grants": grants}}
    files = {f"{SERVER_FILES}/{name}": json.dumps(content, indent=2).encode() for name, content in files.items()}
    for machine in machines:
        options = ["--machine", machine["name"], "--folder", "~"]
        options += ["--lock", machine["locks"][0]] if machine.get("locks") else []
        options += ["--ssh", machine["ssh_from_host"]] if machine.get("ssh_from_host") else []
        name = f"runner-{machine['name']}"
        files[f"{name}.sh"] = RUNNER_SCRIPT.format(
            name=name, port=config["host"]["port"], options=shlex.join(options)).encode()
    return {**files, "scripts/runner.py": RUNNER.read_bytes(), "keys/collector": keys["collector"].encode()}


def host_files(config, keys=None):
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
        there.pop("tasks", None)
        machines.append({**there, "ssh": address} if address else there)
    settings = {k: v for k, v in config.items() if k not in ("host", "github")}
    settings.update(server=f"http://127.0.0.1:{host['port']}", machines=machines)
    if keys:
        settings["token_file"] = "keys/collector"
    server = {"host": "127.0.0.1", "port": host["port"], "profile": "monitor", "maxRunningQueries": 4,
              "projectsDir": f"{folder}/{STATE}/projects", "jobsDir": f"{folder}/{STATE}/jobs",
              "jobRetention": host.get("job_retention", "30d" if keys else "1d"),
              # Without a queue, everyone with an account on the host is an admin (see the README)
              **({"unrecordedUsers": ["collector"]} if keys else {"authentication": "none"})}
    java = host["java_home"]
    return {
        "server.sh": SERVER.format(java=shlex.quote(java), memory=host.get("memory", "1g")).encode(),
        f"{SERVER_FILES}/server.jsonc": json.dumps(server, indent=2).encode(),
        "collector.sh": COLLECTOR.encode(),
        "collect.json": json.dumps(settings, indent=2).encode(),
        "profiles.json": json.dumps(profile, indent=2).encode(),
        "schema.sql": (SCRIPTS / "schema.sql").read_bytes(),
        "scripts/collect.py": (SCRIPTS / "collect.py").read_bytes(),
        "scripts/sampler.py": (SCRIPTS / "sampler.py").read_bytes(),
        **(queue_files(config, keys) if keys else {}),
    }


def crontab_lines(folder, runners=()):
    start = [f"* * * * * cd {shlex.quote(folder)} && flock -n {name}.lock bash {name}.sh >> {name}.log 2>&1 {MARK}"
             for name in ("server", "collector", *runners)]
    # The server never deletes its log of queries. Without keys it gets a few hundred MB a day from the collectors
    logs = "home/.cache/wvlet/target/logs"
    return [*start, f"7 * * * * cd {shlex.quote(folder)} && find {logs} -name 'query-events-*' -mtime +{30 if runners else 2} -delete {MARK}"]


def reads_server_files(package):
    """Whether the server in a package (.tar.gz) reads its files"""
    with tarfile.open(package) as tar:
        return any(SERVER_FILES_CLASS in zipfile.ZipFile(io.BytesIO(tar.extractfile(file).read())).namelist()
                   for file in tar if file.isfile() and Path(file.name).match("lib/wvlet*.jar"))


def check_current(folder):
    """Shell that stops when the installed build doesn't read the server's files"""
    check = ("import pathlib, sys, zipfile; sys.exit(not any(sys.argv[2] in zipfile.ZipFile(jar).namelist() "
             "for jar in pathlib.Path(sys.argv[1]).glob('current/lib/wvlet*.jar')))")
    return f"""python3 -c {shlex.quote(check)} {shlex.quote(folder)} {SERVER_FILES_CLASS} || {{
  echo {shlex.quote(f"The build in {folder}/current {OLD_BUILD}")} >&2; exit 1; }}
"""


def install_script(folder, package, runners=()):
    """Shell that reads the files from stdin. The programs stop only after the new files are there, and cron starts them"""
    lines = "\n".join(crontab_lines(folder, runners))
    check = "" if package else check_current(folder)
    folder = shlex.quote(folder)
    unpack = ""
    if package:
        # A folder of its own, since the name can be that of the package that runs now
        unpack = f"""package={shlex.quote(package)}-$(date +%s); mkdir -p "packages/$package"
tar --warning=no-unknown-keyword -xzf new/package.tar.gz -C "packages/$package" --strip-components=1
rm new/package.tar.gz; test -d "packages/$package/lib"
"""
    # A newer server can upgrade its files, and older ones can't read them afterwards
    keep = """backup=backups/$(date +%Y%m%d-%H%M%S); mkdir -p $backup
for d in data work; do [ ! -d $d ] || cp -a $d $backup/; done; readlink current > $backup/package || true
echo "The data before the update: $PWD/$backup"
ls -d backups/* | head -n -2 | xargs -r rm -r
""" + KEEP_ITEMS if package else ""
    link = ('ln -sfn "packages/$package" current; '
            'find packages -mindepth 1 -maxdepth 1 ! -name "$package" -exec rm -r {} +') if package else ""
    return edit_crontab(MARK) + check + STOP + f"""mkdir -p {folder}; cd {folder}
rm -rf new; mkdir -p new work home/.wvlet; tar -xf - -C new
{unpack}trap 'crontab "$old"; rm -f "$old" "$new"' EXIT  # what ran before starts again if a step fails
crontab "$new"
stop collector; stop server
{DRAIN}{keep}{link}
sed "s|\\$HOME|$HOME|g" new/profiles.json > home/.wvlet/profiles.json; rm new/profiles.json
sed -i "s|\\$HOME|$HOME|g" new/{SERVER_FILES}/server.jsonc
{RUNNER_KEY if runners else ""}rm -rf {SERVER_FILES}; cp -r new/. .; rm -r new
for f in server collector; do [ ! -f $f.log ] || mv $f.log $f.log.old; done
printf '%s\\n' {shlex.quote(lines)} >> "$new"; crontab "$new"
trap 'rm -f "$old" "$new"' EXIT
"""


def remove_script(folder):
    return edit_crontab(MARK) + STOP + f"""crontab "$new"; cd {shlex.quote(folder)}
{DRAIN}for f in runner-*.lock; do [ ! -e $f ] || flock -n $f true || {{ echo "waiting for the commands of ${{f%.lock}}"; flock $f true; }}; done
stop collector; stop server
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


def install_agents(config, key_file=None):
    (LOCAL / "scripts").mkdir(mode=0o700, parents=True, exist_ok=True)
    for name in ("collect.py", "github.py", "sampler.py"):
        shutil.copy(SCRIPTS / name, LOCAL / "scripts" / name)
    settings = {"server": f"http://127.0.0.1:{config['host']['port']}", "github": config["github"],
                "keep_days": config.get("keep_days", 90), **({"token_file": str(key_file)} if key_file else {})}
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


def install_cli(package):
    """Commands for the queue need a `wvlet` as new as the server"""
    new = LOCAL / "cli.new"
    shutil.rmtree(new, ignore_errors=True)
    with tarfile.open(package) as tar:
        tar.extractall(new, filter="data")
    shutil.rmtree(LOCAL / "cli", ignore_errors=True)
    next(new.iterdir()).rename(LOCAL / "cli")
    new.rmdir()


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
    if args.package and not reads_server_files(args.package):
        sys.exit(f"The build in {args.package} {OLD_BUILD}")
    key_folder = Path(args.config).resolve().parent / "keys"
    runners = [f"runner-{m['name']}" for m in queued(config)]
    files, package = host_files(config, make_keys(key_folder) if runners else None), None
    if args.package:
        package = args.package.name.removesuffix(".tar.gz")
        files["package.tar.gz"] = args.package.read_bytes()
    done = subprocess.run(ssh(host, "bash", "-c", install_script(host["folder"], package, runners)), input=archive(files))
    if done.returncode != 0:
        sys.exit(done.returncode)  # the machine or ssh said why
    if "github" in config:
        install_agents(config, key_folder / "collector" if runners else None)
    if runners and args.package:
        install_cli(args.package)
    print(f"installed. The web UI is at http://localhost:{host['port']} within about a minute")
    if runners:
        print(f"It asks for a key once per browser tab. To copy it: pbcopy < {key_folder / 'admin'}")


if __name__ == "__main__":
    main()
