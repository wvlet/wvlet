#!/usr/bin/env python3
"""Keeps the sampler running on the machines of a configuration, without a collector or a server.

Usage: scripts/monitor/install.py <config.json> [--remove] [<machine>...]

Each machine gets a folder in the home folder (`folder` in the configuration) and one line in the user's
crontab, which starts the sampler within a minute after a boot or a crash. `collect.py --import` records the
samples later. --remove stops the sampler and deletes the line, and keeps the samples.
"""
import argparse
import io
import json
import shlex
import subprocess
import sys
import tarfile
import time
from pathlib import Path

from collect import SAMPLER, ssh

MARK = "# wvlet-monitor"


def crontab_line(folder):
    # The folder is relative to the home folder, where cron starts a command. In a crontab, % is special
    start = 'exec python3 sampler.py "$(cat config.json)" 2> error.log'
    return f"* * * * * cd {shlex.quote(folder)} && flock -n sampler.lock sh -c {shlex.quote(start)} {MARK}"


def edit_crontab(mark):
    """Shell that writes the crontab without the lines of a mark to $new"""
    # Stops when the table can't be read: writing it back would lose the other lines
    return f"""set -e; cd; umask 077
old=$(mktemp) new=$(mktemp); trap 'rm -f "$old" "$new"' EXIT
crontab -l > "$old" 2> "$new" || grep -q "no crontab for" "$new" || {{ cat "$new" >&2; exit 1; }}
grep -av {shlex.quote(mark + "$")} "$old" > "$new" || true
"""


def script(folder, line):
    """Replaces the monitor's line of the crontab, and leaves the others as they are"""
    folder, edit = shlex.quote(folder), edit_crontab(MARK)
    if line is None:
        return edit + f'crontab "$new"; rm -f {folder}/sampler.py'
    return edit + f'mkdir -p {folder}; tar -xf - -C {folder}; echo {shlex.quote(line)} >> "$new"; crontab "$new"'


def archive(files):
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w") as tar:
        for name, content in files.items():
            info = tarfile.TarInfo(name)
            info.size, info.mode, info.mtime = len(content), 0o600, time.time()
            tar.addfile(info, io.BytesIO(content))
    return out.getvalue()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("config")
    parser.add_argument("machines", nargs="*")
    parser.add_argument("--remove", action="store_true")
    args = parser.parse_args()
    config = json.loads(Path(args.config).read_text())
    unknown = set(args.machines) - {m["name"] for m in config["machines"]}
    if unknown:
        parser.error(f"not in the configuration: {', '.join(sorted(unknown))}")
    failed = False
    for machine in config["machines"]:
        if args.machines and machine["name"] not in args.machines:
            continue
        folder = machine.get("folder", "wvlet-monitor")
        settings = {k: v for k, v in machine.items() if k not in ("ssh", "folder")}
        settings.update(interval=config.get("interval", 10), spool="samples")
        content = None if args.remove else archive({"sampler.py": SAMPLER.read_bytes(),
                                                    "config.json": json.dumps(settings).encode()})
        command = script(folder, None if args.remove else crontab_line(folder))
        done = subprocess.run(ssh(machine, "bash", "-c", command), input=content, capture_output=True)
        error = done.stderr.decode(errors="replace").strip()
        print(f"{machine['name']}:", f"failed: {error}" if done.returncode else "removed" if args.remove else "installed")
        failed |= done.returncode != 0
    sys.exit(failed)


if __name__ == "__main__":
    main()
