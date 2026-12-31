#!/usr/bin/env python3
"""Fail if Maven Central lacks a uni version that a POM under REPO_DIR needs.

Usage: check-central-deps.py REPO_DIR
"""

import sys
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

CENTRAL = "https://repo1.maven.org/maven2"


def main(repo_dir: str):
    poms = sorted(Path(repo_dir).rglob("*.pom"))
    if not poms:
        sys.exit(f"No POM files under {repo_dir}")
    deps = {
        (dep.findtext("{*}artifactId"), dep.findtext("{*}version"))
        for pom in poms
        for dep in ET.parse(pom).iterfind("{*}dependencies/{*}dependency")
        if dep.findtext("{*}groupId") == "org.wvlet.uni" and dep.findtext("{*}scope") != "test"
    }
    missing = []
    for artifact, version in sorted(deps):
        url = f"{CENTRAL}/org/wvlet/uni/{artifact}/{version}/{artifact}-{version}.pom"
        request = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "wvlet-release"})
        try:
            urllib.request.urlopen(request, timeout=30).close()
            print(f"{artifact}:{version} is on Maven Central")
        except urllib.error.HTTPError as e:
            if e.code != 404:
                raise
            missing.append(f"{artifact}:{version}")
    if missing:
        sys.exit(f"Not on Maven Central: {', '.join(missing)}. Copy it there first with uni's Release workflow (central_version).")


if __name__ == "__main__":
    main(*sys.argv[1:])
