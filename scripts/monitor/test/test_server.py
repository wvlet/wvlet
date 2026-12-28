"""Run with: python3 -m unittest discover scripts/monitor/test"""
import hashlib
import io
import json
import os
import stat
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import collect
import install
import server

CONFIG = json.loads((server.SCRIPTS / "config.example.json").read_text())
KEYS = {"admin": "key-a", "submit": "key-s", "collector": "key-c"}


class ServerTest(unittest.TestCase):
    def test_files_of_the_host(self):
        config = {**CONFIG, "machines": [{"name": "a", "ssh": "a.example", "ssh_from_host": ""},
                                         {"name": "b", "ssh": "b.example", "ssh_from_host": "b"}]}
        files = server.host_files(config)
        settings = json.loads(files["collect.json"])
        self.assertEqual(settings["machines"], [{"name": "a", "import": True}, {"name": "b", "import": True, "ssh": "b"}])
        self.assertEqual(settings["server"], "http://127.0.0.1:9191")
        # The host has no login for GitHub
        self.assertNotIn("github", settings)
        served = json.loads(files[f"{server.SERVER_FILES}/server.jsonc"])
        self.assertEqual((served["host"], served["port"], served["jobRetention"]), ("127.0.0.1", 9191, "30d"))
        # The server starts without users only when told to
        self.assertEqual(served["authentication"], "none")
        self.assertNotIn(f"{server.SERVER_FILES}/api-keys.json", files)

    def test_shell_is_valid_and_replaces_only_its_lines(self):
        files = server.host_files(CONFIG, KEYS)
        scripts = [server.install_script("a b", "wvlet 1", ["runner-bench1"]), server.install_script("a", None),
                   server.remove_script("a"), server.host_files(CONFIG)["server.sh"].decode(), server.COLLECTOR,
                   files["server.sh"].decode(), files["runner-bench1.sh"].decode()]
        for script in scripts:
            subprocess.run(["bash", "-n"], input=script.encode(), check=True)
        for line in server.crontab_lines("a", ["runner-bench1"]):
            self.assertTrue(line.endswith(server.MARK))
            self.assertFalse(line.endswith(install.MARK))
            self.assertNotIn("%", line)

    def test_projects_and_jobs_are_in_the_folder_that_an_update_backs_up(self):
        served = json.loads(server.host_files(CONFIG)[f"{server.SERVER_FILES}/server.jsonc"])
        folder = f"$HOME/{CONFIG['host']['folder']}"
        self.assertEqual((served["projectsDir"], served["jobsDir"]),
                         (f"{folder}/work/.wvlet/projects", f"{folder}/work/.wvlet/jobs"))
        script = server.install_script("a", "wvlet 1")
        self.assertIn("for d in data work; do", script)
        self.assertIn(f'sed -i "s|\\$HOME|$HOME|g" new/{server.SERVER_FILES}/server.jsonc', script)

    def test_an_update_keeps_the_items_of_flows_once(self):
        with tempfile.TemporaryDirectory() as name:
            old, new = Path(name) / server.OLD_ITEMS, Path(name) / server.STATE / "jobs/items.db"

            def keep():
                subprocess.run(["bash", "-euc", server.KEEP_ITEMS], cwd=name, check=True)

            keep()
            self.assertFalse(new.exists())
            old.parent.mkdir(parents=True)
            old.write_text("1")
            old.with_name("items.db-wal").write_text("2")
            keep()
            self.assertEqual((new.read_text(), new.with_name("items.db-wal").read_text()), ("1", "2"))
            self.assertFalse(new.with_name("items.db-shm").exists())
            new.write_text("3")
            keep()
            self.assertEqual(new.read_text(), "3")

    def test_queue_files_hold_hashes_and_each_key_has_only_its_grants(self):
        machines = [{"name": "a", "ssh": "a.example", "ssh_from_host": "", "tasks": {"cpus": 4, "memory": "8GB"}},
                    {"name": "b", "ssh": "b.example", "ssh_from_host": "b-in", "locks": ["/l 1", "/l2"], "tasks": {"cpus": 2, "memory": "4GB"}},
                    {"name": "c", "ssh": "c.example"}]
        files = server.host_files({**CONFIG, "machines": machines}, KEYS)
        for name, content in files.items():
            for key in KEYS.values():
                self.assertEqual(key.encode() in content, (name, key) == ("keys/collector", "key-c"), name)
        self.assertEqual(json.loads(files[f"{server.SERVER_FILES}/machines.jsonc"])["machines"], {"a": {"cpus": 4, "memory": "8GB"}, "b": {"cpus": 2, "memory": "4GB"}})
        self.assertNotIn("tasks", files["collect.json"].decode())
        self.assertEqual(json.loads(files["collect.json"])["token_file"], "keys/collector")
        users = {u["user"]: u for u in json.loads(files[f"{server.SERVER_FILES}/api-keys.json"])["keys"]}
        self.assertEqual(users["submit"]["sha256"], hashlib.sha256(b"key-s").hexdigest())
        self.assertEqual([name for name, u in users.items() if u.get("admin")], ["admin"])
        # Its statements every few seconds would fill the job history
        served = json.loads(files[f"{server.SERVER_FILES}/server.jsonc"])
        self.assertEqual(served["unrecordedUsers"], ["collector"])
        self.assertNotIn("authentication", served)
        grants = json.loads(files[f"{server.SERVER_FILES}/access.json"])["grants"]
        granted = {user: {(g["privilege"], g["on"]) for g in grants if g["to"] == f"user {user}"} for user in users}
        self.assertEqual(granted["submit"], {("run_task", "machine a"), ("run_task", "machine b")})
        self.assertEqual(granted["runner"], {("serve", "machine a"), ("serve", "machine b")})
        self.assertFalse(any(on.startswith("machine") for _, on in granted["collector"]))
        self.assertIn("--machine b --folder '~' --lock '/l 1' --ssh b-in", files["runner-b.sh"].decode())
        self.assertNotIn("--ssh", files["runner-a.sh"].decode())
        self.assertNotIn("runner-c.sh", files)

    def test_keys_are_kept_and_readable_by_their_owner_only(self):
        with tempfile.TemporaryDirectory() as folder:
            keys = server.make_keys(Path(folder) / "keys")
            self.assertEqual(server.make_keys(Path(folder) / "keys"), keys)
            self.assertEqual(len(set(keys.values())), 3)
            for name in keys:
                self.assertEqual(stat.S_IMODE((Path(folder) / "keys" / name).stat().st_mode), 0o600)

    def test_this_mac_listens_on_loopback_only(self):
        tunnel = server.agents(CONFIG)["org.xerial.wvlet-monitor-tunnel"]["ProgramArguments"]
        self.assertIn("127.0.0.1:9191:127.0.0.1:9191", tunnel)


def jar(*classes):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as file:
        for name in classes:
            file.writestr(name, "")
    return out.getvalue()


OLD_JAR, NEW_JAR = jar("wvlet/lang/server/WvletServer.class"), jar(server.SERVER_FILES_CLASS)


class OldBuildTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.home = Path(folder.name)

    def test_the_class_that_tells_a_new_build_is_in_the_source(self):
        source = server.SCRIPTS.parent.parent / "wvlet-server/src/main/scala" / server.SERVER_FILES_CLASS
        self.assertIn("object ServerFiles", source.with_suffix(".scala").read_text())

    def package(self, content):
        path = self.home / "wvlet-cli-1.tar.gz"
        with tarfile.open(path, "w:gz") as tar:
            for name, data in {"bin/wvlet": b"", "lib/other.jar": b"not read", "lib/wvlet-server_3-1.jar": content}.items():
                info = tarfile.TarInfo(f"wvlet-cli-1/{name}")
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
        return path

    def test_an_old_package_is_refused_before_anything_runs(self):
        self.assertTrue(server.reads_server_files(self.package(NEW_JAR)))
        config = self.home / "config.json"
        config.write_text(json.dumps(CONFIG))
        with mock.patch.object(sys, "argv", ["server.py", str(config), "--package", str(self.package(OLD_JAR))]), \
                mock.patch.object(server.subprocess, "run") as run, self.assertRaises(SystemExit) as stopped:
            server.main()
        self.assertIn("Pass --package with a newer build", str(stopped.exception))
        run.assert_not_called()
        self.assertFalse((self.home / "keys").exists())

    def test_an_old_installed_build_is_refused_before_the_host_changes(self):
        lib = self.home / "wvlet server/packages/1/lib"
        lib.mkdir(parents=True)
        (self.home / "wvlet server/current").symlink_to("packages/1")
        calls = self.home / "calls"
        for name in ("crontab", "flock", "kill", "tar"):
            command = self.home / "bin" / name
            command.parent.mkdir(exist_ok=True)
            command.write_text(f'#!/bin/bash\necho "{name} $*" >> "$HOME/calls"\n')
            command.chmod(0o755)
        env = {**os.environ, "HOME": str(self.home), "PATH": f"{self.home / 'bin'}:{os.environ['PATH']}"}

        def run(script):
            return subprocess.run(["bash", "-c", script], env=env, cwd=self.home, input=b"", capture_output=True)

        for content in (None, OLD_JAR):
            if content:
                (lib / "wvlet-server_3-1.jar").write_bytes(content)
            before = sorted(self.home.rglob("*"))
            done = run(server.install_script("wvlet server", None))
            self.assertEqual(done.returncode, 1)
            self.assertIn(b"Pass --package with a newer build", done.stderr)
            self.assertEqual(calls.read_text(), "crontab -l\n")  # only read
            calls.unlink()
            self.assertEqual(sorted(self.home.rglob("*")), before)
        (lib / "wvlet-server_3-1.jar").write_bytes(NEW_JAR)
        self.assertEqual(run(server.check_current("wvlet server")).returncode, 0)


class CatchUpTest(unittest.TestCase):
    def test_imports_before_sampling_and_waits_for_the_server(self):
        host = collect.Host({"name": "m1", "import": True}, 1, mock.Mock())
        with mock.patch.object(collect, "import_samples", side_effect=[OSError("refused"), (None, 0, 9), (None, 0, 1)]) as imported, \
                mock.patch.object(collect, "stopping", mock.Mock(is_set=lambda: False)):
            self.assertIsNone(host.catch_up())
            self.assertEqual(imported.call_count, 3)
            imported.side_effect = [("ssh: timed out", 255, 0), ("no such folder", 1, 0)]
            self.assertEqual(host.catch_up(), "ssh: timed out")
            self.assertIsNone(host.catch_up())
        host.config = {"name": "m1"}
        self.assertIsNone(host.catch_up())


if __name__ == "__main__":
    unittest.main()
