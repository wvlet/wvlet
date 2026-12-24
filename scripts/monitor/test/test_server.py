"""Run with: python3 -m unittest discover scripts/monitor/test"""
import json
import subprocess
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import collect
import install
import server

CONFIG = json.loads((server.SCRIPTS / "config.example.json").read_text())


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
        self.assertIn("--host 127.0.0.1 --port 9191", files["server.sh"].decode())

    def test_shell_is_valid_and_replaces_only_its_lines(self):
        scripts = [server.install_script("a b", "wvlet 1"), server.install_script("a", None), server.remove_script("a"),
                   server.host_files(CONFIG)["server.sh"].decode(), server.COLLECTOR]
        for script in scripts:
            subprocess.run(["bash", "-n"], input=script.encode(), check=True)
        for line in server.crontab_lines("a"):
            self.assertTrue(line.endswith(server.MARK))
            self.assertFalse(line.endswith(install.MARK))
            self.assertNotIn("%", line)

    def test_this_mac_listens_on_loopback_only(self):
        tunnel = server.agents(CONFIG)["org.xerial.wvlet-monitor-tunnel"]["ProgramArguments"]
        self.assertIn("127.0.0.1:9191:127.0.0.1:9191", tunnel)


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
