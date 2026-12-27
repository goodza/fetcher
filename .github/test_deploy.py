"""Exercise the actual remote deploy script with disposable files and stub services."""
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest

workflow = Path(__file__).with_name("workflows").joinpath("deploy.yml").read_text()
script = textwrap.dedent(workflow.split("<<'REMOTE'\n", 1)[1].split("\n          REMOTE", 1)[0])
stubs = """
pm2() {
    echo "$1" >> "$1.log"
    case "$1" in
        describe) echo status ;;
        pid) echo 123 ;;
    esac
}
docker() { :; }
sleep() { :; }
curl() {
    echo logout >> logout.log
    echo "$RESPONSE"
}
"""
local = "TELOXIDE_API_URL=http://127.0.0.1:8081\n"


class DeploymentTests(unittest.TestCase):
    def deploy(self, config, success=True, response='{"ok":true}'):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        (root / ".env").write_text(config)
        (root / "compose.yaml").touch()
        (root / "fetcher").write_text("old")
        (root / "new").write_text("new")
        result = subprocess.run(
            ["bash", "-s", "--", root, "fetcher", root / "new", "2"],
            input=stubs + script, text=True, capture_output=True, cwd=root,
            env={"PATH": "/usr/bin:/bin", "RESPONSE": response}, timeout=5,
        )
        self.assertEqual(result.returncode == 0, success, result.stderr)
        self.assertEqual((root / "fetcher").read_text(), "new" if success else "old")
        return root

    def test_missing_token_does_not_stop_pm2(self):
        root = self.deploy(local, success=False)
        self.assertFalse((root / "stop.log").exists())

    def test_cloud_skips_logout(self):
        root = self.deploy("TG_TOKEN=dummy\n")
        self.assertFalse((root / "logout.log").exists())
        self.assertFalse((root / ".telegram-local-api-migrated").exists())

    def test_failed_logout_restarts_old_binary(self):
        root = self.deploy(local + "TG_TOKEN=dummy\n", False, '{"ok":false}')
        self.assertTrue((root / "stop.log").exists())
        self.assertTrue((root / "restart.log").exists())
        self.assertFalse((root / ".telegram-local-api-migrated").exists())

    def test_local_migration(self):
        root = self.deploy(local + "TG_TOKEN=dummy\n")
        self.assertTrue((root / "logout.log").exists())
        self.assertTrue((root / ".telegram-local-api-migrated").exists())
        self.assertEqual((root / "restart.log").read_text(), "restart\n")


if __name__ == "__main__":
    unittest.main()
