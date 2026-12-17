import os
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path
from shutil import which


@unittest.skipUnless(which("bash") and which("jq"), "requires bash and jq")
class TestMonitor(unittest.TestCase):
    def test_state_only_committed_after_delivery(self):
        workflow = Path(".github/workflows/uptime.yml").read_text()
        check = textwrap.dedent(workflow.split("run: |", 1)[1].split("\n      - name:", 1)[0])
        # The health check fails. The fake Telegram endpoint can return ok:false even on HTTP 200.
        stub = """
sleep() { :; }
curl() {
    if [[ "$*" == *sendMessage* ]]; then echo "$RESULT"; else printf 'offline\\n503'; fi
}
"""
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory, "state.txt")
            path.write_text("up")
            for result, success in [('{"ok":false}', False), ('{"ok":true}', True)]:
                proc = subprocess.run(["bash", "-c", stub + check], cwd=directory,
                                      env=dict(os.environ, TG_TOKEN="test", TG_CHAT="test",
                                               URL="test", RESULT=result), capture_output=True)
                self.assertEqual(proc.returncode == 0, success)
                self.assertEqual(path.read_text().strip(), "down" if success else "up")
