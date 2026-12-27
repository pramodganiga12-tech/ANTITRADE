from contextlib import redirect_stdout, redirect_stderr
import io
import json
from pathlib import Path
import tempfile
import unittest

from apex_intel.__main__ import main
from apex_intel.storage import EventStore


class CLITests(unittest.TestCase):
    def test_config_creation_does_not_overwrite_user_settings(self):
        with tempfile.TemporaryDirectory() as d,redirect_stdout(io.StringIO()),redirect_stderr(io.StringIO()):
            path = Path(d)/"config.json"
            self.assertEqual(main(["init-config","--output",str(path)]),0)
            original = path.read_bytes()
            self.assertEqual(main(["init-config","--output",str(path)]),2)
            self.assertEqual(path.read_bytes(),original)

    def test_status_never_creates_an_accidental_empty_database(self):
        with tempfile.TemporaryDirectory() as d,redirect_stderr(io.StringIO()):
            path=Path(d)/"missing.sqlite3"
            self.assertEqual(main(["database-status","--database",str(path)]),2)
            self.assertFalse(path.exists())

    def test_empty_database_cannot_start_reconstruction(self):
        with tempfile.TemporaryDirectory() as d,redirect_stdout(io.StringIO()),redirect_stderr(io.StringIO()):
            path=Path(d)/"data.sqlite3"
            with EventStore(path): pass
            self.assertEqual(main(["research-quality","--database",str(path)]),2)
            self.assertEqual(main(["reconstruct","--database",str(path)]),2)

    def test_doctor_performs_no_network_operation(self):
        stream=io.StringIO()
        with redirect_stdout(stream): self.assertEqual(main(["doctor"]),0)
        result=json.loads(stream.getvalue())
        self.assertFalse(result["network_checked"])
        self.assertFalse(result["paid_services_required"])


if __name__=="__main__": unittest.main()
