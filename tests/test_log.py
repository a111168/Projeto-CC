import tempfile
import unittest
from pathlib import Path

from src.log import registar_publicacao


class RegisterPublicationTests(unittest.TestCase):
    def test_writes_the_contract_four_field_record(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            log_path = Path(temp_dir) / "publications.log"

            registar_publicacao(
                str(log_path),
                "pub1",
                "north/station7/temperature",
                42,
            )

            fields = log_path.read_text(encoding="utf-8").strip().split()
            self.assertEqual(len(fields), 4)
            self.assertTrue(fields[0].isdigit())
            self.assertEqual(fields[1:], ["pub1", "north/station7/temperature", "42"])


if __name__ == "__main__":
    unittest.main()
