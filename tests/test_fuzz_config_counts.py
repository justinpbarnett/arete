import tempfile
import unittest
from pathlib import Path

from arete import config


class ConfigCountTests(unittest.TestCase):
    def test_non_finite_and_mistyped_counts_are_value_errors(self):
        cases = (
            "max_parallel = inf\n",
            "max_parallel = nan\n",
            "max_parallel_checks = -inf\n",
            "max_parallel = 'many'\n",
            "max_parallel = [1]\n",
            "[dashboard]\nport = inf\n",
            "dashboard = '8796'\n",
            "miner = 'slow'\n",
        )
        for text in cases:
            with self.subTest(text=text), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "config.toml"
                path.write_text(text)
                with self.assertRaises(ValueError):
                    config.load(path, strict=True)
