import asyncio
import unittest
from unittest.mock import patch
from shed import loadgen


class WindowTest(unittest.TestCase):
    def test_empty_window(self):
        with patch.object(loadgen, "one") as send:
            result = asyncio.run(loadgen.run("http://localhost", 1, 0.001, seed=1))
            send.assert_not_called()
        for key in ("offered_rps", "goodput_rps", "error_pct", "amplification"):
            self.assertEqual(result[key], 0)

    def test_invalid_load(self):
        for rate in (0, -1, float("inf"), float("nan")):
            with self.assertRaises(ValueError):
                asyncio.run(loadgen.run("http://localhost", rate, 1))
