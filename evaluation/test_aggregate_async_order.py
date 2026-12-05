import json
import tempfile
import unittest
from pathlib import Path

import aggregate_latency as agg


def write_run(run_dir: Path, meta: dict, server_lines: list[dict]) -> None:
    """A minimal run folder: just what load_run reads."""
    (run_dir / "meta.json").write_text(json.dumps({"requests": len(server_lines), "policy": "ml", **meta}))
    (run_dir / "service.jsonl").write_text("".join(json.dumps(r) + "\n" for r in server_lines))
    (run_dir / "run_x").mkdir()
    (run_dir / "run_x" / "results.jsonl").write_text("")
    (run_dir / "generator.log").write_text("Failures:         0\n")


# Written out of request order, as a background decision does: the log line
# of request "b" (timestamp 1010) comes after the one of request "c" (1020).
OUT_OF_ORDER = [
    {"key": "a", "timestamp": 1000},
    {"key": "c", "timestamp": 1020},
    {"key": "b", "timestamp": 1010},
]


class AsyncOrderTests(unittest.TestCase):
    def load(self, meta: dict) -> list[str]:
        with tempfile.TemporaryDirectory() as tmp:
            write_run(Path(tmp), meta, OUT_OF_ORDER)
            return [r["key"] for r in agg.load_run(Path(tmp))["server"]]

    def test_async_run_is_put_in_request_order(self):
        self.assertEqual(self.load({"ml_async_queue": 256}), ["a", "b", "c"])

    def test_run_without_background_decisions_keeps_file_order(self):
        self.assertEqual(self.load({"ml_async_queue": 0}), ["a", "c", "b"])
        self.assertEqual(self.load({}), ["a", "c", "b"])

    def test_equal_timestamps_keep_their_file_order(self):
        lines = [{"key": "x", "timestamp": 5}, {"key": "y", "timestamp": 5}, {"key": "w", "timestamp": 4}]
        with tempfile.TemporaryDirectory() as tmp:
            write_run(Path(tmp), {"ml_async_queue": 8}, lines)
            keys = [r["key"] for r in agg.load_run(Path(tmp))["server"]]
        self.assertEqual(keys, ["w", "x", "y"])


if __name__ == "__main__":
    unittest.main()
