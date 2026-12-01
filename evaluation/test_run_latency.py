"""Tests for run_latency.py with fake processes: a fake Go service that
listens on a port, flushes a log on SIGINT and exits 0, a fake ML service,
and a fake generator that writes results.jsonl. No real service, MongoDB or
model is involved, so what is checked here is the orchestration: DONE
markers, resume, discarding of unfinished runs, cleanup after failures and
after Ctrl+C, and the guard against a changed binary on resume."""

import io
import json
import os
import signal
import socket
import sys
import tempfile
import textwrap
import threading
import unittest
from pathlib import Path

import aggregate_latency as agg
import run_latency as rl

FAKE_GO = textwrap.dedent('''
    import json, os, signal, socket, sys
    port = int(os.environ["CACHEPILOT_SERVER_PORT"])
    path = os.environ["CACHEPILOT_LOGGING_PATH"]
    policy = os.environ["CACHEPILOT_CACHE_POLICY"]
    n = int(os.environ.get("FAKE_N", "60"))
    if os.environ.get("FAKE_GO_CRASH"):
        sys.exit(3)
    srv = socket.socket()
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", port))
    srv.listen(8)
    def stop(*_):
        with open(path, "w") as f:
            for i in range(n):
                hit = i % 2 == 0
                src = "cache-hit" if hit else ("lightgbm-abcd1234" if policy == "ml" else policy)
                f.write(json.dumps({"timestamp": i, "key": "k%d" % (i % 5), "cache_status": "hit" if hit else "miss",
                                    "latency_ms": 0.1 if hit else 1.0, "source": src,
                                    "fetch_ms": 0.0 if hit else 0.9, "decision_ms": 0.0}) + "\\n")
        sys.exit(1 if os.environ.get("FAKE_GO_BAD_EXIT") else 0)
    signal.signal(signal.SIGINT, stop)
    signal.pause()
''')

FAKE_ML = textwrap.dedent('''
    import signal, socket, sys
    srv = socket.socket()
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", int(sys.argv[1])))
    srv.listen(8)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    signal.pause()
''')

FAKE_GEN = textwrap.dedent('''
    import argparse, json, os, sys, time
    mode = sys.argv[1]
    p = argparse.ArgumentParser()
    p.add_argument("--total-requests", type=int)
    p.add_argument("--output-root")
    a, _ = p.parse_known_args(sys.argv[2:])
    if os.environ.get("FAKE_PID_FILE"):
        open(os.environ["FAKE_PID_FILE"], "w").write(str(os.getpid()))
    if mode == "sleep":
        time.sleep(300)
    out = os.path.join(a.output_root, "run_2026-01-01_000000_normal")
    os.makedirs(out)
    with open(os.path.join(out, "results.jsonl"), "w") as f:
        for i in range(a.total_requests):
            f.write(json.dumps({"timestamp": 1000000 + 10 * i, "key": "k%d" % (i % 5), "latency_ms": 5.0,
                                "index": i}) + "\\n")
    print("Failures:         %d" % (1 if mode == "fail" else 0))
    sys.exit(1 if mode == "fail" else 0)
''')


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


class Fakes(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.tmp = Path(self._tmp.name)
        for name, text in (("fake_go.py", FAKE_GO), ("fake_ml.py", FAKE_ML), ("fake_gen.py", FAKE_GEN)):
            (self.tmp / name).write_text(text, encoding="utf-8")
        self.go_port, self.ml_port = free_port(), free_port()
        self.settings = rl.Settings(campaign=self.tmp / "campaign", requests=60, rps=100.0,
                                    go_port=self.go_port, ml_port=self.ml_port)
        self.messages: list[str] = []

    def tools(self, gen_mode: str = "ok", **env) -> rl.Tools:
        py = sys.executable
        return rl.Tools(go_argv=[py, str(self.tmp / "fake_go.py")], go_cwd=self.tmp,
                        ml_argv=[py, str(self.tmp / "fake_ml.py"), str(self.ml_port)], ml_cwd=self.tmp,
                        gen_argv=[py, str(self.tmp / "fake_gen.py"), gen_mode], gen_cwd=self.tmp,
                        extra_env={k: str(v) for k, v in env.items()})

    def schedule(self, policies=("lru",), seeds=(1001,)):
        return rl.build_schedule(seeds, ["stationary"], policies, order_seed=7)

    def run_campaign(self, tools, schedule, extra=None):
        return rl.run_campaign(self.settings, tools, schedule, extra or {}, out=self.messages.append)

    def assert_ports_free(self):
        self.assertFalse(rl.port_in_use(self.go_port))
        self.assertFalse(rl.port_in_use(self.ml_port))


class TestSchedule(unittest.TestCase):
    def test_order_is_deterministic_and_complete(self):
        a = rl.build_schedule([1001, 1002], ["stationary", "burst"], rl.POLICIES, 7)
        b = rl.build_schedule([1001, 1002], ["stationary", "burst"], rl.POLICIES, 7)
        self.assertEqual(a, b)
        self.assertEqual(len(a), 20)
        self.assertEqual([r.index for r in a], list(range(20)))
        for start in range(0, 20, 5):
            self.assertEqual(sorted(r.policy for r in a[start:start + 5]), sorted(rl.POLICIES))

    def test_order_seed_changes_order(self):
        orders = {tuple(r.policy for r in rl.build_schedule([1001], ["stationary"], rl.POLICIES, s))
                  for s in range(1, 8)}
        self.assertGreater(len(orders), 1)


class TestRuns(Fakes):
    def test_successful_runs_write_done_meta_and_logs(self):
        counts = self.run_campaign(self.tools(), self.schedule(("lru", "ml")))
        self.assertEqual(counts, {"done": 2, "skipped": 0, "failed": 0})
        for name in ("1001_stationary_lru", "1001_stationary_ml"):
            d = self.settings.campaign / name
            self.assertTrue((d / "DONE").exists())
            meta = json.loads((d / "meta.json").read_text())
            self.assertTrue(meta["go_clean_exit"])
            self.assertEqual(meta["generator_exit_code"], 0)
            self.assertIn("state_before", meta)
            self.assertEqual(len((d / "service.jsonl").read_text().splitlines()), 60)
            self.assertEqual(len(list(d.glob("run_*/results.jsonl"))), 1)
        ml_meta = json.loads((self.settings.campaign / "1001_stationary_ml" / "meta.json").read_text())
        lru_meta = json.loads((self.settings.campaign / "1001_stationary_lru" / "meta.json").read_text())
        self.assertTrue(ml_meta["ml_started"])
        self.assertFalse(lru_meta["ml_started"])
        self.assert_ports_free()

    def test_resume_skips_finished_runs(self):
        sched = self.schedule(("lru", "lfu"))
        self.run_campaign(self.tools(), sched)
        counts = self.run_campaign(self.tools(), sched)
        self.assertEqual(counts, {"done": 0, "skipped": 2, "failed": 0})

    def test_unfinished_run_is_discarded_and_redone(self):
        sched = self.schedule(("lru",))
        self.run_campaign(self.tools(), sched)
        run_dir = self.settings.campaign / "1001_stationary_lru"
        (run_dir / "DONE").unlink()
        (run_dir / "leftover.txt").write_text("x")
        counts = self.run_campaign(self.tools(), sched)
        self.assertEqual(counts["done"], 1)
        self.assertTrue((run_dir / "DONE").exists())
        self.assertFalse((run_dir / "leftover.txt").exists())
        discarded = list((self.settings.campaign / "_discarded").iterdir())
        self.assertEqual(len(discarded), 1)
        self.assertTrue((discarded[0] / "leftover.txt").exists())

    def test_generator_failure_is_not_done_and_cleans_up(self):
        counts = self.run_campaign(self.tools("fail"), self.schedule(("ml",)))
        self.assertEqual(counts["failed"], 1)
        d = self.settings.campaign / "1001_stationary_ml"
        self.assertFalse((d / "DONE").exists())
        self.assertIn("exited with code 1", json.loads((d / "meta.json").read_text())["error"])
        self.assert_ports_free()
        self.assertTrue(any("FAILED" in m for m in self.messages))

    def test_go_crash_at_start_is_reported(self):
        counts = self.run_campaign(self.tools(FAKE_GO_CRASH=1), self.schedule(("lru",)))
        self.assertEqual(counts["failed"], 1)
        meta = json.loads((self.settings.campaign / "1001_stationary_lru" / "meta.json").read_text())
        self.assertIn("did not start", meta["error"])
        self.assert_ports_free()

    def test_unclean_go_exit_is_not_done(self):
        counts = self.run_campaign(self.tools(FAKE_GO_BAD_EXIT=1), self.schedule(("lru",)))
        self.assertEqual(counts["failed"], 1)
        d = self.settings.campaign / "1001_stationary_lru"
        self.assertFalse((d / "DONE").exists())
        self.assertEqual(json.loads((d / "meta.json").read_text())["error"], "the Go service did not exit cleanly")

    def test_generator_timeout_kills_generator(self):
        pid_file = self.tmp / "gen.pid"
        os.environ["FAKE_PID_FILE"] = str(pid_file)
        self.addCleanup(os.environ.pop, "FAKE_PID_FILE", None)
        self.settings.generator_timeout = 1.5
        counts = self.run_campaign(self.tools("sleep"), self.schedule(("lru",)))
        self.assertEqual(counts["failed"], 1)
        self.assertFalse(alive(int(pid_file.read_text())))
        self.assert_ports_free()

    def test_ctrl_c_stops_generator_and_services(self):
        pid_file = self.tmp / "gen.pid"
        os.environ["FAKE_PID_FILE"] = str(pid_file)
        self.addCleanup(os.environ.pop, "FAKE_PID_FILE", None)
        timer = threading.Timer(2.5, lambda: os.kill(os.getpid(), signal.SIGINT))
        timer.start()
        self.addCleanup(timer.cancel)
        with self.assertRaises(KeyboardInterrupt):
            self.run_campaign(self.tools("sleep"), self.schedule(("ml",)))
        pid = int(pid_file.read_text())
        self.assertFalse(alive(pid))
        self.assert_ports_free()
        d = self.settings.campaign / "1001_stationary_ml"
        self.assertFalse((d / "DONE").exists())
        self.assertTrue((d / "meta.json").exists())


class TestResumeGuard(Fakes):
    def test_changed_binary_stops_resume(self):
        sched = self.schedule(("lru",))
        self.run_campaign(self.tools(), sched, {"go_binary_sha256": "aaa", "model_sha256": None})
        with self.assertRaises(SystemExit) as ctx:
            self.run_campaign(self.tools(), sched, {"go_binary_sha256": "bbb", "model_sha256": None})
        self.assertIn("go_binary_sha256", str(ctx.exception))

    def test_changed_model_stops_resume(self):
        sched = self.schedule(("lru",))
        self.run_campaign(self.tools(), sched, {"go_binary_sha256": "aaa", "model_sha256": "m1"})
        with self.assertRaises(SystemExit):
            self.run_campaign(self.tools(), sched, {"go_binary_sha256": "aaa", "model_sha256": "m2"})

    def test_changed_git_state_only_warns(self):
        sched = self.schedule(("lru",))
        self.run_campaign(self.tools(), sched, {"go_binary_sha256": "aaa", "git": "c1"})
        self.run_campaign(self.tools(), sched, {"go_binary_sha256": "aaa", "git": "c2"})
        self.assertTrue(any(m.startswith("warning") for m in self.messages))

    def test_other_settings_or_order_stop_resume(self):
        self.run_campaign(self.tools(), self.schedule(("lru",)))
        self.settings.requests = 61
        with self.assertRaises(SystemExit):
            self.run_campaign(self.tools(), self.schedule(("lru",)))
        self.settings.requests = 60
        with self.assertRaises(SystemExit):
            self.run_campaign(self.tools(), self.schedule(("lfu",)))


class TestEndToEnd(Fakes):
    def test_fake_campaign_passes_the_aggregator_checks(self):
        self.run_campaign(self.tools(), self.schedule(("none", "lru", "ml")))
        for d in sorted(self.settings.campaign.glob("1001_*")):
            run = agg.load_run(d)
            problems = agg.check_run(run, 20)
            self.assertEqual(problems, [], f"{d.name}: {problems}")
        self.assertEqual(agg.find_incomplete(self.settings.campaign), [])


class TestDryRun(unittest.TestCase):
    def test_dry_run_prints_the_plan_and_runs_nothing(self):
        from contextlib import redirect_stdout
        with tempfile.TemporaryDirectory() as tmp:
            out = io.StringIO()
            with redirect_stdout(out):
                code = rl.main(["--campaign", str(Path(tmp) / "c"), "--dry-run"])
            self.assertEqual(code, 0)
            self.assertIn("15 runs of 30000 requests", out.getvalue())
            self.assertFalse((Path(tmp) / "c").exists())

    def test_seeds_below_1000_are_rejected(self):
        with self.assertRaises(SystemExit):
            rl.main(["--campaign", "x", "--seeds", "42", "--dry-run"])


if __name__ == "__main__":
    unittest.main()
