"""Tests for aggregate_latency.py on small synthetic campaigns whose
latencies are known, so every expected number can be checked by hand."""

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

import aggregate_latency as agg

WARMUP = 20


def make_run(campaign: Path, seed: int, policy: str, *, condition: str = "stationary", n: int = 100,
             hit_every: int | None = None, t_hit: float = 0.1, fetch: float = 1.0, overhead: float = 0.05,
             decision: float = 0.0, client_extra: float = 4.5, model: str = "lightgbm-abcd1234",
             fallbacks: int = 0, go_clean: bool = True, failures: int = 0, key_mismatch_at: int | None = None,
             drop_server: int = 0, spacing_ms: int = 10, done: bool = True, error: str | None = None,
             extra_source: str | None = None) -> Path:
    """Writes one finished run. Request i is a hit when hit_every divides i.
    A hit costs t_hit on the server, a miss fetch + overhead + decision."""
    run_dir = campaign / f"{seed}_{condition}_{policy}"
    (run_dir / "run_x").mkdir(parents=True)
    server, client = [], []
    fallbacks_left = fallbacks
    for i in range(n):
        hit = hit_every is not None and i % hit_every == 0
        key = f"k{i % 7}"
        source = "cache-hit" if hit else (model if policy == "ml" else policy)
        if not hit and fallbacks_left and i >= WARMUP:
            source, fallbacks_left = "fallback-lru", fallbacks_left - 1
        if extra_source and i == n - 1:
            source = extra_source
        d = decision if policy == "ml" else 0.0
        latency = t_hit if hit else fetch + overhead + d
        server.append({"timestamp": 1_000_000 + i * 10, "key": key, "cache_status": "hit" if hit else "miss",
                       "latency_ms": latency, "response_size": 1, "query_type": "text_post", "source": source,
                       "fetch_ms": 0.0 if hit else fetch, "decision_ms": 0.0 if hit else d})
        client_key = "other" if key_mismatch_at == i else key
        client.append({"timestamp": 1_000_000 + i * spacing_ms, "key": client_key,
                       "latency_ms": latency + client_extra, "index": i})
    if drop_server:
        server = server[:-drop_server]
    (run_dir / "service.jsonl").write_text("".join(json.dumps(r) + "\n" for r in server), encoding="utf-8")
    (run_dir / "run_x" / "results.jsonl").write_text("".join(json.dumps(r) + "\n" for r in client), encoding="utf-8")
    (run_dir / "generator.log").write_text(f"Total requests:   {n}\nFailures:         {failures}\n", encoding="utf-8")
    meta = {"seed": seed, "condition": condition, "policy": policy, "requests": n, "rps": 100.0,
            "go_clean_exit": go_clean, "generator_exit_code": 0, "error": error}
    (run_dir / "meta.json").write_text(json.dumps(meta), encoding="utf-8")
    if done:
        (run_dir / "DONE").write_text("ok\n", encoding="utf-8")
    return run_dir


def metrics_of(campaign: Path) -> dict:
    metrics: dict = {}
    for d in sorted(campaign.iterdir()):
        if d.is_dir() and (d / "DONE").exists():
            run = agg.load_run(d)
            assert agg.check_run(run, WARMUP) == [], agg.check_run(run, WARMUP)
            m = run["meta"]
            metrics.setdefault((m["condition"], m["policy"]), {})[m["seed"]] = agg.run_metrics(run, WARMUP)
    return metrics


class TempCampaign(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.campaign = Path(self._tmp.name)

    def problems(self, **kwargs) -> list[str]:
        d = make_run(self.campaign, 1001, kwargs.pop("policy", "lru"), **kwargs)
        return agg.check_run(agg.load_run(d), WARMUP)


class TestValidity(TempCampaign):
    def test_clean_run_is_valid(self):
        self.assertEqual(self.problems(hit_every=4), [])

    def test_clean_ml_run_is_valid(self):
        self.assertEqual(self.problems(policy="ml", hit_every=2, decision=2.0), [])

    def test_key_mismatch(self):
        self.assertTrue(any("keys differ at index 50" in p for p in self.problems(key_mismatch_at=50)))

    def test_missing_server_record(self):
        self.assertTrue(any("99 server log records" in p for p in self.problems(drop_server=1)))

    def test_go_not_clean(self):
        self.assertTrue(any("did not exit cleanly" in p for p in self.problems(go_clean=False)))

    def test_generator_failures(self):
        self.assertTrue(any("failures: 3" in p for p in self.problems(failures=3)))

    def test_missing_failures_line(self):
        d = make_run(self.campaign, 1001, "lru")
        (d / "generator.log").write_text("nothing here\n", encoding="utf-8")
        self.assertTrue(any("no 'Failures:' line" in p for p in agg.check_run(agg.load_run(d), WARMUP)))

    def test_rate_off(self):
        self.assertTrue(any("achieved rate off" in p for p in self.problems(spacing_ms=20)))

    def test_unexpected_source_for_baseline(self):
        self.assertTrue(any("unexpected sources" in p for p in self.problems(policy="lfu", extra_source="lru")))

    def test_ml_fallback_share_over_limit(self):
        # 80 measured requests, all misses, 2 fallbacks is 2.5% of the misses
        self.assertTrue(any("fallback share" in p for p in self.problems(policy="ml", fallbacks=2)))

    def test_ml_fallback_share_within_limit(self):
        # 1 fallback among 100 measured misses would be 1%, so use more requests
        d = make_run(self.campaign, 1001, "ml", n=220, fallbacks=1)
        self.assertEqual(agg.check_run(agg.load_run(d), WARMUP), [])

    def test_ml_fallback_in_warmup_is_ignored(self):
        d = make_run(self.campaign, 1001, "ml")
        run = agg.load_run(d)
        run["server"][0]["source"] = "fallback-lru"
        self.assertEqual(agg.check_run(run, WARMUP), [])

    def test_ml_model_name_must_start_with_lightgbm(self):
        self.assertTrue(any("lightgbm-" in p for p in self.problems(policy="ml", model="heuristic-v1")))

    def test_ml_baseline_source_is_invalid(self):
        self.assertTrue(any("baseline sources" in p for p in self.problems(policy="ml", extra_source="lru")))

    def test_record_without_required_field(self):
        d = make_run(self.campaign, 1001, "lru")
        run = agg.load_run(d)
        del run["server"][5]["source"]
        self.assertTrue(any("lack required fields" in p for p in agg.check_run(run, WARMUP)))


class TestMetrics(TempCampaign):
    def test_known_values(self):
        d = make_run(self.campaign, 1001, "lru", hit_every=4, t_hit=0.1, fetch=1.0, overhead=0.05)
        m = agg.run_metrics(agg.load_run(d), WARMUP)
        self.assertEqual(m["requests"], 80)
        self.assertAlmostEqual(m["hit_rate"], 0.25)
        self.assertAlmostEqual(m["server"]["mean"], 0.25 * 0.1 + 0.75 * 1.05)
        self.assertAlmostEqual(m["client"]["mean"], 0.25 * 0.1 + 0.75 * 1.05 + 4.5)
        self.assertAlmostEqual(m["server_hit"]["mean"], 0.1)
        self.assertAlmostEqual(m["server_miss"]["p99"], 1.05)
        self.assertAlmostEqual(m["fetch_ms_miss"], 1.0)

    def test_no_hits_leaves_hit_statistics_empty(self):
        d = make_run(self.campaign, 1001, "none")
        m = agg.run_metrics(agg.load_run(d), WARMUP)
        self.assertEqual(m["hit_rate"], 0.0)
        self.assertIsNone(m["server_hit"]["mean"])

    def test_old_logs_without_timings_give_none(self):
        d = make_run(self.campaign, 1001, "lru", hit_every=4)
        run = agg.load_run(d)
        for r in run["server"]:
            del r["fetch_ms"]
        self.assertIsNone(agg.run_metrics(run, WARMUP)["fetch_ms_miss"])


class TestPaired(TempCampaign):
    def test_difference_and_wins(self):
        make_run(self.campaign, 1001, "none", fetch=1.0)
        make_run(self.campaign, 1002, "none", fetch=1.2)
        make_run(self.campaign, 1001, "lru", hit_every=4, fetch=1.0)
        make_run(self.campaign, 1002, "lru", hit_every=4, fetch=1.2)
        paired = agg.paired_to_reference(metrics_of(self.campaign), "none")
        e = paired[("stationary", "lru")]
        # lru server mean = 0.025 + 0.75 * (fetch + 0.05); none = fetch + 0.05
        expected = [(0.025 + 0.75 * (f + 0.05)) - (f + 0.05) for f in (1.0, 1.2)]
        self.assertAlmostEqual(e["server_mean"]["mean"], sum(expected) / 2)
        self.assertEqual(e["server_mean"]["wins"], 2)
        self.assertNotIn(("stationary", "none"), paired)

    def test_summary_mean_and_sd_over_seeds(self):
        make_run(self.campaign, 1001, "none", fetch=1.0)
        make_run(self.campaign, 1002, "none", fetch=2.0)
        g = agg.summarize_groups(metrics_of(self.campaign))[("stationary", "none")]
        self.assertAlmostEqual(g["server_mean"]["mean"], 1.55)
        self.assertAlmostEqual(g["server_mean"]["sd"], 0.70710678, places=6)


class TestBreakeven(TempCampaign):
    def test_hand_checked_case(self):
        # ml: h 0.5, hit 0.1, read 1.0, other 0.05, decision 2.0; lru: h 0.25, no decision.
        # T = 0.1 + (0.5 * 2.0 - 0.75 * 0) / 0.25 - 0.05 = 4.05, ml is faster above it.
        make_run(self.campaign, 1001, "ml", hit_every=2, decision=2.0)
        make_run(self.campaign, 1001, "lru", hit_every=4)
        d = agg.derived_breakeven(metrics_of(self.campaign), "stationary")
        b = d["breakeven"]["lru"]
        self.assertAlmostEqual(b["read_ms"], 4.05, places=9)
        self.assertEqual(b["ml_faster_when_read"], "above")

    def test_predicted_matches_measured(self):
        make_run(self.campaign, 1001, "ml", hit_every=2, decision=2.0)
        make_run(self.campaign, 1001, "lru", hit_every=4)
        make_run(self.campaign, 1001, "none")
        d = agg.derived_breakeven(metrics_of(self.campaign), "stationary")
        for p in d["parts"]:
            self.assertAlmostEqual(d["predicted_server_mean"][p], d["measured_server_mean"][p], places=9)

    def test_policy_specific_hit_cost_and_overhead(self):
        make_run(self.campaign, 1001, "ml", hit_every=2, t_hit=0.2, overhead=0.15, decision=2.0)
        make_run(self.campaign, 1001, "lru", hit_every=4, t_hit=0.1, overhead=0.05)
        d = agg.derived_breakeven(metrics_of(self.campaign), "stationary")
        b = d["breakeven"]["lru"]

        def mean_latency(h, t, o, dec, read):
            return h * t + (1 - h) * (read + o + dec)

        # Independent check: at the break-even read time both means agree.
        T = b["read_ms"]
        self.assertAlmostEqual(mean_latency(0.5, 0.2, 0.15, 2.0, T), mean_latency(0.25, 0.1, 0.05, 0.0, T), places=9)
        # and the ML policy is faster above it
        self.assertLess(mean_latency(0.5, 0.2, 0.15, 2.0, T + 1), mean_latency(0.25, 0.1, 0.05, 0.0, T + 1))

    def test_ml_with_lower_hit_rate_is_faster_below(self):
        ml = {"h": 0.2, "t": 0.1, "d": 0.0, "o": 0.0, "fetch": 1.0}
        other = {"h": 0.5, "t": 0.1, "d": 3.0, "o": 0.0, "fetch": 1.0}
        b = agg.breakeven(ml, other)
        self.assertEqual(b["ml_faster_when_read"], "below")
        self.assertAlmostEqual(b["read_ms"], (0.2 * 0.1 + 0.8 * 0 - 0.5 * 0.1 - 0.5 * 3.0) / -0.3)

    def test_equal_hit_rates_give_none(self):
        part = {"h": 0.3, "t": 0.1, "d": 0.0, "o": 0.0, "fetch": 1.0}
        self.assertIsNone(agg.breakeven(part, dict(part)))

    def test_no_ml_runs_gives_none(self):
        make_run(self.campaign, 1001, "lru", hit_every=4)
        make_run(self.campaign, 1001, "none")
        self.assertIsNone(agg.derived_breakeven(metrics_of(self.campaign), "stationary"))

    def test_uses_only_seeds_all_policies_have(self):
        make_run(self.campaign, 1001, "ml", hit_every=2, decision=2.0)
        make_run(self.campaign, 1002, "ml", hit_every=2, decision=2.0)
        make_run(self.campaign, 1001, "lru", hit_every=4)
        d = agg.derived_breakeven(metrics_of(self.campaign), "stationary")
        self.assertEqual(d["seeds"], [1001])


class TestIncompleteAndMain(TempCampaign):
    def write_schedule(self, runs):
        schedule = [{"index": i, "seed": s, "condition": "stationary", "policy": p} for i, (s, p) in enumerate(runs)]
        (self.campaign / "campaign.json").write_text(json.dumps({"schedule": schedule}), encoding="utf-8")

    def test_find_incomplete_reasons(self):
        make_run(self.campaign, 1001, "lru", hit_every=4)
        make_run(self.campaign, 1001, "lfu", done=False, error="the generator exited with code 1")
        self.write_schedule([(1001, "lru"), (1001, "lfu"), (1001, "none")])
        self.assertEqual(agg.find_incomplete(self.campaign),
                         [("1001_stationary_lfu", "the generator exited with code 1"),
                          ("1001_stationary_none", "not run")])

    def test_find_incomplete_without_campaign_json(self):
        self.assertIsNone(agg.find_incomplete(self.campaign))

    def run_main(self, *extra) -> tuple[int, str]:
        out = io.StringIO()
        with redirect_stdout(out):
            code = agg.main([str(self.campaign), "--warmup", str(WARMUP), *extra])
        return code, out.getvalue()

    def test_exit_code_zero_and_json(self):
        make_run(self.campaign, 1001, "none")
        make_run(self.campaign, 1001, "lru", hit_every=4)
        make_run(self.campaign, 1001, "ml", hit_every=2, decision=2.0)
        self.write_schedule([(1001, "none"), (1001, "lru"), (1001, "ml")])
        out_file = self.campaign / "report.json"
        code, text = self.run_main("--out", str(out_file))
        self.assertEqual(code, 0, text)
        self.assertIn("3 valid, 0 invalid, 0 incomplete", text)
        self.assertIn("more than 4.05 ms", text)
        data = json.loads(out_file.read_text(encoding="utf-8"))
        self.assertAlmostEqual(data["derived"]["stationary"]["breakeven"]["lru"]["read_ms"], 4.05)

    def test_exit_code_two_for_invalid_run(self):
        make_run(self.campaign, 1001, "none")
        make_run(self.campaign, 1001, "lru", hit_every=4, failures=1)
        code, text = self.run_main()
        self.assertEqual(code, 2)
        self.assertIn("INVALID stationary lru seed 1001", text)

    def test_exit_code_two_for_incomplete_run(self):
        make_run(self.campaign, 1001, "none")
        self.write_schedule([(1001, "none"), (1001, "lru")])
        code, text = self.run_main()
        self.assertEqual(code, 2)
        self.assertIn("INCOMPLETE 1001_stationary_lru: not run", text)

    def test_exit_code_one_without_runs(self):
        code, _ = self.run_main()
        self.assertEqual(code, 1)


if __name__ == "__main__":
    unittest.main()
