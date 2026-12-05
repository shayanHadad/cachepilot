import os
import unittest
from dataclasses import asdict
from pathlib import Path
from unittest import mock

import run_latency as rl

ASYNC_ENV = "CACHEPILOT_CACHE_ML_ASYNC_QUEUE"
GATE_ENV = "CACHEPILOT_CACHE_ML_GATE_MIN_FREQUENCY"


def tools() -> rl.Tools:
    here = Path(".")
    return rl.Tools(go_argv=["go"], go_cwd=here, ml_argv=["ml"], ml_cwd=here, gen_argv=["gen"], gen_cwd=here)


def env_for(policy: str, **settings) -> dict:
    s = rl.Settings(campaign=Path("campaign"), **settings)
    spec = rl.RunSpec(0, 1001, "stationary", policy)
    with mock.patch.dict(os.environ, {}, clear=True):
        return rl.service_env(spec, s, tools(), Path("service.jsonl"))


class AsyncOptionTests(unittest.TestCase):
    def test_ml_run_gets_the_queue_size_and_the_gate(self):
        env = env_for("ml", ml_gate_min_frequency=5, ml_async_queue=256)
        self.assertEqual(env[ASYNC_ENV], "256")
        self.assertEqual(env[GATE_ENV], "5")

    def test_ml_run_is_told_explicitly_when_the_option_is_off(self):
        # Always set, so a stale value in the shell cannot leak into a run.
        self.assertEqual(env_for("ml")[ASYNC_ENV], "0")

    def test_other_policies_do_not_get_the_setting(self):
        for policy in ("none", "lru", "lfu", "rule"):
            self.assertNotIn(ASYNC_ENV, env_for(policy, ml_async_queue=256))

    def test_the_option_is_part_of_the_campaign_settings(self):
        # prepare_campaign compares these, so changing the option needs a new folder.
        s = rl.Settings(campaign=Path("campaign"), ml_async_queue=64)
        self.assertEqual(asdict(s)["ml_async_queue"], 64)

    def test_command_line_default_and_value(self):
        self.assertEqual(rl.parse_args(["--campaign", "x"]).ml_async_queue, 0)
        self.assertEqual(rl.parse_args(["--campaign", "x", "--ml-async-queue", "64"]).ml_async_queue, 64)


if __name__ == "__main__":
    unittest.main()
