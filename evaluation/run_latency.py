"""
Runs a latency campaign: for every (condition, seed) block, every policy
is run on the same request plan, one run after the other, each with a
fresh Go service (and a fresh ML service for the ML policy) and its own
empty log. The order of the policies inside a block is random but fixed by
--order-seed and saved in campaign.json, so drift of the machine does not
stick to one policy and the campaign can be resumed: a finished run
(marked by a DONE file) is skipped, an unfinished one is moved to
_discarded/ and redone. A resumed campaign must use the same Go binary and
the same model as when it started; otherwise it stops.

Each run folder holds service.jsonl (the live log of the Go service), the
generator's own folder with results.jsonl, generator.log, go.log, ml.log
and meta.json (parameters, tool versions, and the state of the machine
before and after the run, which is recorded and never changed).

Usage, from the repository root with the ML service virtual environment:
    python evaluation/run_latency.py --campaign data/latency_runs/main
    python evaluation/run_latency.py --campaign data/latency_runs/main --dry-run
Then:
    python evaluation/aggregate_latency.py data/latency_runs/main
"""

import argparse
import hashlib
import json
import os
import platform
import random
import signal
import socket
import subprocess
import sys
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Sequence

ROOT = Path(__file__).resolve().parents[1]
POLICIES = ("none", "lru", "lfu", "rule", "ml")
SECONDS_OVERHEAD_PER_RUN = 20  # start and stop of the services, rough
# Campaign facts that must not change between a start and a resume.
STRICT_EXTRA = ("go_binary_sha256", "model_sha256")


class RunError(Exception):
    """A run could not be carried out."""


@dataclass(frozen=True)
class RunSpec:
    index: int
    seed: int
    condition: str  # "stationary" or "burst"
    policy: str

    @property
    def name(self) -> str:
        return f"{self.seed}_{self.condition}_{self.policy}"


@dataclass
class Settings:
    campaign: Path
    requests: int = 30_000
    rps: float = 100.0
    zipf: float = 0.9
    burst_share: float = 0.10
    capacity: int = 250
    rule_k: int = 6
    ml_gate_min_frequency: int = 0
    ml_async_queue: int = 0
    read_delay_ms: int = 0
    keep_alive: bool = True
    go_port: int = 8080
    ml_port: int = 50051
    generator_timeout: float | None = None

    def timeout(self) -> float:
        return self.generator_timeout or (self.requests / self.rps) * 2 + 120


@dataclass
class Tools:
    """How to start the three programs. cwd matters: the Go service reads
    config.yaml from its working directory."""

    go_argv: list[str]
    go_cwd: Path
    ml_argv: list[str]
    ml_cwd: Path
    gen_argv: list[str]  # interpreter and script, run options are appended
    gen_cwd: Path
    extra_env: dict[str, str] = field(default_factory=dict)


def build_schedule(seeds: Sequence[int], conditions: Sequence[str], policies: Sequence[str],
                   order_seed: int) -> list[RunSpec]:
    """Every (condition, seed) block with its policies in a random order that
    only depends on order_seed, the condition and the seed."""
    schedule: list[RunSpec] = []
    for condition in conditions:
        for seed in seeds:
            order = list(policies)
            random.Random(f"{order_seed}|{condition}|{seed}").shuffle(order)
            for policy in order:
                schedule.append(RunSpec(len(schedule), seed, condition, policy))
    return schedule


def port_in_use(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.3)
        return s.connect_ex(("127.0.0.1", port)) == 0


def wait_for_port(port: int, timeout: float, proc: subprocess.Popen | None = None) -> bool:
    """True once something accepts connections on the port; False on timeout or
    when the process we wait for has already exited."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            return False
        if port_in_use(port):
            return True
        time.sleep(0.1)
    return False


def wait_for_port_free(port: int, timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not port_in_use(port):
            return True
        time.sleep(0.1)
    return False


def stop_process(proc: subprocess.Popen, first_signal: int, grace: float) -> tuple[int | None, bool]:
    """Stops a process: first_signal, then SIGTERM and SIGKILL if it does not
    exit. Returns the exit code and whether it exited on first_signal alone."""
    if proc.poll() is not None:
        return proc.returncode, True
    proc.send_signal(first_signal)
    try:
        return proc.wait(timeout=grace), True
    except subprocess.TimeoutExpired:
        pass
    proc.terminate()
    try:
        return proc.wait(timeout=5), False
    except subprocess.TimeoutExpired:
        proc.kill()
        return proc.wait(), False


def machine_state() -> dict:
    """What is known about the machine right now. Only recorded."""
    state: dict = {"time": time.strftime("%Y-%m-%dT%H:%M:%S"), "cpu_count": os.cpu_count()}
    try:
        state["loadavg"] = list(os.getloadavg())
    except OSError:
        state["loadavg"] = None
    try:
        state["governor"] = Path("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor").read_text().strip()
    except OSError:
        state["governor"] = None
    supplies = []
    try:
        for f in sorted(Path("/sys/class/power_supply").glob("*/online")):
            supplies.append({f.parent.name: f.read_text().strip()})
    except OSError:
        pass
    state["power_supply_online"] = supplies
    return state


def git_state() -> str:
    try:
        run = lambda *a: subprocess.run(["git", "-C", str(ROOT), *a], capture_output=True, text=True, check=True).stdout.strip()
        return run("rev-parse", "HEAD") + ("+dirty" if run("status", "--porcelain") else "")
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def file_sha256(path: Path) -> str | None:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return None


def start_process(argv: Sequence[str], cwd: Path, env: dict, log_path: Path) -> tuple[subprocess.Popen, object]:
    log = open(log_path, "wb")
    # A new session keeps a Ctrl+C in the terminal from hitting the services
    # directly; the runner stops them itself, so the Go log is flushed.
    proc = subprocess.Popen(list(argv), cwd=str(cwd), env=env, stdout=log, stderr=subprocess.STDOUT,
                            start_new_session=True)
    return proc, log


def service_env(spec: RunSpec, s: Settings, tools: Tools, log_path: Path) -> dict:
    env = os.environ.copy()
    env.update({
        "CACHEPILOT_CACHE_POLICY": spec.policy,
        "CACHEPILOT_CACHE_CAPACITY": str(s.capacity),
        "CACHEPILOT_CACHE_RULE_MIN_FREQUENCY": str(s.rule_k),
        "CACHEPILOT_LOGGING_PATH": str(log_path),
        "CACHEPILOT_SERVER_PORT": str(s.go_port),
        "CACHEPILOT_MLSERVICE_GRPC_ADDR": f"localhost:{s.ml_port}",
        "CACHEPILOT_MONGO_READ_DELAY_MS": str(s.read_delay_ms),
    })
    if spec.policy == "ml":
        env["CACHEPILOT_CACHE_ML_GATE_MIN_FREQUENCY"] = str(s.ml_gate_min_frequency)
        env["CACHEPILOT_CACHE_ML_ASYNC_QUEUE"] = str(s.ml_async_queue)
    env.update(tools.extra_env)
    return env


def generator_argv(spec: RunSpec, s: Settings, tools: Tools, run_dir: Path) -> list[str]:
    argv = [*tools.gen_argv,
            "--seed", str(spec.seed), "--total-requests", str(s.requests),
            "--requests-per-sec", str(s.rps), "--zipf-param", str(s.zipf),
            "--output-root", str(run_dir), "--go-service-log-path", str(run_dir / "service.jsonl"),
            "--service-url", f"http://localhost:{s.go_port}"]
    if spec.condition == "burst":
        argv += ["--enable-burst", "--burst-share", str(s.burst_share)]
    if s.keep_alive:
        argv.append("--keep-alive")
    return argv


def run_one(spec: RunSpec, s: Settings, tools: Tools) -> dict:
    """One run with fresh services. Returns the meta that was written; the
    run counts as finished (DONE file) only if everything went well. Whatever
    happens, including a Ctrl+C, the generator and both services are stopped."""
    run_dir = s.campaign / spec.name
    run_dir.mkdir(parents=True)
    log_path = run_dir / "service.jsonl"
    env = service_env(spec, s, tools, log_path)

    meta: dict = {"index": spec.index, "seed": spec.seed, "condition": spec.condition, "policy": spec.policy,
                  "requests": s.requests, "rps": s.rps, "zipf": s.zipf, "capacity": s.capacity,
                  "burst_share": s.burst_share if spec.condition == "burst" else None,
                  "rule_k": s.rule_k if spec.policy == "rule" else None, "keep_alive": s.keep_alive,
                  "ml_gate_min_frequency": s.ml_gate_min_frequency if spec.policy == "ml" else None,
                  "ml_async_queue": s.ml_async_queue if spec.policy == "ml" else None,
                  "read_delay_ms": s.read_delay_ms,
                  "git": git_state(), "python": platform.python_version(), "platform": platform.platform(),
                  "started_at": time.strftime("%Y-%m-%dT%H:%M:%S"), "ml_started": False,
                  "error": None, "go_clean_exit": False}
    open_files, ml, go, gen = [], None, None, None
    started = time.monotonic()
    try:
        if spec.policy == "ml":
            ml, f = start_process(tools.ml_argv, tools.ml_cwd, os.environ.copy(), run_dir / "ml.log")
            open_files.append(f)
            if not wait_for_port(s.ml_port, 30, ml):
                raise RunError(f"the ML service did not start (see {run_dir / 'ml.log'})")
            meta["ml_started"] = True

        go, f = start_process(tools.go_argv, tools.go_cwd, env, run_dir / "go.log")
        open_files.append(f)
        if not wait_for_port(s.go_port, 60, go):
            raise RunError(f"the Go service did not start (see {run_dir / 'go.log'})")

        meta["state_before"] = machine_state()
        with open(run_dir / "generator.log", "wb") as gen_log:
            gen = subprocess.Popen(generator_argv(spec, s, tools, run_dir), cwd=str(tools.gen_cwd),
                                   stdout=gen_log, stderr=subprocess.STDOUT)
            try:
                meta["generator_exit_code"] = gen.wait(timeout=s.timeout())
            except subprocess.TimeoutExpired:
                raise RunError(f"the generator did not finish within {s.timeout():.0f} s")
        meta["state_after"] = machine_state()
        if meta["generator_exit_code"] != 0:
            raise RunError(f"the generator exited with code {meta['generator_exit_code']}")
    except RunError as e:
        meta["error"] = str(e)
    finally:
        if gen is not None and gen.poll() is None:
            gen.kill()
            gen.wait()
        if go is not None:
            code, graceful = stop_process(go, signal.SIGINT, 20)
            meta["go_exit_code"], meta["go_clean_exit"] = code, bool(graceful and code == 0)
            wait_for_port_free(s.go_port, 10)
        if ml is not None:
            meta["ml_exit_code"], _ = stop_process(ml, signal.SIGTERM, 10)
            wait_for_port_free(s.ml_port, 10)
        for f in open_files:
            f.close()
        meta["elapsed_s"] = round(time.monotonic() - started, 1)
        meta["ended_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
        (run_dir / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")

    if meta["error"] is None and not meta["go_clean_exit"]:
        meta["error"] = "the Go service did not exit cleanly"
        (run_dir / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    if meta["error"] is None:
        (run_dir / "DONE").write_text("ok\n", encoding="utf-8")
    return meta


def prepare_campaign(s: Settings, schedule: Sequence[RunSpec], extra: dict, out=print) -> None:
    """Creates campaign.json, or checks that an existing campaign was made
    with the same settings, the same order, the same Go binary and the same
    model. Mixing them would make the runs incomparable, so it stops."""
    s.campaign.mkdir(parents=True, exist_ok=True)
    description = {"settings": {k: (str(v) if isinstance(v, Path) else v) for k, v in asdict(s).items()
                                if k != "campaign"},
                   "schedule": [asdict(r) for r in schedule], **extra}
    path = s.campaign / "campaign.json"
    if not path.exists():
        path.write_text(json.dumps(description, indent=2), encoding="utf-8")
        return
    old = json.loads(path.read_text(encoding="utf-8"))
    if old.get("settings") != description["settings"] or old.get("schedule") != description["schedule"]:
        raise SystemExit(f"{path} was made with other settings or another order; use a new --campaign folder")
    for key in STRICT_EXTRA:
        if old.get(key) != extra.get(key):
            raise SystemExit(f"{key} differs from the one recorded in {path}: the code or the model changed "
                             f"since the campaign started; use a new --campaign folder")
    if old.get("git") != extra.get("git"):
        out(f"warning: the git state differs from the campaign's start ({old.get('git')} -> {extra.get('git')}); "
            f"the binary and the model are unchanged")


def run_campaign(s: Settings, tools: Tools, schedule: Sequence[RunSpec], extra: dict | None = None,
                 out=print) -> dict:
    """Runs every run that is not finished yet. Returns counts."""
    prepare_campaign(s, schedule, extra or {}, out)
    counts = {"done": 0, "skipped": 0, "failed": 0}
    started = time.monotonic()
    for spec in schedule:
        run_dir = s.campaign / spec.name
        label = f"[{spec.index + 1}/{len(schedule)}] {spec.condition} seed {spec.seed} {spec.policy}"
        if (run_dir / "DONE").exists():
            counts["skipped"] += 1
            out(f"{label}: already done")
            continue
        if run_dir.exists():
            discarded = s.campaign / "_discarded"
            discarded.mkdir(exist_ok=True)
            run_dir.rename(discarded / f"{spec.name}-{time.strftime('%Y%m%d-%H%M%S')}")
        meta = run_one(spec, s, tools)
        if meta["error"]:
            counts["failed"] += 1
            out(f"{label}: FAILED, {meta['error']}")
        else:
            counts["done"] += 1
            remaining = len(schedule) - spec.index - 1
            per_run = (time.monotonic() - started) / max(counts["done"] + counts["failed"], 1)
            out(f"{label}: done in {meta['elapsed_s']:.0f} s, about {remaining * per_run / 60:.0f} min left")
    return counts


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--campaign", type=Path, required=True)
    p.add_argument("--seeds", type=int, nargs="+", default=[1001, 1002, 1003])
    p.add_argument("--conditions", nargs="+", choices=("stationary", "burst"), default=["stationary"])
    p.add_argument("--policies", nargs="+", choices=POLICIES, default=list(POLICIES))
    p.add_argument("--requests", type=int, default=30_000)
    p.add_argument("--rps", type=float, default=100.0)
    p.add_argument("--zipf", type=float, default=0.9)
    p.add_argument("--burst-share", type=float, default=0.10)
    p.add_argument("--capacity", type=int, default=250)
    p.add_argument("--rule-k", type=int, default=6)
    p.add_argument("--ml-gate-min-frequency", type=int, default=0,
                   help="ml policy only: reject keys seen fewer times in the last minute without calling the model; 0 is off")
    p.add_argument("--ml-async-queue", type=int, default=0,
                   help="ml policy only: decide the keys that need the model in the background, with a queue of this many pending decisions; 0 is off")
    p.add_argument("--read-delay-ms", type=int, default=0,
                   help="add a fixed wait to every MongoDB read of the service (all policies), to study a slower database; 0 is off")
    p.add_argument("--no-keep-alive", action="store_true")
    p.add_argument("--order-seed", type=int, default=7)
    p.add_argument("--go-port", type=int, default=8080)
    p.add_argument("--ml-port", type=int, default=50051)
    p.add_argument("--generator-python", default="/usr/bin/python3",
                   help="interpreter that has requests and pymongo")
    p.add_argument("--dry-run", action="store_true", help="print the plan and stop")
    return p.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    if any(seed < 1000 for seed in args.seeds):
        raise SystemExit("evaluation seeds must be >= 1000 (training uses 42 and 142)")
    if args.ml_gate_min_frequency < 0:
        raise SystemExit("--ml-gate-min-frequency must be >= 0")
    if args.ml_async_queue < 0:
        raise SystemExit("--ml-async-queue must be >= 0")
    if args.read_delay_ms < 0 or args.read_delay_ms > 100:
        raise SystemExit("--read-delay-ms must be between 0 and 100")
    schedule = build_schedule(args.seeds, args.conditions, args.policies, args.order_seed)
    s = Settings(campaign=args.campaign.resolve(), requests=args.requests, rps=args.rps, zipf=args.zipf,
                 burst_share=args.burst_share, capacity=args.capacity, rule_k=args.rule_k,
                 keep_alive=not args.no_keep_alive, go_port=args.go_port, ml_port=args.ml_port,
                 ml_gate_min_frequency=args.ml_gate_min_frequency,
                 ml_async_queue=args.ml_async_queue,
                 read_delay_ms=args.read_delay_ms)

    per_run = args.requests / args.rps + SECONDS_OVERHEAD_PER_RUN
    print(f"{len(schedule)} runs of {args.requests} requests, about {len(schedule) * per_run / 60:.0f} min in total")
    for spec in schedule:
        print(f"  {spec.index + 1:>3}  {spec.condition:<10} seed {spec.seed}  {spec.policy}")
    if args.dry_run:
        return 0

    busy = [port for port in (s.go_port, s.ml_port if "ml" in args.policies else None) if port and port_in_use(port)]
    if busy:
        raise SystemExit(f"port(s) {busy} are already in use; stop the other services first")

    s.campaign.mkdir(parents=True, exist_ok=True)
    binary = s.campaign / "cachepilot-server"
    fresh = s.campaign / "cachepilot-server.new"
    print("building the Go service ...")
    subprocess.run(["go", "build", "-o", str(fresh), "./cmd/server"], cwd=ROOT / "go-cache-service", check=True)
    extra = {"go_binary_sha256": file_sha256(fresh),
             "model_sha256": file_sha256(ROOT / "ml-service" / "model" / "artifacts" / "model.txt")
             if "ml" in args.policies else None,
             "git": git_state(), "order_seed": args.order_seed}
    # Check against an existing campaign before the old binary is replaced.
    prepare_campaign(s, schedule, extra)
    os.replace(fresh, binary)

    tools = Tools(
        go_argv=[str(binary)], go_cwd=ROOT / "go-cache-service",
        ml_argv=[sys.executable, "server/grpc_server.py"], ml_cwd=ROOT / "ml-service",
        gen_argv=[args.generator_python, str(ROOT / "workload-generator" / "zipfian_generator.py")],
        gen_cwd=ROOT / "workload-generator",
    )
    counts = run_campaign(s, tools, schedule, extra)
    print(f"finished: {counts['done']} done, {counts['skipped']} skipped, {counts['failed']} failed")
    print(f"next: python evaluation/aggregate_latency.py {args.campaign}")
    return 1 if counts["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
