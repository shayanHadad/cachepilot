"""
Aggregates a latency campaign written by run_latency.py.

Every finished run is checked for validity (all requests answered and
logged, client and server records aligned, the Go service shut down
cleanly, the request rate held, and for the ML policy a model name and a
low fallback share). Runs that campaign.json lists but that have no DONE
marker are reported as incomplete. Valid runs are summarized over the
measured window, the requests after the warm-up:

  - hit rate, and client-side and server-side latency (mean, p50, p95,
    p99), overall and separately for hits and misses;
  - the mean MongoDB read time (fetch_ms) and decision time (decision_ms)
    on misses;
  - the difference of every policy to a reference policy, paired by seed.

A derived section then computes, from the measured parts only, the MongoDB
read time above (or below) which the ML policy has a lower mean server
latency than each other policy. It is a calculation, not a measurement.

Exit code: 0 all runs valid and complete, 2 some invalid or incomplete,
1 no finished runs.

Usage:
    python evaluation/aggregate_latency.py data/latency_runs/main
"""

import argparse
import json
import re
import sys
from collections import defaultdict
from pathlib import Path
from typing import Sequence

import numpy as np

WARMUP = 20_000
RATE_TOLERANCE = 0.02       # allowed deviation of the achieved request rate
MAX_FALLBACK_SHARE = 0.01   # fallback-lru among the misses of the measured window
BASELINE_SOURCES = {"none", "lru", "lfu", "rule"}
GATE_SOURCE = "ml-gate"     # a miss the Go-side gate rejected without calling the model
MODEL_PREFIX = "lightgbm-"
SERVER_FIELDS = ("key", "cache_status", "latency_ms", "source")
CLIENT_FIELDS = ("key", "latency_ms", "timestamp")


def read_jsonl(path: Path) -> tuple[list[dict], int]:
    """Reads a JSONL file in file order; returns the records and the number
    of malformed lines that were skipped."""
    records: list[dict] = []
    skipped = 0
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                skipped += 1
    return records, skipped


def load_run(run_dir: Path) -> dict:
    """Loads everything the checks and metrics need from one run folder."""
    meta = json.loads((run_dir / "meta.json").read_text(encoding="utf-8"))
    server, bad = read_jsonl(run_dir / "service.jsonl")
    if meta.get("ml_async_queue"):
        # With background decisions the log line of a miss is written after
        # its decision, so lines can come out of request order; the timestamp
        # is the start of the request and restores the order (the sort is stable).
        server = sorted(server, key=lambda r: r.get("timestamp", 0))
    result_files = sorted(run_dir.glob("run_*/results.jsonl"))
    client = read_jsonl(result_files[0])[0] if len(result_files) == 1 else []

    failures = None
    gen_log = run_dir / "generator.log"
    if gen_log.is_file():
        found = re.search(r"^Failures:\s+(\d+)", gen_log.read_text(encoding="utf-8"), re.MULTILINE)
        failures = int(found.group(1)) if found else None

    return {"dir": run_dir, "meta": meta, "server": server, "client": client,
            "malformed": bad, "result_files": len(result_files), "failures": failures}


def _incomplete_records(records: list[dict], fields: Sequence[str]) -> int:
    return sum(1 for r in records if any(f not in r for f in fields))


def check_run(run: dict, warmup: int) -> list[str]:
    """Reasons why a run is not valid; an empty list means valid."""
    meta, server, client = run["meta"], run["server"], run["client"]
    n, policy = meta["requests"], meta["policy"]
    problems: list[str] = []

    if run["result_files"] != 1:
        problems.append(f"{run['result_files']} client result files, expected 1")
    if len(client) != n:
        problems.append(f"{len(client)} client records, expected {n}")
    if len(server) != n:
        problems.append(f"{len(server)} server log records, expected {n}")
    if run["malformed"]:
        problems.append(f"{run['malformed']} malformed server log lines")
    if run["failures"] is None:
        problems.append("the generator log has no 'Failures:' line")
    elif run["failures"] != 0:
        problems.append(f"generator reported failures: {run['failures']}")
    if not meta.get("go_clean_exit", False):
        problems.append("the Go service did not exit cleanly")
    if meta.get("generator_exit_code", 0) != 0:
        problems.append(f"generator exit code {meta['generator_exit_code']}")
    if n <= warmup:
        problems.append(f"{n} requests do not exceed the warm-up of {warmup}")

    broken = _incomplete_records(server, SERVER_FIELDS) + _incomplete_records(client, CLIENT_FIELDS)
    if broken:
        problems.append(f"{broken} records lack required fields")
        return problems  # the checks below index into the records

    common = min(len(client), len(server))
    mismatch = next((i for i in range(common) if client[i]["key"] != server[i]["key"]), None)
    if mismatch is not None:
        problems.append(f"client and server keys differ at index {mismatch}")

    if len(client) > 1:
        rate = meta.get("rps", 100.0)
        elapsed = (client[-1]["timestamp"] - client[0]["timestamp"]) / 1000.0
        expected = (len(client) - 1) / rate
        if expected > 0 and abs(elapsed / expected - 1) > RATE_TOLERANCE:
            problems.append(f"achieved rate off: {elapsed:.1f} s for {len(client)} requests, expected {expected:.1f} s")

    sources = {r["source"] for r in server}
    if policy == "ml":
        models = sources - {"cache-hit", "fallback-lru", GATE_SOURCE} - BASELINE_SOURCES
        if len(models) != 1 or not all(m.startswith(MODEL_PREFIX) for m in models):
            problems.append(f"expected exactly one '{MODEL_PREFIX}...' model name among the sources, "
                            f"got {sorted(sources)}")
        if sources & BASELINE_SOURCES:
            problems.append(f"baseline sources in an ml run: {sorted(sources & BASELINE_SOURCES)}")
        misses = [r for r in server[warmup:] if r["cache_status"] != "hit"]
        if misses:
            share = sum(r["source"] == "fallback-lru" for r in misses) / len(misses)
            if share > MAX_FALLBACK_SHARE:
                problems.append(f"fallback share {100 * share:.2f}% of misses in the measured window")
    else:
        unexpected = sources - {policy, "cache-hit"}
        if unexpected:
            problems.append(f"unexpected sources for policy {policy}: {sorted(unexpected)}")
    return problems


def find_incomplete(campaign: Path) -> list[tuple[str, str]] | None:
    """Runs listed in campaign.json that have no DONE marker, with the reason.
    None when there is no campaign.json to compare with."""
    path = campaign / "campaign.json"
    if not path.is_file():
        return None
    schedule = json.loads(path.read_text(encoding="utf-8")).get("schedule", [])
    out: list[tuple[str, str]] = []
    for r in schedule:
        name = f"{r['seed']}_{r['condition']}_{r['policy']}"
        run_dir = campaign / name
        if (run_dir / "DONE").exists():
            continue
        meta_path = run_dir / "meta.json"
        if meta_path.is_file():
            reason = json.loads(meta_path.read_text(encoding="utf-8")).get("error") or "unfinished"
        else:
            reason = "no meta.json" if run_dir.exists() else "not run"
        out.append((name, reason))
    return out


def summarize_latency(values: np.ndarray) -> dict:
    if len(values) == 0:
        return {"n": 0, "mean": None, "p50": None, "p95": None, "p99": None}
    p50, p95, p99 = np.percentile(values, [50, 95, 99])
    return {"n": int(len(values)), "mean": float(values.mean()),
            "p50": float(p50), "p95": float(p95), "p99": float(p99)}


def run_metrics(run: dict, warmup: int) -> dict:
    """Metrics of one valid run over the requests after the warm-up."""
    server, client = run["server"][warmup:], run["client"][warmup:]
    hit = np.array([r["cache_status"] == "hit" for r in server])
    c = np.array([r["latency_ms"] for r in client])
    s = np.array([r["latency_ms"] for r in server])
    misses = [r for r in server if r["cache_status"] != "hit"]

    def mean_of(field: str) -> float | None:
        values = [r[field] for r in misses if field in r]
        return float(np.mean(values)) if values and len(values) == len(misses) else None

    return {
        "requests": int(len(server)),
        "hit_rate": float(hit.mean()),
        "client": summarize_latency(c), "client_hit": summarize_latency(c[hit]),
        "client_miss": summarize_latency(c[~hit]),
        "server": summarize_latency(s), "server_hit": summarize_latency(s[hit]),
        "server_miss": summarize_latency(s[~hit]),
        "fetch_ms_miss": mean_of("fetch_ms"),
        "decision_ms_miss": mean_of("decision_ms"),
        "fallback_share": (sum(r["source"] == "fallback-lru" for r in misses) / len(misses)) if misses else 0.0,
    }


def _sd(values: Sequence[float]) -> float:
    return float(np.std(values, ddof=1)) if len(values) > 1 else 0.0


def summarize_groups(metrics: dict[tuple, dict[int, dict]]) -> dict:
    """Mean and sd over seeds for the headline metrics of every
    (condition, policy)."""
    fields = {
        "hit_rate": lambda m: m["hit_rate"],
        "client_mean": lambda m: m["client"]["mean"], "client_p95": lambda m: m["client"]["p95"],
        "client_p99": lambda m: m["client"]["p99"],
        "server_mean": lambda m: m["server"]["mean"], "server_p95": lambda m: m["server"]["p95"],
        "server_p99": lambda m: m["server"]["p99"],
        "server_hit_mean": lambda m: m["server_hit"]["mean"],
        "server_miss_mean": lambda m: m["server_miss"]["mean"],
        "fetch_ms_miss": lambda m: m["fetch_ms_miss"], "decision_ms_miss": lambda m: m["decision_ms_miss"],
    }
    out: dict = {}
    for key, by_seed in metrics.items():
        entry = {"seeds": sorted(by_seed)}
        for name, getter in fields.items():
            values = [getter(m) for m in by_seed.values()]
            values = [v for v in values if v is not None]
            entry[name] = {"mean": float(np.mean(values)), "sd": _sd(values), "n": len(values)} if values else None
        out[key] = entry
    return out


def paired_to_reference(metrics: dict[tuple, dict[int, dict]], reference: str) -> dict:
    """For every condition and policy, the difference to the reference policy
    on the same seeds (negative is faster) and the number of seeds won."""
    getters = {"client_mean": lambda m: m["client"]["mean"], "client_p95": lambda m: m["client"]["p95"],
               "server_mean": lambda m: m["server"]["mean"], "server_p95": lambda m: m["server"]["p95"]}
    out: dict = {}
    for (condition, policy), by_seed in metrics.items():
        ref = metrics.get((condition, reference))
        if policy == reference or not ref:
            continue
        seeds = sorted(set(by_seed) & set(ref))
        if not seeds:
            continue
        entry = {"seeds": seeds}
        for name, getter in getters.items():
            diffs = np.array([getter(by_seed[s]) - getter(ref[s]) for s in seeds])
            entry[name] = {"mean": float(diffs.mean()), "sd": _sd(diffs), "wins": int((diffs < 0).sum())}
        out[(condition, policy)] = entry
    return out


def policy_parts(runs: list[dict]) -> dict | None:
    """The measured parts of one policy's mean server latency, averaged over
    its runs: hit rate h, hit cost t, MongoDB read fetch, decision time d on
    misses, and the other miss overhead o = miss latency - fetch - d.
    None if a part was not measured."""
    fetch = [m["fetch_ms_miss"] for m in runs]
    decision = [m["decision_ms_miss"] for m in runs]
    miss = [m["server_miss"]["mean"] for m in runs]
    if any(v is None for v in fetch + decision + miss):
        return None
    hits = [m["server_hit"]["mean"] for m in runs if m["server_hit"]["mean"] is not None]
    return {"h": float(np.mean([m["hit_rate"] for m in runs])),
            "t": float(np.mean(hits)) if hits else 0.0,  # unused when there are no hits
            "fetch": float(np.mean(fetch)), "d": float(np.mean(decision)),
            "o": float(np.mean([mm - f - d for mm, f, d in zip(miss, fetch, decision)]))}


def breakeven(ml: dict, other: dict) -> dict | None:
    """The MongoDB read time T at which the ML policy and another policy have
    the same mean server latency, and the side on which the ML policy wins.

    The mean latency of a policy is h * t + (1 - h) * (T + c), where t is the
    hit cost and c = o + d the miss cost besides the read (o other overhead,
    d decision time). Setting both equal and solving for T gives
    T = (h_ml t_ml + (1 - h_ml) c_ml - h_o t_o - (1 - h_o) c_o) / (h_ml - h_o).
    Returns None when the hit rates are equal."""
    dh = ml["h"] - other["h"]
    if abs(dh) < 1e-12:
        return None
    c_ml, c_o = ml["o"] + ml["d"], other["o"] + other["d"]
    t = (ml["h"] * ml["t"] + (1 - ml["h"]) * c_ml - other["h"] * other["t"] - (1 - other["h"]) * c_o) / dh
    return {"read_ms": float(t), "ml_faster_when_read": "above" if dh > 0 else "below"}


def derived_breakeven(metrics: dict[tuple, dict[int, dict]], condition: str) -> dict | None:
    """Break-even read times of the ML policy against the other policies of a
    condition, from measured parts only. Uses the seeds that every policy
    has, and every policy's own hit cost and overheads."""
    policies = {p: by_seed for (c, p), by_seed in metrics.items() if c == condition}
    if "ml" not in policies or len(policies) < 2:
        return None
    seeds = sorted(set.intersection(*(set(b) for b in policies.values())))
    if not seeds:
        return None
    parts = {p: policy_parts([by_seed[s] for s in seeds]) for p, by_seed in policies.items()}
    parts = {p: v for p, v in parts.items() if v is not None}
    if "ml" not in parts or len(parts) < 2:
        return None
    predicted = {p: v["h"] * v["t"] + (1 - v["h"]) * (v["fetch"] + v["o"] + v["d"]) for p, v in parts.items()}
    measured = {p: float(np.mean([policies[p][s]["server"]["mean"] for s in seeds])) for p in parts}
    return {"seeds": seeds, "parts": parts, "predicted_server_mean": predicted, "measured_server_mean": measured,
            "breakeven": {p: breakeven(parts["ml"], v) for p, v in parts.items() if p != "ml"}}


def _table(header: Sequence[str], rows: Sequence[Sequence[str]], indent: str = "  ") -> list[str]:
    """Right-aligned columns (the first one left-aligned) with a common width."""
    widths = [max([len(h)] + [len(r[i]) for r in rows]) for i, h in enumerate(header)]

    def line(cells: Sequence[str]) -> str:
        parts = [cells[0].ljust(widths[0])] + [c.rjust(w) for c, w in zip(cells[1:], widths[1:])]
        return indent + "  ".join(parts)

    return [line(header)] + [line(r) for r in rows]


def _num(entry: dict, key: str, digits: int = 2, scale: float = 1.0) -> str:
    v = entry[key]
    return "n/a" if v is None else f"{scale * v['mean']:.{digits}f}"


def format_report(valid: list[dict], invalid: list[tuple[dict, list[str]]], incomplete: list[tuple[str, str]] | None,
                  groups: dict, paired: dict, derived: dict, warmup: int, reference: str) -> str:
    lines = [f"runs: {len(valid)} valid, {len(invalid)} invalid"
             + ("" if incomplete is None else f", {len(incomplete)} incomplete")
             + f"; measured window: requests after the first {warmup}"]
    if incomplete is None:
        lines.append("  no campaign.json, so missing runs cannot be detected")
    for name, reason in incomplete or []:
        lines.append(f"  INCOMPLETE {name}: {reason}")
    for run, problems in invalid:
        m = run["meta"]
        lines.append(f"  INVALID {m['condition']} {m['policy']} seed {m['seed']}: " + "; ".join(problems))

    for condition in sorted({c for c, _ in groups}):
        lines.append(f"\n[{condition}] mean over seeds; latencies in ms (cl. = client side, sv. = server side)")
        rows = [[policy, str(len(e["seeds"])), _num(e, "hit_rate", 1, 100), _num(e, "client_mean"),
                 _num(e, "client_p95"), _num(e, "client_p99"), _num(e, "server_mean", 3), _num(e, "server_p95", 3),
                 _num(e, "server_p99", 3), _num(e, "fetch_ms_miss", 3), _num(e, "decision_ms_miss", 3)]
                for (c, policy), e in sorted(groups.items(), key=lambda kv: kv[0][1]) if c == condition]
        lines += _table(["policy", "seeds", "hit %", "cl.mean", "cl.p95", "cl.p99", "sv.mean", "sv.p95", "sv.p99",
                         "fetch", "decide"], rows)

        lines.append(f"\n  difference to '{reference}' on the same seeds, negative is faster:")
        rows = [[policy, f"{e['client_mean']['mean']:.3f}", f"{e['client_p95']['mean']:.3f}",
                 f"{e['server_mean']['mean']:.4f}", f"{e['server_p95']['mean']:.4f}",
                 f"{e['server_mean']['wins']}/{len(e['seeds'])}", f"{e['client_mean']['wins']}/{len(e['seeds'])}"]
                for (c, policy), e in sorted(paired.items(), key=lambda kv: kv[0][1]) if c == condition]
        lines += _table(["policy", "cl.mean", "cl.p95", "sv.mean", "sv.p95", "won sv.mean", "won cl.mean"], rows)

        d = derived.get(condition)
        if d:
            lines.append(f"\n  derived from the measured parts ({condition}, seeds {d['seeds']}), not a measurement:")
            rows = [[p, f"{100 * v['h']:.1f}", f"{v['t']:.3f}", f"{v['fetch']:.3f}", f"{v['o']:.3f}", f"{v['d']:.3f}",
                     f"{d['predicted_server_mean'][p]:.4f}", f"{d['measured_server_mean'][p]:.4f}"]
                    for p, v in sorted(d["parts"].items())]
            lines += _table(["policy", "hit %", "hit ms", "read ms", "other ms", "decide ms", "pred.sv.mean",
                             "meas.sv.mean"], rows, indent="    ")
            lines.append("    the ML policy has a lower mean server latency than ... when the MongoDB read takes:")
            for other, result in d["breakeven"].items():
                if result is None:
                    lines.append(f"      {other:<6} (equal hit rates, no break-even)")
                else:
                    word = "more" if result["ml_faster_when_read"] == "above" else "less"
                    lines.append(f"      {other:<6} {word} than {result['read_ms']:.2f} ms")
            read = d["parts"]["ml"]["fetch"]
            lines.append(f"    for comparison, the measured read time of the ML runs is {read:.3f} ms")
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("campaign", type=Path)
    p.add_argument("--warmup", type=int, default=WARMUP)
    p.add_argument("--reference", default="none", help="policy the others are compared with")
    p.add_argument("--out", type=Path, default=None, help="write the results as JSON")
    args = p.parse_args(argv)

    run_dirs = sorted(d for d in args.campaign.iterdir() if d.is_dir() and (d / "DONE").exists())
    if not run_dirs:
        print(f"no finished runs in {args.campaign}")
        return 1

    valid, invalid = [], []
    for d in run_dirs:
        run = load_run(d)
        problems = check_run(run, args.warmup)
        (invalid.append((run, problems)) if problems else valid.append(run))
    incomplete = find_incomplete(args.campaign)

    metrics: dict[tuple, dict[int, dict]] = defaultdict(dict)
    for run in valid:
        m = run["meta"]
        metrics[(m["condition"], m["policy"])][m["seed"]] = run_metrics(run, args.warmup)

    groups = summarize_groups(metrics)
    paired = paired_to_reference(metrics, args.reference)
    derived = {c: d for c in {c for c, _ in metrics} if (d := derived_breakeven(metrics, c))}
    print(format_report(valid, invalid, incomplete, groups, paired, derived, args.warmup, args.reference))

    if args.out:
        def keyed(d: dict) -> dict:
            return {f"{c}|{p}": v for (c, p), v in d.items()}

        args.out.write_text(json.dumps({
            "warmup": args.warmup, "reference": args.reference,
            "valid_runs": [str(r["dir"]) for r in valid],
            "invalid_runs": [{"dir": str(r["dir"]), "problems": pr} for r, pr in invalid],
            "incomplete_runs": [{"name": n, "reason": why} for n, why in incomplete or []],
            "groups": keyed(groups), "paired": keyed(paired), "derived": derived,
        }, indent=2), encoding="utf-8")
        print(f"\nwrote {args.out}")
    return 0 if not invalid and not incomplete else 2


if __name__ == "__main__":
    sys.exit(main())
