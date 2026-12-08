# CachePilot — Experiment Log

A log of formal, reproducible experiments. Each entry records the date,
the exact parameters, the hash of the commit that contains the code that
produced the result, the raw results and a one-line conclusion.
Throwaway debugging runs are not logged here, and an experiment is only
logged once the code that produced it is committed.

Record each experiment using this template:

```
## Experiment [number] — [short description]
**Date:** ...
**Commit hash:** (output of git rev-parse HEAD)

**Parameters:**
- cache.policy: lru / lfu / ml
- cache.capacity: ...
- workload: zipf_param=..., enable_burst=..., burst_rate=...,
  burst_share=..., burst_duration_sec=..., burst_min_idle_sec=...,
  seed=... (plan_sha256 and post_ids_sha256 from run_config.json)
- total number of requests: ...

**Raw result:**
- Hits: ...
- Misses: ...
- Evictions: ...
- Hit rate: ...
- Average latency: ...
- p95 latency: ...
- (related raw file, if saved: docs/raw-results/exp-XX.json)

**One-line conclusion:** ...
```

Training experiments (model fitting and its offline evaluation) use
this template instead:

```
## Experiment [number] — [short description]
**Date:** ...
**Commit hash:** (output of git rev-parse HEAD; train from a clean tree)

**Parameters:**
- seeded posts and workload command (including seed)
- label window (`--window-sec`), split fractions
- train.py settings and environment (library versions)

**Raw result:**
- dataset sizes (raw, labeled, train/fit/validation/test), class rates
- scale_pos_weight, best iteration, validation AUC
- test ROC AUC and reject average precision (with the random baseline)
- test report at the default and the tuned threshold
- feature importance and single-feature AUC
- related raw files: docs/raw-results/exp-XX-*.txt / *.json

**One-line conclusion:** ...
```

---

## Experiment 1 — First successful admit-model training run

**Date:** 2026-10-01 (workload recorded 16:02–16:12, dataset built at
16:15, model trained at 16:16, local time)
**Commit hash:** cc0b1a13827b5697b8eb23111abfe720c2a37e0a — the training
code (`ml-service/model/train.py`, first committed in `f6d14cf`) was not
yet committed when the original run was executed. Re-running it at this
commit on the same dataset reproduced every figure below exactly.

**Parameters:**

- Seeded posts: `python scripts/seed_posts.py --count 5000 --wipe`
- Workload: `python zipfian_generator.py --total-requests 60000
--requests-per-sec 100 --zipf-param 0.9 --seed 42` (burst disabled)
- cache.policy: lru (dataset-building run; policy doesn't affect the
  logged request stream's content, only which keys get admitted to
  the live cache during the run)
- cache.capacity: 250
- Training: `python train.py` with default settings (scale_pos_weight
  auto-computed from the fit set, up to 1000 boosting rounds, early
  stopping with 50 rounds patience; the training output reports
  `Evaluated only: auc`, so validation AUC is the effective stopping
  criterion and binary_logloss is tracked but does not trigger stopping)
- Environment: Python 3.11 with the versions pinned in
  `ml-service/requirements.txt` (lightgbm 4.5.0, scikit-learn 1.5.2,
  pandas 2.2.3, pyarrow 18.1.0)
- Raw request logs and the parquet datasets are stored locally under
  `data/`.

**Raw result:**

- Dataset: 59,993 raw log records → 29,993 labeled rows after
  dropping rows within 300s of the log's end (right-censoring trim) →
  23,994 train rows / 5,999 test rows
- Train rows split into 20,394 fit rows and 3,600 validation rows (132
  reject rows in validation)
- Train label_admit rate: 96.30%, test label_admit rate: 96.13%
  (closely matched, confirming the right-censoring fix is working)
- scale_pos_weight: 0.038
- Training stopped at round 83, best iteration 33
- Validation AUC: 0.8943 (validation reject F1 at the selected
  threshold: 0.2691)
- Test ROC AUC: 0.8990
- Test reject average precision: 0.1827 (random baseline: 0.0387)
- Test set, default threshold (0.5):
  - reject: precision 0.17, recall 0.78, f1 0.28
  - admit: precision 0.99, recall 0.84, f1 0.91
  - confusion matrix (rows = actual, cols = predicted; reject first):
    [[182, 50], [909, 4858]]
- Test set, tuned threshold (0.5219, selected on validation):
  - reject: precision 0.17, recall 0.78, f1 0.28
  - admit: precision 0.99, recall 0.85, f1 0.91
  - confusion matrix: [[180, 52], [876, 4891]]
- Feature importance (gain): frequency_5min 7385.7, frequency_1min
  691.9, recency_sec 413.0, inter_arrival_avg 345.1, payload_size_kb
  223.1, query_type 0.0
- Single-feature AUC on validation: frequency_5min 0.9046,
  frequency_1min 0.8647, inter_arrival_avg 0.6900, recency_sec 0.5195,
  payload_size_kb 0.5100 (full model: 0.8943)
- Related raw files: `docs/raw-results/exp-01-train-output.txt`,
  `docs/raw-results/exp-01-model-meta.json` (written before the model
  name, hash, training time and code version were added to the
  metadata, so it lacks those fields)

**One-line conclusion:** the model learns a real, non-trivial signal
(test AUC 0.899, ~4.7x better than random on the minority class), but
`frequency_5min` alone (validation AUC 0.9046) scores higher than the
full model (0.8943), so on this stationary, burst-free workload the
model adds no measurable signal beyond a one-feature rule; the
evaluation should include a `frequency_5min` threshold baseline. At the
tuned threshold the model predicts 1,056 rejects of which only 180 are
correct (precision 0.17), and the threshold was tuned on only 132
validation reject rows, so it is noisy and barely differs from 0.5. This
experiment says nothing yet about burst behavior; `query_type` and
`payload_size_kb` are close to useless on their own and are candidates
for a later feature-selection experiment.

**Note:** the train/test split and the fit/validation split have no gap
between their parts, so the metrics above may be slightly optimistic;
see "Time-Based Splits Without a Gap Between Train and Test" in
`architecture.md`.

**Note:** the label, the split and the threshold rule of this experiment were
later replaced (see "The Training Label Is Reuse Within the Cache's Reach", "Training Labels Never Depend on a Later Period (Exact Embargo)" and
"The Admission Threshold Is Chosen by Simulated Hit Rate" in `architecture.md`), and the model of this experiment is no
longer used.

---

## Experiment 2 — Admission model trained on the capacity-aware reuse label

**Date:** 2026-11-17 (workload recorded 16:16–16:26, dataset built and
model trained at 16:26, local time); reproduced on 2026-11-18
**Commit hash:** 88b868ce0c786ea6dbc197c01681c271c66a9680 — the pipeline
and training code were not yet committed when the original run was
executed. Re-running `labeling.py`, `time_split.py` and `train.py` at this
commit, on a clean working tree and the same features file, reproduced the
model byte for byte (`model_sha256` below).

**Parameters:**

- Posts: 5,000 in MongoDB (`post_ids_sha256`
  `08fd32d78b4d6ad273206a3772952be28428b7a5b1e0e570a7370cc828fc8203`)
- Workload (dataset-building run, cache.policy: lru, cache.capacity: 250):
  `python zipfian_generator.py --enable-burst --seed 142
--total-requests 60000 --requests-per-sec 100 --zipf-param 0.9
--output-root ../data/raw_train --go-service-log-path
../data/raw_train/service.jsonl` with the default burst settings
  (burst_rate 1/60, burst_share 0.10, burst_duration_sec 30,
  burst_min_idle_sec 10); `plan_sha256`
  `716d7caa181c30aec13eeaa9abf91e0e521428d3dfd18c59da942a64a0a36d55`
- Dataset: `python build_dataset.py --logs
"../data/raw_train/run_*/service.jsonl"`, `python labeling.py
--capacity 250`, `python time_split.py` (train fraction 0.8)
- Training: `python train.py` with default settings (learning rate 0.05,
  15 leaves, `min_child_samples` 50, seed 42, up to 1000 boosting rounds,
  early stopping with 50 rounds patience on validation AUC; validation is
  the last 15% of the train period by time; thresholds from 0.05 to 0.95 in
  steps of 0.05)
- Environment: Python 3.11 with the versions pinned in
  `ml-service/requirements.txt`
- Raw request logs and the parquet datasets are stored locally under
  `data/`.

**Raw result:**

- Dataset: 59,989 log records (one malformed line skipped: the cut last
  line of the service-log snapshot) → 59,739 labeled rows after dropping
  250 right-censored rows → 47,791 train / 11,948 test rows, of which 250
  train rows are flagged `label_leaks`. `media_size_kb` was found for all
  4,779 unique keys.
- `label_reuse` rate: 45.77% overall, 45.48% train, 46.89% test
- Fit rows 40,372 and validation rows 6,919; 500 train rows left out
  because their label reaches into a later period
- `scale_pos_weight`: 1.173; 152 rounds run, best iteration 102
  (validation AUC 0.949467)
- Admission threshold chosen on validation: 0.25. Validation hit rate:
  model 56.79% (admits 0.5% of misses), LRU 43.51%, rule
  `frequency_1min` >= 6 56.97%
- Single-feature AUC on validation: full model 0.9495, `frequency_1min`
  0.9445, `frequency_5min` 0.9456, `recency_sec` 0.8423 (raw 0.1577),
  `inter_arrival_avg` 0.7705 (raw 0.2295), `payload_size_kb` 0.5419 (raw
  0.4581)
- Test set: ROC AUC 0.9485, average precision 0.9541 (random baseline
  0.4689); at threshold 0.25 precision 0.785 and recall 0.931
- Simulated hit rate on the test period (LRU, capacity 250): LRU admitting
  everything 46.72%; rule `frequency_1min` >= 6 58.65% (admits 0.5% of
  misses); model at threshold 0.25 58.34% (admits 0.6% of misses)
- Feature importance (gain): `frequency_1min` 334047.9,
  `inter_arrival_avg` 24697.7, `frequency_5min` 6029.8, `recency_sec`
  4248.5, `payload_size_kb` 425.7, `query_type` 0.0
- Model: `lightgbm-40b5939e`, `model_sha256`
  `40b5939eb6a6d0a8c5127b3b7dd794a6af8f3b5c0b2e81326b8732340258d0db`
- Related raw files: `docs/raw-results/exp-02-train-output.txt`,
  `docs/raw-results/exp-02-labeling-output.txt`,
  `docs/raw-results/exp-02-split-output.txt`,
  `docs/raw-results/exp-02-model-meta.json` (written by the reproduction
  run, so its `trained_at` is 2026-11-18)

**One-line conclusion:** the capacity-aware label gives a model with
validation AUC 0.949 whose chosen threshold admits 0.6% of misses and
reaches 58.34% simulated hit rate against 46.72% for LRU on the last 20% of
the run, but it is 0.3 points below a one-feature rule on `frequency_1min`
(58.65%) and nearly all its signal is in `frequency_1min` (AUC 0.9445 alone
against 0.9495 for the whole model). The hit rates come from the LRU
simulation in `train.py`, not from a real cache run, and one 120 s test
segment says little about the comparison with the rule; the multi-seed
comparison and a check against the real system are still to be done.

**Note:** the multi-seed comparison on independent seeds is Experiment 3.
The check against the real system is still open.

---

## Experiment 3 — Offline multi-seed policy comparison

**Date:** 2026-11-19
**Commit hash:** edcf65125a2f58653ba42c0ee0b0d6431cd53bd4 — the
`code_version` printed by the tool, run on a clean working tree (no
`+dirty` suffix). An earlier run on the same code before it was
committed (`code_version` `df5ae20…+dirty`) gave identical figures, so
the tool is deterministic.

**Parameters:**

- Command: `python -u evaluation/offline_compare.py --out
/tmp/exp-03.json`, with the ML service virtual environment. Post ids
  and media sizes came from `/usr/bin/python3
  evaluation/fetch_media_sizes.py` (natural collection order).
- Posts: 5,000 in MongoDB (`post_ids_sha256`
  `08fd32d78b4d6ad273206a3772952be28428b7a5b1e0e570a7370cc828fc8203`),
  1,787 of them with media
- Model: `lightgbm-40b5939e`, admission threshold 0.25, trained for
  cache.capacity 250 (Experiment 2). Policies are simulated (LRU of
  capacity 250 for all of them); no cache.policy run.
- Workload per run (simulated, `workload_plan.build_plan`): zipf_param
  0.9, 60,000 requests at 100 per second, evaluation seeds 1001 to 1008,
  each seed once stationary and once with bursts (burst_rate 1/60,
  burst_share 0.10, burst_duration_sec 30, burst_min_idle_sec 10); the
  per-seed `plan_sha256` values are in the raw JSON
- Hit rate counted after a warm-up of 2,500 requests (primary), and over
  all requests
- Rule baseline: `frequency_1min >= k`, `k` tuned on the training plan
  (seed 142, validation tail of the first 80%), never on an evaluated
  sequence; k = 6 (validation hit rates by k from 1 to 12: 48.68, 52.69,
  55.71, 56.38, 56.86, 57.21, 54.44, 52.36, 51.35, 49.29, 47.31, 45.93)
- LFU follows `lfu.go`: eviction before insertion, ties to the least
  recently used key (matched by reading the code)
- Environment: Python with the versions pinned in
  `ml-service/requirements.txt`

**Raw result:**

Hit rate after warm-up, mean over 8 seeds (sd in brackets), in %:

| Condition  | LRU          | LFU          | Rule (k=6)   | Model        |
| ---------- | ------------ | ------------ | ------------ | ------------ |
| Stationary | 43.03 (0.31) | 52.26 (0.37) | 53.63 (0.26) | 54.96 (0.25) |
| Bursts     | 45.76 (1.00) | 53.76 (0.83) | 55.45 (0.78) | 56.90 (0.77) |

Paired difference, model minus baseline, in points, mean (sd), seeds won
out of 8:

| Condition  | vs LRU             | vs LFU            | vs rule           |
| ---------- | ------------------ | ----------------- | ----------------- |
| Stationary | +11.93 (0.19), 8/8 | +2.69 (0.38), 8/8 | +1.33 (0.12), 8/8 |
| Bursts     | +11.14 (0.30), 8/8 | +3.14 (0.41), 8/8 | +1.45 (0.18), 8/8 |

Hit rate over all requests (warm-up included), mean over 8 seeds, in %:

| Condition  | LRU   | LFU   | Rule  | Model | Model − LRU | Model − LFU | Model − rule |
| ---------- | ----- | ----- | ----- | ----- | ----------- | ----------- | ------------ |
| Stationary | 42.96 | 51.95 | 52.46 | 54.23 | +11.26      | +2.28       | +1.76        |
| Bursts     | 45.60 | 53.41 | 54.24 | 56.11 | +10.51      | +2.71       | +1.88        |

- Misses the model admits: 1.16% to 1.43% per run after warm-up (stationary
  1.20, 1.21, 1.41, 1.35, 1.31, 1.28, 1.39, 1.22; bursts 1.18, 1.16, 1.43,
  1.41, 1.31, 1.22, 1.27, 1.23). Bursts per run: 12, 11, 9, 13, 6, 15, 6, 6
  for seeds 1001 to 1008.
- Reproduction check on the last 12,000 requests of the training plan
  (seed 142, which the model never saw): LRU 46.22, LFU 53.62, rule 58.24,
  model 57.99, with the model admitting 0.58% of misses. Experiment 2
  reported 46.72 (LRU), 58.65 (rule) and 58.34 (model) on its own test
  rows. The order of the policies matches and the offline figures are 0.4
  to 0.5 points lower; the cause of that offset is not established.
- Run time: about 140 s for the 17 plans.
- Related raw files: `docs/raw-results/exp-03-offline-compare.json`
  (written by the tool itself: per-seed results, plan fingerprints and
  `code_version`) and `docs/raw-results/exp-03-offline-compare.txt`. The
  text file is the program output as printed in the terminal; the `/tmp`
  copy of it was lost, so it was transcribed from the terminal.

**One-line conclusion:** on independent seeds the model beats LRU by about
11 to 12 points, LFU by about 2.7 to 3.1 and the tuned one-feature rule by
about 1.3 to 1.5 points, winning in all 16 paired runs; its advantage over
the rule is about the same with and without bursts (the difference between
the two conditions is 0.12 points and was not tested), so no burst-specific
advantage is measured. The figures come from a simulation (no timing, TTL,
timeouts or fallbacks) of one configuration and one capacity, the simulator
has not been compared with a real LRU run, and the LFU simulator follows
`lfu.go` by reading it, not by a live comparison. The model admits 1.2% to
1.4% of misses on these seeds after warm-up against 0.58% on the last 20% of
the training plan; the reason has not been investigated.

**Note:** the open points about the simulator (never compared with a real
run, LFU followed from reading `lfu.go`) were examined for seed 1001 in
Experiment 4.

**Note:** a later scratch study (not logged: its code is not in the
repository) found a stronger simple baseline than the rule used above,
"admit when `frequency_10s` >= 2". The model's lead over the best simple
rule is therefore smaller than the 1.3 to 1.5 points reported here; see
"Short-Window Frequency Features Did Not Help the Admission Model
(Scratch Study)" in `architecture.md`, and Experiment 5, which repeats
this comparison on the formal seeds with that rule included.

---

## Experiment 4 — Offline simulator against real service runs

**Date:** 2026-11-19
**Commit hash:** d83c5e4242f12df0f027575d4c0ebb2dfa468aae — the
`code_version` printed by `compare_real.py`, on a clean working tree (no
`+dirty` suffix). The Go service, the ML service and the tools ran from
this commit.

**Parameters:**

- Posts: 5,000 in MongoDB (`post_ids_sha256`
  `08fd32d78b4d6ad273206a3772952be28428b7a5b1e0e570a7370cc828fc8203`)
- Four real runs, each on its own empty log file (`config.yaml`
  unchanged; settings by environment variable:
  `CACHEPILOT_CACHE_POLICY`, `CACHEPILOT_CACHE_CAPACITY=250`,
  `CACHEPILOT_LOGGING_PATH`): `lru` with bursts, `lfu` with bursts, `ml`
  without bursts, `ml` with bursts. `lru` and `lfu` without bursts were
  not run: that was decided before the LFU and `ml` results were known,
  because the two algorithms do not depend on bursts.
- Workload (all runs): `python zipfian_generator.py [--enable-burst] --seed
1001 --total-requests 20000 --requests-per-sec 100 --zipf-param 0.9
--output-root ../data/eval_runs/<run> --go-service-log-path
../data/eval_runs/<run>/service.jsonl`, default burst settings.
  `plan_sha256` without bursts
  `c211f3b624d0cdc74fc9c849251b3f464b4fbab005e43ee920254279d09f4a7a`;
  with bursts
  `8c2325455459654d3a16d5077c26234be15ae5535f164fbd5ca4af89e31a0a14`
  (3 bursts, 895 burst requests, 4.47% of the traffic). Both matched the
  hashes in the runs' `run_config.json`.
- `ml` runs: model `lightgbm-40b5939e`, admission threshold 0.25, ML
  service on the same machine, started once before the first `ml` run and
  left running for the second.
- Comparison: `python evaluation/compare_real.py --log
data/eval_runs/<run>/service.jsonl --policy <lru|lfu|ml> --seed 1001
[--burst] --run-config data/eval_runs/<run>/run_*/run_config.json`.
  The service's live log was used, after stopping the Go service.
- Raw request logs and the comparison JSON files are stored locally under
  `data/eval_runs/` (not in the repository).

**Raw result:**

- All four runs: 20,000 log records, 0 malformed lines, logged keys equal
  to the planned keys, `plan_sha256` match. The workload summaries of
  `lru` (bursts), `ml` (no bursts) and `ml` (bursts) reported 0 failed
  requests; the summary of the `lfu` run was not recorded (20,000 aligned
  log records leave no room for a failed request).
- `lru`, bursts: hit rate after warm-up real 45.27%, simulated 45.27%; over
  all requests 44.87% and 44.87%; hit/miss sequences identical over all
  20,000 requests. Client latency avg/p50/p95/p99 4.89 / 5.18 / 6.36 /
  6.88 ms.
- `lfu`, bursts: 53.99% and 53.99% after warm-up; 52.94% and 52.94% over
  all requests; identical.
- `ml`, no bursts: sources 10,258 `cache-hit`, 9,726 `lightgbm-40b5939e`,
  16 `fallback-lru` (16 of 9,742 misses, all within the first 21 requests;
  share after the first 100 requests 0.00%, valid). Simulation as
  `offline_compare.py` does it: real 53.09% against simulated 53.05% after
  warm-up, 51.29% against 51.17% over all requests; 29 of 20,000 requests
  differ (0.14%), the first at index 7 and 12 after warm-up (27 real hit /
  simulated miss, 2 the other way). Simulation with the logged timestamps
  and the real fallbacks: 53.09% and 53.09%, identical sequences. Client
  latency avg/p50/p95/p99 5.94 / 4.95 / 8.77 / 9.25 ms.
- `ml`, bursts: sources 10,584 `cache-hit`, 9,414 `lightgbm-40b5939e`, 2
  `fallback-lru` (2 of 9,416 misses, requests 7,490 and 7,491; share after
  the first 100 requests 0.02%, valid). Simulation as `offline_compare.py`
  does it: real 55.05% against simulated 55.03% after warm-up, 52.92%
  against 52.90% over all requests; 10 of 20,000 requests differ (0.05%),
  the first at index 11,411 and all after warm-up (7 real hit / simulated
  miss, 3 the other way). Simulation with the logged timestamps and the
  real fallbacks: 55.05% and 55.05%, identical sequences. Client latency
  avg/p50/p95/p99 5.90 / 4.90 / 8.76 / 9.20 ms.
- Follow-up scratch check on the same logs (code not in the repository, so
  not a formal result): for both `ml` runs, adding the real fallbacks to
  the simulated decisions gave 0 differing requests with simulated time
  and with logged time; without them, 29 and 10. None of the 10 differing
  keys of the bursty run was a key admitted by a fallback.
- Related raw files: `docs/raw-results/exp-04-lru_burst.txt`,
  `exp-04-lfu_burst.txt`, `exp-04-ml_stat.txt`, `exp-04-ml_burst.txt`
  (the program output of each comparison)

**One-line conclusion:** on seed 1001 with 20,000 requests and capacity
250, the simulator reproduces the real service's hit/miss sequence exactly
for LRU and LFU, and for the model once the real fallbacks are included
(29 and 10 requests differ without them, a hit-rate gap of 0.04 and 0.02
points after warm-up), so the offline comparisons in Experiment 3 are not
distorted by the simulator on these runs. The check covers one seed, one
run length, one capacity and one model. Identical sequences do not prove
that every model decision matched, latency, TTL and timeouts were not
examined, and why the cold-started `ml` run had 16 fallbacks while the
warm one had none in its first 100 requests was not investigated.

---

## Experiment 5 — Offline comparison with a 10-second frequency rule

**Date:** 2026-11-21
**Commit hash:** a1fa67b5272283cab7ba1ca5d73c28318efc862c — the `code_version` printed by the tool,
on a clean working tree (no `+dirty` suffix). An earlier run of the same
code before it was committed (`code_version` `77255a4…+dirty`) gave
identical figures apart from the elapsed-time column.

**Parameters:**

- Same as Experiment 3, with one added baseline: `python -u
evaluation/offline_compare.py --out data/eval/exp-05.json`, the ML
  service virtual environment, post ids and media sizes from
  `evaluation/fetch_media_sizes.py`. Posts: 5,000
  (`post_ids_sha256`
  `08fd32d78b4d6ad273206a3772952be28428b7a5b1e0e570a7370cc828fc8203`);
  model `lightgbm-40b5939e` (threshold 0.25, capacity 250); zipf_param
  0.9, 60,000 requests at 100 per second, seeds 1001 to 1008, each
  stationary and with bursts (`burst_share` 0.10); 2,500 requests of
  warm-up excluded from the primary figures.
- New baseline `rule10`: admit when `frequency_10s` >= k, where
  `frequency_10s` is the number of earlier requests of the key strictly
  newer than 10 s, with the same millisecond time convention as
  `frequency_1min`. `k` = 2, tuned on the training plan (seed 142,
  validation tail of the first 80%), never on an evaluated sequence.
  Validation hit rates for k from 1 to 12: 53.32, 56.51, 53.42, 47.15,
  43.94, 40.43, 38.67, 35.96, 33.72, 32.00, 31.24, 29.39. The 1-minute
  rule is unchanged (`k` = 6).
- The 10-second rule exists only offline: the Go tracker has no
  10-second window.
- Origin of the rule: a scratch study (seeds 1101 to 1108, code not in the
  repository) found that it beat the 1-minute rule. Seeds 1001 to 1008
  were already used in Experiment 3. The model is fixed and `k` is tuned
  only on the training plan, so this reuse does not tune anything on the
  evaluated sequences.
- Checks before the run (scratch code, not in the repository): the
  10-second counts were recomputed with a different algorithm and were
  equal on all 60,000 requests of seed 1001 (stationary and bursts), the
  60-second window equals `frequency_1min`, and the rule's hit rates on
  seed 1001 and the tuning by `k` were reproduced independently.
- Environment: Python with the versions pinned in
  `ml-service/requirements.txt`.

**Raw result:**

- Regression check: the figures for LRU, LFU, the 1-minute rule and the
  model are identical to Experiment 3 in every printed digit (per seed and
  summaries), as is the reproduction check on seed 142 except for the new
  rule.
- Hit rate after warm-up, mean over 8 seeds (sd in brackets), in %:

| Condition  | LRU          | LFU          | Rule (1 min) | Rule10 (10 s) | Model        |
| ---------- | ------------ | ------------ | ------------ | ------------- | ------------ |
| Stationary | 43.03 (0.31) | 52.26 (0.37) | 53.63 (0.26) | 54.24 (0.28)  | 54.96 (0.25) |
| Bursts     | 45.76 (1.00) | 53.76 (0.83) | 55.45 (0.78) | 56.29 (0.76)  | 56.90 (0.77) |

- Paired difference after warm-up, in points, mean (sd), seeds won out of
  8:

| Condition  | model − rule10    | rule10 − rule     | model − rule (Exp. 3) |
| ---------- | ----------------- | ----------------- | --------------------- |
| Stationary | +0.72 (0.12), 8/8 | +0.61 (0.16), 8/8 | +1.33 (0.12), 8/8     |
| Bursts     | +0.61 (0.09), 8/8 | +0.84 (0.17), 8/8 | +1.45 (0.18), 8/8     |

- Hit rate over all requests (warm-up included), mean over 8 seeds, in %:

| Condition  | LRU   | LFU   | Rule  | Rule10 | Model | Model − rule10 | Rule10 − rule |
| ---------- | ----- | ----- | ----- | ------ | ----- | -------------- | ------------- |
| Stationary | 42.96 | 51.95 | 52.46 | 53.45  | 54.23 | +0.77          | +0.99         |
| Bursts     | 45.60 | 53.41 | 54.24 | 55.45  | 56.11 | +0.66          | +1.21         |

- Reproduction check on the last 12,000 requests of the training plan
  (seed 142, which the model never saw): LRU 46.22, LFU 53.62, rule 58.24,
  rule10 57.18, model 57.99. Here rule10 is below both the 1-minute rule
  and the model, although it is ahead of the 1-minute rule in all 16
  evaluated runs; the cause was not examined.
- Run time: about 141 s for the 17 plans.
- Related raw files: `docs/raw-results/exp-05-offline-compare.txt` and
  `docs/raw-results/exp-05-offline-compare.json`

**One-line conclusion:** a 10-second frequency rule beats the 1-minute
rule by 0.61 points on stationary traffic and 0.84 under bursts, in all 16
runs, and the model's lead over this stronger rule is 0.72 and 0.61
points, also in all 16 runs, so Experiment 3's lead of 1.3 to 1.5 points
overstated the model's margin over the best simple one-feature rule by
about half, while its lead over LRU (about 11 to 12 points) and LFU (about
2.7 to 3.1) is unchanged; the lead over the 10-second rule is not larger
under bursts (the 0.11-point difference between the conditions was not
tested), so no burst-specific advantage of the model is measured. The
figures come from a simulation (no timing, TTL, timeouts or fallbacks) of
one configuration and one capacity; the 10-second rule is offline only,
its `k` is sensitive (validation hit rate 56.51% at `k` = 2 against 53.42%
at 3 and 53.32% at 1), and it did worse than the model and the 1-minute
rule on the single 120 s segment of the seed-142 reproduction check, which
was not examined further.

---

## Experiment 6 — Response time of the cache policies on the running service

**Date:** 2026-12-02
**Commit hash:** 40dafbad48bcb7424aada6c37cdf6a7b525ee30c — recorded as `git`
in all 15 `meta.json` files without a `+dirty` suffix, on a clean working
tree. The Go service, the ML service, the model and the tools ran from this
commit.

**Parameters:**

- Command: `python evaluation/run_latency.py --campaign
  data/latency_runs/exp06`, then `python evaluation/aggregate_latency.py
  data/latency_runs/exp06 --out data/latency_runs/exp06/report.json`, with
  the ML service virtual environment; the generator ran with
  `/usr/bin/python3`. Campaign settings and the run order are in
  `campaign.json`.
- Posts: 5,000 in MongoDB (`post_ids_sha256`
  `08fd32d78b4d6ad273206a3772952be28428b7a5b1e0e570a7370cc828fc8203`),
  MongoDB on the same machine.
- Policies: `none`, `lru`, `lfu`, `rule` (`rule_min_frequency` 6) and `ml`
  (model `lightgbm-40b5939e`, admission threshold 0.25); capacity 250 for
  all of them (`config.yaml` unchanged, settings by environment variable).
- Workload: stationary, `zipf_param` 0.9, 100 requests per second, 30,000
  requests per run, `--keep-alive`, seeds 1001, 1002 and 1003, so 15 runs.
  Every policy runs on the same plan within a seed. The `plan_sha256` of
  each run is in its `run_config.json` under `data/latency_runs/exp06/`.
- Measured window: the last 10,000 requests of each run; the first 20,000
  are warm-up, because admission policies need about 200 s to settle (see
  "The Frequency Rule Policy and the Slow Warm-Up of Admission Policies").
- Order: the policies of a seed run one after the other in a random order
  fixed by `--order-seed 7` (1001: rule, none, lfu, ml, lru; 1002: lru, lfu,
  none, ml, rule; 1003: lru, lfu, rule, ml, none). Every run starts a fresh
  Go service, and a fresh ML service for `ml`, with its own log. The state
  of the machine before and after each run is recorded in `meta.json` and
  was not changed.
- Server-side latency is the manager's time for the request (the `latency_ms`
  of the service log); client-side latency is the generator's. The server
  side is the primary measure, a choice made before the runs.
- Validity of a run (checked by `aggregate_latency.py`): all requests
  answered and logged, no malformed log lines, no failures, the Go service
  exited cleanly, client and server keys equal position by position, the
  achieved rate within 2% of the nominal one, expected sources for the
  policy, and for `ml` one `lightgbm-` model name and at most 1% of
  `fallback-lru` among the misses of the measured window.

**Expectation and decision bars (written before the official run):**

- Expectation (a hypothesis): on the local MongoDB, where a read takes about
  1 ms, the ML policy is slower than no cache, LRU, LFU and the in-process
  rule, because its decision adds time to every miss.
- The model counts as faster only if its server-side mean is below the means
  of `none` and of `lru` on each of the 3 seeds. Otherwise the result is
  recorded as "not faster on the local database".
- A run is invalid under the rules above, and an invalid run is repeated,
  not dropped.
- Origin of the expectation: it came from a throwaway pilot and from an
  earlier campaign of the same 15 runs on the same service code, which was
  run when the evaluation tools were not yet committed (so its `git` value
  ends in `+dirty`) and is therefore not the formal record. The bars were
  fixed after that campaign's result was known and before the official run,
  so the official run is a repeat, not an independent test of the
  expectation.

**Raw result:**

All 15 runs were valid after two were repeated (see Deviations). Mean over
the 3 seeds in the measured window, latencies in ms:

| policy | hit rate | client mean | client p95 | client p99 | server mean | server p95 | server p99 | read (fetch) | decision |
| ------ | -------- | ----------- | ---------- | ---------- | ----------- | ---------- | ---------- | ------------ | -------- |
| none   | 0.0%     | 3.62        | 5.38       | 6.22       | 0.949       | 1.425      | 1.617      | 0.909        | 0.000    |
| lru    | 43.5%    | 3.44        | 5.31       | 5.96       | 0.609       | 1.403      | 1.572      | 0.995        | 0.000    |
| lfu    | 52.8%    | 3.23        | 5.11       | 5.85       | 0.508       | 1.380      | 1.553      | 0.973        | 0.000    |
| rule   | 55.2%    | 3.65        | 4.97       | 5.31       | 0.572       | 1.428      | 1.522      | 1.083        | 0.019    |
| ml     | 55.5%    | 4.43        | 7.33       | 7.81       | 1.451       | 3.791      | 4.007      | 1.058        | 2.015    |

(`read` and `decision` are the mean MongoDB read and decision time on
misses.) Difference to `none` on the same seeds, negative is faster, with the
seeds on which the policy was faster out of 3:

| policy | server mean       | server p95        | client mean       | client p95        |
| ------ | ----------------- | ----------------- | ----------------- | ----------------- |
| lfu    | -0.441 ms, 3/3    | -0.044 ms         | -0.386 ms, 3/3    | -0.267 ms         |
| rule   | -0.377 ms, 3/3    | +0.003 ms         | +0.036 ms, 1/3    | -0.411 ms         |
| lru    | -0.340 ms, 3/3    | -0.022 ms         | -0.184 ms, 2/3    | -0.075 ms         |
| ml     | +0.502 ms, 0/3    | +2.366 ms         | +0.814 ms, 0/3    | +1.944 ms         |

- Against the bar: the model's server-side mean was above `none` on all 3
  seeds, so it is recorded as not faster on the local database. The same holds for
  the client side.
- The model's decision took 2.015 ms on average per miss, against 0.019 ms
  for the rule decided inside the Go process. The model's server-side p95 and
  p99 (3.79 and 4.01 ms) are well above the others (1.38 to 1.43 and 1.52 to
  1.62 ms).
- The client side minus the server side was 2.7 to 3.1 ms for every policy,
  so that part does not depend on the policy.
- Hit rates after warm-up are the real service's. They are close to the
  simulated figures of Experiments 3 and 5 for LRU, LFU and the model (a
  direct comparison was not made: window, seeds and warm-up differ). The
  model's hit rate is 0.3 points above the rule's; the difference was not
  tested over seeds.
- The shares of `fallback-lru` per run are not printed in the text report;
  every `ml` run passed the limit of 1% of the misses in the measured window.
- Derived from the measured parts, not a measurement: using each policy's
  own hit cost (0.05 to 0.07 ms), miss overhead and decision time, the model
  has a lower mean server-side latency than the other policy when the MongoDB
  read takes more than 1.69 ms (`none`), 7.77 ms (`lru`) or 34.2 ms (`lfu`).
  Against the rule the formula gives 229 ms, which is not meaningful: the two
  hit rates differ by about 0.3 points and the result is dominated by that
  small denominator. The measured read time in the `ml` runs was 1.06 ms. The
  predicted means reproduce the measured ones to within 0.001 ms, which checks
  the arithmetic, not the model.
- Comparison with the earlier campaign (same service code, tools not yet
  committed, 15 runs, order and seeds identical): the hit rates are
  identical to the printed digits (52.8, 43.5, 55.5, 55.2 and 0.0%), and the
  order of the policies is the same. Time-based figures differ with the state
  of the machine: server-side mean `none` 1.064 against 0.949 ms,
  `ml` minus `none` +0.469 against +0.502 ms, mean decision time of `ml`
  2.128 against 2.015 ms.
- Related raw files: `docs/raw-results/exp-06-latency-report.txt` (the
  aggregator's output) and `docs/raw-results/exp-06-latency-report.json`
  (written by the tool: per-group means, paired differences, the derived
  parts and the lists of valid, invalid and incomplete runs). Per-run logs
  are stored locally under `data/latency_runs/exp06/` (not in the
  repository).

**Deviations from the plan:**

- Two runs of the first pass (`lfu` and `ml`, seed 1001) were invalid: the
  achieved-rate check found a time span of -5,115 s and +5,715 s instead of
  300 s. In each run the wall-clock timestamps jump once by about 5,415 s
  (-5,415,452 ms in the `lfu` run at request 25,101; +5,415,473 ms in the
  `ml` run at request 12,857, a jump that is also in the service's own log).
  The monotonic run time was normal (303 and 306 s). The system clock was
  not synchronised (`System clock synchronized: no`); what moved it was not
  examined. The two runs were discarded (kept in `_discarded/`) and repeated
  after the other 13, so they ran last and not in their random position; the
  resumed runner used the same binary (hash check passed). The rate check was
  not changed.
- The `ml` and `rule` features are computed from the same timestamps, so a
  clock jump during a run of those policies may also have changed their
  window features. This was not examined for the discarded `ml` run, and no
  jump was found in the final runs because their rate checks passed.
- Not run: a bursty workload (outside the scope of this measurement; viral
  traffic is studied on the branch `viral-research`), a slower database, a
  second machine.

**One-line conclusion:** on the local MongoDB (a read of about 1 ms) the
model made the service slower than no cache by 0.50 ms on the server side
(all 3 seeds, bar not met), because each miss paid a 2.0 ms decision, while
LRU, LFU and the in-process rule were faster than no cache by 0.34, 0.44 and
0.38 ms; the model's hit rate was only about 0.3 points above the rule's.
From measured parts the model would pay off only if a MongoDB read took more
than about 1.7 ms against no cache, 7.8 ms against LRU and 34 ms against LFU
(derived, not measured, and unstable against the rule), and that
slower-database regime was not measured. The result is for one configuration
(5,000 posts, capacity 250, Zipf 0.9, stationary traffic), 3 seeds, a
sequential client at 100 requests per second and a local database.

**Note:** Experiment 7 repeats this campaign with a frequency gate in front
of the model call, which removed most of the model's decision cost.

---

## Experiment 7 — Response time of the ML policy with a frequency gate

**Date:** 2026-12-04
**Commit hash:** 8bc372852046d50454c429450d764d0a4ddf8b94 — recorded as `git`
in all 15 `meta.json` files without a `+dirty` suffix, on a clean working
tree. The Go service, the ML service, the model and the tools ran from this
commit.

**Parameters:**

- Command: `python evaluation/run_latency.py --campaign
  data/latency_runs/exp07 --ml-gate-min-frequency 5`, then `python
  evaluation/aggregate_latency.py data/latency_runs/exp07 --out
  data/latency_runs/exp07/report.json`, with the ML service virtual
  environment; the generator ran with `/usr/bin/python3`. Campaign settings
  and the run order are in `campaign.json`.
- Same as Experiment 6 in everything except the gate: 5,000 posts
  (`post_ids_sha256`
  `08fd32d78b4d6ad273206a3772952be28428b7a5b1e0e570a7370cc828fc8203`),
  local MongoDB, policies `none`, `lru`, `lfu`, `rule` (k = 6) and `ml`
  (model `lightgbm-40b5939e`, threshold 0.25), capacity 250, stationary
  workload, `zipf_param` 0.9, 100 requests per second, 30,000 requests per
  run, `--keep-alive`, seeds 1001 to 1003, `--order-seed 7` (the order of the
  policies inside each seed is the same as in Experiment 6), measured window
  the last 10,000 requests, and the same validity rules.
- Gate (`cache.ml_gate_min_frequency` = 5, given to the Go service for the
  `ml` runs only): a missed key requested fewer than 5 times in the last
  minute is rejected inside the Go process, without a call to the ML
  service (log source `ml-gate`); every other miss goes to the model as
  before. The value 5 comes from a scratch study on offline request
  sequences (seeds 1101 to 1108, not logged; see "A Frequency Gate in Front
  of the Model Call (Experiment 7)" in `architecture.md`).
- System clock synchronised: yes. It was not in Experiment 6. The state of
  the machine before and after each run is recorded in `meta.json` and was
  not changed.

**Expectation and decision bars (written before the official run):**

- Expectation (a calculation from the measured parts of Experiment 6 and the
  scratch study, not a measurement): a server-side mean of about 0.585 ms for
  the gated ML policy, close to the rule (0.572 ms in Experiment 6) and above
  LFU (0.508 ms), with a margin over LRU (0.609 ms) of only about 0.02 ms,
  which an extra millisecond per model call would remove.
- Bar: the ML policy counts as faster only if its server-side mean is below
  the means of `none` and of `lru` on each of the 3 seeds (the bar of
  Experiment 6, not moved). Every run must be valid, with at most 1% of
  `fallback-lru` among the misses of the measured window. That the ML policy
  does not beat the rule and LFU was named beforehand as the realistic
  outcome; it was not a bar.
- Origin: the expectation and the gate value come from Experiment 6 and the
  scratch study, and a 3,000-request throwaway pilot showed the gate working
  (2,026 of 2,095 misses rejected by the gate, a mean decision of 0.102 ms
  per miss). The official run is therefore not an independent test of the
  idea. The bars were fixed before the official run.

**Raw result:**

All 15 runs were valid on the first pass; no run was repeated. Mean over the
3 seeds in the measured window, latencies in ms:

| policy | hit rate | client mean | client p95 | client p99 | server mean | server p95 | server p99 | read (fetch) | decision |
| ------ | -------- | ----------- | ---------- | ---------- | ----------- | ---------- | ---------- | ------------ | -------- |
| none   | 0.0%     | 4.30        | 5.11       | 5.76       | 1.115       | 1.380      | 1.546      | 1.069        | 0.000    |
| lru    | 43.5%    | 3.90        | 5.06       | 5.67       | 0.682       | 1.379      | 1.537      | 1.113        | 0.000    |
| lfu    | 52.8%    | 3.72        | 5.07       | 5.73       | 0.576       | 1.385      | 1.538      | 1.106        | 0.000    |
| rule   | 55.2%    | 3.81        | 5.14       | 5.73       | 0.595       | 1.463      | 1.598      | 1.125        | 0.021    |
| ml     | 55.3%    | 3.84        | 5.20       | 6.85       | 0.624       | 1.479      | 3.511      | 1.127        | 0.088    |

Difference to `none` on the same seeds, negative is faster, with the seeds on
which the policy was faster out of 3:

| policy | server mean    | server p95 | client mean    | client p95 |
| ------ | -------------- | ---------- | -------------- | ---------- |
| lfu    | -0.539 ms, 3/3 | +0.005 ms  | -0.579 ms, 3/3 | -0.037 ms  |
| rule   | -0.520 ms, 3/3 | +0.083 ms  | -0.487 ms, 3/3 | +0.028 ms  |
| lru    | -0.434 ms, 3/3 | -0.001 ms  | -0.399 ms, 3/3 | -0.047 ms  |
| ml     | -0.491 ms, 3/3 | +0.099 ms  | -0.459 ms, 3/3 | +0.097 ms  |

The ML policy against each other policy on the same seeds (negative: the ML
policy is faster), with the seeds on which the ML policy was faster:

| against | server mean    | server p95 | client mean    | client p95 |
| ------- | -------------- | ---------- | -------------- | ---------- |
| none    | -0.491 ms, 3/3 | +0.099 ms  | -0.459 ms, 3/3 | +0.097 ms  |
| lru     | -0.058 ms, 3/3 | +0.100 ms  | -0.060 ms, 3/3 | +0.143 ms  |
| rule    | +0.029 ms, 0/3 | +0.016 ms  | +0.028 ms, 1/3 | +0.068 ms  |
| lfu     | +0.048 ms, 0/3 | +0.094 ms  | +0.119 ms, 0/3 | +0.133 ms  |

- Against the bar: the server-side mean of the ML policy was below `none` and
  below `lru` on all 3 seeds, so the bar is met. The margin over LRU is small
  (0.058 ms, about 8% of LRU's mean).
- The ML policy was slower than the rule and than LFU on the server side on
  all 3 seeds (0 of 3 faster), by 0.029 and 0.048 ms. LFU is the fastest
  policy in this campaign.
- The tail got worse, not better: server-side p99 3.51 ms against 1.54 to
  1.60 ms for the other policies, and the p95 is 0.10 ms above `none`. A
  derived reading (a calculation, not a measurement): a mean decision of
  0.088 ms per miss is consistent with about 3.5% of the misses still
  calling the model at 2.0 ms per call (0.019 ms for a gated miss assumed);
  the scratch study had predicted 2.4%. The share of misses that called the
  model was not counted from the logs.
- Decision time per miss fell from 2.015 ms (Experiment 6) to 0.088 ms. The
  hit rate of the ML policy was 55.3%, against 55.5% in Experiment 6 on the
  same seeds and plans (the other policies reproduced their Experiment 6 hit
  rates to the printed digits); the difference was not tested over seeds, and
  the scratch study had predicted 0.07 points below the full model.
- The absolute figures of `none` (1.115 ms against 0.949 ms) and `lru`
  (0.682 against 0.609 ms) are higher than in Experiment 6; the cause was not
  examined, so only differences inside one campaign are compared here, not
  absolute values across the two.
- The predicted server-side mean was 0.585 ms and 0.624 ms was measured; the
  gap of 0.04 ms was not examined.
- Derived from the measured parts, not a measurement: the ML policy has a
  lower mean server-side latency than no cache when a MongoDB read takes more
  than 0.13 ms, than LRU above 0.57 ms and than LFU above 2.64 ms; against the
  rule the formula gives 15.6 ms, which is not meaningful because the two hit
  rates differ by only about 0.1 points. The measured read time in the `ml`
  runs was 1.127 ms.
- The shares of `fallback-lru` per run are not printed in the text report;
  every `ml` run passed the limit of 1% of the misses in the measured window.
- Related raw files: `docs/raw-results/exp-07-latency-report.txt` (the
  aggregator's output) and `docs/raw-results/exp-07-latency-report.json`.
  Per-run logs are stored locally under `data/latency_runs/exp07/` (not in
  the repository).

**Deviations from the plan:** none. No run was invalid or repeated. Not run:
a bursty workload (outside the scope), a slower database, a second machine,
and a decision made off the response path.

**One-line conclusion:** with a frequency gate in front of the model call the
ML policy cut its decision cost from 2.0 to 0.09 ms per miss and became faster
than no cache (by 0.49 ms) and than LRU (by 0.06 ms) on the server side on all
3 seeds, so the bar is met, but it stayed 0.03 ms slower than the in-process
rule and 0.05 ms slower than LFU on all 3 seeds and its p99 (3.5 ms) is more
than twice that of the other policies; on the local database the ML policy
does not beat the best simple baselines. The result is for one gate value
chosen offline, one configuration (5,000 posts, capacity 250, Zipf 0.9,
stationary traffic), 3 seeds, a sequential client at 100 requests per second
and a local database.

**Note:** Experiment 8 repeats this campaign with cheaper per-request
work in the tracker policies and with the model decision moved off the
response path.

---

## Experiment 8 — Response time of the ML policy with cheaper per-request work and background decisions

**Date:** 2026-12-05
**Commit hash:** bb070ecd7be252a0b74ceec12118d463b5133ef0 — recorded as `git`
in all 15 `meta.json` files without a `+dirty` suffix, on a clean working
tree. The Go service, the ML service, the model and the tools ran from this
commit.

**Parameters:**

- Command: `python evaluation/run_latency.py --campaign
  data/latency_runs/exp08 --ml-gate-min-frequency 5 --ml-async-queue 256`,
  then `python evaluation/aggregate_latency.py data/latency_runs/exp08 --out
  data/latency_runs/exp08/report.json`, with the ML service virtual
  environment; the generator ran with `/usr/bin/python3`. Campaign settings
  and the run order are in `campaign.json`.
- Same as Experiment 7 in the workload and the protocol: 5,000 posts
  (`post_ids_sha256`
  `08fd32d78b4d6ad273206a3772952be28428b7a5b1e0e570a7370cc828fc8203`),
  local MongoDB, policies `none`, `lru`, `lfu`, `rule` (k = 6) and `ml`
  (model `lightgbm-40b5939e`, threshold 0.25, gate 5), capacity 250,
  stationary workload, `zipf_param` 0.9, 100 requests per second, 30,000
  requests per run, `--keep-alive`, seeds 1001 to 1003, `--order-seed 7` (the
  order of the policies inside each seed is the same as in Experiments 6 and
  7), measured window the last 10,000 requests, and the same validity rules.
  All five policies were run again with the new binary, because the changes
  below touch code that every policy runs.
- Changes since Experiment 7 (commits `9c681b7`, `62782d5`, `a7bed3d`,
  `6262dda`, `bb070ec`): the tracker finds the one-minute count by binary
  search; the post metadata is decoded once per request; in-process deciders
  (the rule and the gate) are answered before a timeout context is created;
  and, for the `ml` policy, the keys that pass the gate are decided by a
  background worker with a queue of 256 (`cache.ml_async_queue`), so the
  response does not wait for the model. See "Cheaper Per-Request Work in the
  Tracker and the Manager (Scratch Measurements)" and "Admission Decisions
  Off the Response Path (Experiment 8)" in `architecture.md`.
- The log line of a background decision is written by the worker, so the
  aggregator sorted the server log of the `ml` runs by timestamp before it
  compared it with the client log. The number of out-of-order lines in these
  runs was not counted (it was 0 in a 3,000-request pilot).
- System clock: synchronised (`yes`) before and after the campaign, by
  `ntpsec`, which had been started about eight minutes before the campaign
  began. The reference server's offset was 5.4 ms before and 23.9 ms after
  (jitter 81 and 163 ms); the after-snapshot was taken about one hour after
  the last run ended, so it says nothing about the time during the runs. The
  rate check passed in all 15 runs. The snapshots are stored locally as
  `data/latency_runs/exp08/ntp_before.txt` and `ntp_after.txt`. The state of
  the machine before and after each run is recorded in `meta.json` and was not
  changed.

**Expectation and decision bars (written before the official run):**

- Expectation (a calculation from the measured parts of Experiment 7 and of
  two scratch campaigns, not a measurement): with the decision off the
  response path and the tracker overhead reduced, the server-side mean of the
  ML policy falls to the level of the rule and below LFU. Before the second
  scratch campaign the expectation was only parity with LFU (0.517 against
  0.516 ms).
- Origin: two scratch campaigns on seed 1001 with the policies `lfu`, `rule`
  and `ml`, not logged (`data/scratch_pilot/step2`, after the tracker
  changes, and `data/scratch_pilot/step3`, after the background decision).
  Server-side mean of the ML policy minus LFU: +0.029 ms (step2) and -0.025
  ms (step3); minus the rule: -0.012 ms (step2) and +0.045 ms (step3), of
  which about 0.045 ms came from a measured MongoDB read that was 0.10 ms
  slower in the ML run than in the rule run. The expectation was formed after
  seeing the step3 result on the same code, so the official run is not an
  independent test of it. The bar was fixed before the official run.
- Bar: the server-side mean of the ML policy must be below those of `none`,
  `lru`, `rule` and `lfu` on each of the 3 seeds, every run valid, with at
  most 1% of `fallback-lru` among the misses of the measured window. A
  difference to the best baseline of less than about 0.02 ms is described as
  parity, whatever its sign. The noise level of 3 seeds had not been
  estimated.
- Named beforehand as the likely outcome: faster than `none`, `lru` and
  `lfu`, level with the rule, and the rule the one baseline the bar could
  fail on, because the model's hit-rate lead over the rule is only about 0.1
  to 0.4 points.

**Raw result:**

All 15 runs were valid on the first pass; no run was repeated. Mean over the
3 seeds in the measured window, latencies in ms:

| policy | hit rate | client mean | client p95 | client p99 | server mean | server p95 | server p99 | read (fetch) | decision |
| ------ | -------- | ----------- | ---------- | ---------- | ----------- | ---------- | ---------- | ------------ | -------- |
| none   | 0.0%     | 4.08        | 4.83       | 5.43       | 1.046       | 1.319      | 1.406      | 1.002        | 0.000    |
| lru    | 43.5%    | 3.76        | 4.83       | 5.13       | 0.656       | 1.325      | 1.393      | 1.070        | 0.000    |
| lfu    | 52.8%    | 3.61        | 4.81       | 5.07       | 0.554       | 1.326      | 1.412      | 1.062        | 0.000    |
| rule   | 55.2%    | 3.55        | 4.78       | 5.05       | 0.527       | 1.320      | 1.400      | 1.058        | 0.000    |
| ml     | 55.3%    | 3.62        | 4.79       | 4.95       | 0.530       | 1.310      | 1.381      | 1.067        | 0.000    |

The `decision` column is the time spent waiting for a decision on the
response path. It is 0 for the `ml` policy because the model is asked in the
background, so it cannot be compared with the 0.088 ms of Experiment 7.

Difference to `none` on the same seeds, negative is faster, with the seeds on
which the policy was faster out of 3:

| policy | server mean    | server p95 | client mean    | client p95 |
| ------ | -------------- | ---------- | -------------- | ---------- |
| lfu    | -0.492 ms, 3/3 | +0.007 ms  | -0.469 ms, 3/3 | -0.016 ms  |
| rule   | -0.519 ms, 3/3 | +0.002 ms  | -0.527 ms, 3/3 | -0.052 ms  |
| lru    | -0.390 ms, 3/3 | +0.007 ms  | -0.321 ms, 3/3 | -0.004 ms  |
| ml     | -0.516 ms, 3/3 | -0.009 ms  | -0.462 ms, 3/3 | -0.039 ms  |

The ML policy against each other policy on the same seeds (negative: the ML
policy is faster), with the seeds on which the ML policy was faster:

| against | server mean     | server p95 | client mean    | client p95 |
| ------- | --------------- | ---------- | -------------- | ---------- |
| none    | -0.516 ms, 3/3  | -0.009 ms  | -0.462 ms, 3/3 | -0.039 ms  |
| lru     | -0.126 ms, 3/3  | -0.015 ms  | -0.141 ms, 3/3 | -0.035 ms  |
| rule    | +0.003 ms, 2/3  | -0.010 ms  | +0.065 ms, 1/3 | +0.013 ms  |
| lfu     | -0.0235 ms, 3/3 | -0.016 ms  | +0.007 ms, 2/3 | -0.023 ms  |

- Against the bar: the server-side mean of the ML policy was below `none`,
  `lru` and `lfu` on all 3 seeds. Against the rule it was below on 2 of 3
  seeds and 0.003 ms above on average, which the parity rule classes as
  level. The bar as written (below all four on every seed) is therefore not
  met; the ML policy and the rule are level.
- The margin over LFU is 0.0235 ms, about 4% of LFU's mean and only slightly
  above the parity limit of 0.02 ms. The per-seed differences are in the
  raw report.
- The tail: the server-side p99 of the ML policy is 1.381 ms, against 1.393
  to 1.412 ms for the other policies, and it is the lowest p95 as well. The
  3.511 ms of Experiment 7 is gone. The differences between the policies at
  the tail are at most 0.03 ms and were not tested over seeds.
- Counted from the `ml` logs (whole runs, warm-up included): model decisions
  526, 518 and 517 (seeds 1001 to 1003), gate rejections 14,349, 14,357 and
  14,447, so about 3.5% of the misses called the model in each run (Experiment
  7 had estimated 3.5% from a calculation and not counted). No `ml` run had a
  `fallback-lru`.
- The hit rate of the ML policy was 55.3%, equal to Experiments 6 and 7 on the
  same seeds and plans, so the delayed admission did not change it at the
  printed precision. The other policies reproduced their Experiment 7 hit
  rates (43.5%, 52.8%, 55.2%).
- Client side: the client-side means of the ML policy (3.62 ms), the rule
  (3.55 ms) and LFU (3.61 ms) differ by less than the variation of the client
  side, which was not estimated; the server side is the primary measure. The
  ML policy was faster than LFU on 2 of 3 seeds (0.007 ms) and slower than the
  rule on 2 of 3 (0.065 ms) on the client side.
- Read time: the measured MongoDB read of the ML runs (1.067 ms) is within
  0.009 ms of the rule's (1.058 ms) and LFU's (1.062 ms) means, so in this
  campaign the ML-minus-rule difference is not explained by read time (it was
  in the scratch campaign step3).
- The absolute figures of `none` (1.046 ms) and `lru` (0.656 ms) differ from
  Experiment 7 (1.115 and 0.682 ms) and Experiment 6 (0.949 and 0.609 ms);
  only differences inside one campaign are compared.
- Derived from the measured parts, not a measurement: the ML policy has a
  lower mean server-side latency than LFU when a MongoDB read takes more than
  0.04 ms, than LRU above 0.01 ms and than no cache above 0.02 ms; against the
  rule the formula gives 0.54 ms, which is not meaningful because the two hit
  rates differ by only about 0.1 points. The small values arise because the
  per-hit and per-miss costs of these policies are almost equal and the ML
  policy has the higher hit rate. The measured read time of the `ml` runs was
  1.067 ms.
- Related raw files: `docs/raw-results/exp-08-latency-report.txt` (the
  aggregator's output) and `docs/raw-results/exp-08-latency-report.json`.
  Per-run logs are stored locally under `data/latency_runs/exp08/` (not in the
  repository).

**Deviations from the plan:** none. No run was invalid or repeated. Not run:
a bursty workload (outside the scope), a slower database, a second machine, a
request rate above 100 per second or concurrent clients (so the background
worker was not tested under load), and a longer run.

**One-line conclusion:** with cheaper per-request work and the model decision
made in the background, the server-side mean of the ML policy (0.530 ms) was
below no cache (1.046 ms), LRU (0.656 ms) and LFU (0.554 ms) on all 3 seeds and
level with the in-process rule (0.527 ms; faster on 2 of 3 seeds, 0.003 ms
slower on average), so the bar as written (below all four on every seed) is
not met against the rule, and its p99 fell from 3.5 ms (Experiment 7) to 1.38
ms, the level of the other policies. The result is for one configuration
(5,000 posts, capacity 250, Zipf 0.9, stationary traffic), 3 seeds, a
sequential client at 100 requests per second and a local database; the
model's hit-rate lead over the rule (about 0.1 points here) is too small to
separate the two.

---

## Experiment 9 — Response time of the ML policy with a slower database (a fixed 3 ms wait on every MongoDB read)

**Date:** 2026-12-07
**Commit hash:** bf37174ef5e348bf2059b0ae67b331dfe071ad29 — recorded as `git`
in all 15 `meta.json` files without a `+dirty` suffix, on a clean working
tree. The Go service, the ML service, the model and the tools ran from this
commit.

**Parameters:**

- Command: `python evaluation/run_latency.py --campaign
  data/latency_runs/exp09 --ml-gate-min-frequency 5 --ml-async-queue 256
  --read-delay-ms 3`, then `python evaluation/aggregate_latency.py
  data/latency_runs/exp09 --out data/latency_runs/exp09/report.json`, with the
  ML service virtual environment; the generator ran with `/usr/bin/python3`.
  Campaign settings (including `read_delay_ms: 3`) and the run order are in
  `campaign.json`.
- Same as Experiment 8 in the workload and the protocol: 5,000 posts
  (`post_ids_sha256`
  `08fd32d78b4d6ad273206a3772952be28428b7a5b1e0e570a7370cc828fc8203`),
  local MongoDB, policies `none`, `lru`, `lfu`, `rule` (k = 6) and `ml` (model
  `lightgbm-40b5939e`, threshold 0.25, gate 5, background decisions with a
  queue of 256), capacity 250, stationary workload, `zipf_param` 0.9, 100
  requests per second, 30,000 requests per run, `--keep-alive`, seeds 1001 to
  1003, `--order-seed 7` (the same order of policies inside each seed as in
  Experiments 6 to 8), measured window the last 10,000 requests, and the same
  validity rules.
- The one change: every read of MongoDB by the service waits a fixed 3 ms
  before it starts (`mongo.read_delay_ms`, set by
  `CACHEPILOT_MONGO_READ_DELAY_MS`; the wrapper is `DelayedFetcher`; the runner
  option is `--read-delay-ms`). It applies to all five policies, only to reads
  of MongoDB (misses), and is part of `fetch_ms` in the log. It is a constant,
  simulated read time with no network jitter. See "Response Time with a Slower
  Database (Experiment 9)" in `architecture.md`.
- A pilot of two runs of 3,000 requests (`none` and `ml`, seed 1001, not
  logged) showed a mean `fetch_ms` of 4.22 ms, a client-side mean of 6.93 ms
  for `none` and a client-side p99 of 9.4 to 9.5 ms against the 10 ms between
  requests, and no invalid run.
- System clock: synchronised (`yes`) before and after the campaign; the offsets
  are in the local files `data/latency_runs/exp09/ntp_before.txt` and
  `ntp_after.txt` and were not copied here. The after-snapshot was taken about
  39 minutes after the last run ended (from the terminal timestamps), so it
  says nothing about the time during the runs. The rate check passed in all 15
  runs. The state of the machine before and after each run is recorded in
  `meta.json` and was not changed.

**Expectation and decision bars (written before the official run):**

- Expectation (a calculation from the measured hit rates and server-side
  means of Experiment 8 with a 3 ms longer read, assuming the read time is the
  same for every policy; not a measurement): the server-side mean of the ML
  policy minus `none` about -2.2 ms, minus `lru` about -0.48 ms, minus `lfu`
  about -0.10 ms and minus the rule about 0.
- Bar: every run valid; the server-side mean of the ML policy below those of
  `none`, `lru` and `lfu` on each of the 3 seeds; the difference to the rule
  within 0.02 ms (parity, whatever its sign). The noise level of 3 seeds had
  not been estimated.
- Limit stated beforehand: only differences inside this campaign are compared,
  the wait is simulated and constant, and the experiment cannot show a lead of
  the ML policy over the rule (their hit rates differ by about 0.1 points).

**Raw result:**

All 15 runs were valid on the first pass; no run was repeated. Mean over the
3 seeds in the measured window, latencies in ms:

| policy | hit rate | client mean | client p95 | client p99 | server mean | server p95 | server p99 | read (fetch) | decision |
| ------ | -------- | ----------- | ---------- | ---------- | ----------- | ---------- | ---------- | ------------ | -------- |
| none   | 0.0%     | 7.47        | 8.97       | 9.57       | 4.399       | 4.853      | 5.136      | 4.351        | 0.000    |
| lru    | 43.5%    | 5.51        | 8.94       | 9.54       | 2.502       | 4.814      | 5.050      | 4.342        | 0.000    |
| lfu    | 52.8%    | 5.09        | 8.86       | 9.41       | 2.105       | 4.829      | 5.069      | 4.350        | 0.000    |
| rule   | 55.2%    | 5.01        | 8.29       | 8.70       | 2.026       | 4.741      | 4.909      | 4.399        | 0.000    |
| ml     | 55.3%    | 5.04        | 8.72       | 9.35       | 2.010       | 4.768      | 5.001      | 4.381        | 0.000    |

The `decision` column is the time spent waiting for a decision on the
response path; it is 0 for the `ml` policy because the model is asked in the
background.

The ML policy against each other policy on the same seeds (negative: the ML
policy is faster), with the seeds on which the ML policy was faster:

| against | server mean     | server p95 | client mean    | client p95 |
| ------- | --------------- | ---------- | -------------- | ---------- |
| none    | -2.389 ms, 3/3  | -0.085 ms  | -2.438 ms, 3/3 | -0.245 ms  |
| lru     | -0.492 ms, 3/3  | -0.046 ms  | -0.478 ms, 3/3 | -0.220 ms  |
| lfu     | -0.095 ms, 3/3  | -0.061 ms  | -0.058 ms, 2/3 | -0.138 ms  |
| rule    | -0.0155 ms, 2/3 | +0.027 ms  | +0.028 ms, 2/3 | +0.432 ms  |

- Against the bar: met. Every run was valid; the server-side mean of the ML
  policy was below `none`, `lru` and `lfu` on all 3 seeds, and 0.0155 ms below
  the rule (faster on 2 of 3 seeds), which is within the parity limit of 0.02
  ms.
- Against the calculation: measured -2.389, -0.492, -0.095 and -0.016 ms
  against the expected -2.2, -0.48, -0.10 and 0. The margin over LFU grew from
  0.0235 ms in Experiment 8 to 0.095 ms. The mean `fetch_ms` was 4.35 to 4.40
  ms against 1.00 to 1.07 ms in Experiment 8, so the wait added about 3.3 ms
  (a comparison between two campaigns, approximate), not exactly the 3 ms that
  was set; the extra 0.3 ms is probably timer resolution (not examined).
- Hit rates: 43.5%, 52.8%, 55.2% and 55.3%, the same as in Experiment 8 on the
  same seeds and plans.
- The tail: the server-side p99 of the ML policy (5.001 ms) is below `none`,
  `lru` and `lfu` (5.136, 5.050, 5.069 ms) and above the rule (4.909 ms); the
  p95 is 4.768 ms against 4.741 ms for the rule, and the client-side p95 is
  8.72 ms against 8.29 ms. In Experiment 8 the ML policy had the lowest p99;
  here the rule has. The differences are at most 0.1 ms on the server side,
  were not tested over seeds, and their cause was not examined (a hypothesis,
  not examined: the separate ML process competes for the same processor).
- Read time: the measured read of the ML runs (4.381 ms) is 0.018 ms below
  that of the rule (4.399 ms), which is most of the 0.0155 ms difference in the
  mean (derived; the hit-rate gap of 0.1 points explains only about 0.004 ms).
  So the small lead over the rule is not a result.
- Derived from the measured parts, not a measurement: the ML policy has a lower
  mean server-side latency than LFU when a MongoDB read takes more than 0.02
  ms, than LRU above 0.03 ms and than no cache above 0.01 ms; against the rule
  the formula gives 0.36 ms, which is not meaningful because the two hit rates
  differ by only about 0.1 points.
- Related raw files: `docs/raw-results/exp-09-latency-report.txt` (the
  aggregator's output), `exp-09-latency-report.json` and
  `exp-09-latency-references.txt` (the differences with `lru`, `rule` and
  `lfu` as reference). Per-run logs are stored locally under
  `data/latency_runs/exp09/` (not in the repository).

**Deviations from the plan:** none. No run was invalid or repeated. Not run: a
real network delay or a delay with jitter, a second wait value, a bursty
workload (outside the scope), a request rate above 100 per second or
concurrent clients, other capacities or skews, and a longer run. Two ideas that
were considered in the same session were not carried out: next-key prediction
(only a ceiling script was written, not run) and a concurrent load test.

**One-line conclusion:** with a fixed 3 ms wait added to every MongoDB read
(about 3.3 ms measured), the server-side mean of the ML policy (2.010 ms) was
below no cache (4.399 ms), LRU (2.502 ms) and LFU (2.105 ms) on all 3 seeds and
level with the in-process rule (2.026 ms; 0.0155 ms lower, faster on 2 of 3
seeds), so the bar is met, and the margin over LFU grew from 0.0235 ms to 0.095
ms as the calculation expected; the result is for one configuration (5,000
posts, capacity 250, Zipf 0.9, stationary traffic), 3 seeds, a sequential
client at 100 requests per second, a local database with a simulated constant
wait, and it does not separate the ML policy from the rule.

---

## Experiment 10 — Replication of Experiment 9 on new seeds (a fixed 3 ms wait on every MongoDB read)

**Date:** 2026-12-08
**Commit hash:** 54919447c18ec1df85827c54a733e32f8fb101bd — recorded as `git`
in all 15 `meta.json` files without a `+dirty` suffix. Since the commit of
Experiment 9 (`bf37174`) only documentation files changed, so the Go service,
the ML service, the model and the tools are the same as in Experiment 9.

**Parameters:**

- Command: `python evaluation/run_latency.py --campaign
  data/latency_runs/exp10 --seeds 1004 1005 1006 --ml-gate-min-frequency 5
  --ml-async-queue 256 --read-delay-ms 3`, then `python
  evaluation/aggregate_latency.py data/latency_runs/exp10 --out
  data/latency_runs/exp10/report.json` and the same tool with `--reference
  lru`, `rule` and `lfu`, with the ML service virtual environment; the
  generator ran with `/usr/bin/python3`. Campaign settings and the run order
  are in `campaign.json`.
- Identical to Experiment 9 in the workload, the policies, the model
  (`lightgbm-40b5939e`, threshold 0.25, gate 5, background decisions with a
  queue of 256), the 3 ms read wait, the capacity (250), `zipf_param` 0.9, 100
  requests per second, 30,000 requests per run, `--keep-alive`, the measured
  window (the last 10,000 requests), `--order-seed 7` and the validity rules.
  The one change: seeds 1004, 1005 and 1006 instead of 1001 to 1003. These
  seeds had not been used in a latency campaign before (they are among the
  offline evaluation seeds 1001 to 1008 and are not training seeds). The order
  of the policies inside a seed differs from Experiment 9 because the random
  order is drawn per seed: 1004 lfu, rule, none, ml, lru; 1005 ml, rule, none,
  lfu, lru; 1006 none, lfu, ml, rule, lru.
- Purpose: to see whether the direction and size of the differences of
  Experiment 9 repeat on seeds that were not used for it. It gives two
  campaign means per difference, not a per-seed estimate of the noise.
- Duration: 1 h 15 m 39.988 s (302 s per run, 304 s for `ml`).
- System clock: `System clock synchronized: yes` before the campaign (the
  selected time source had an offset of -7.3 ms and reach 377). At the check
  after it (about 1 to 2 minutes after the last run ended, from the terminal
  timestamps) it was `no`: the selected source had reach 1, a delay of about
  1,050 ms, and two sources showed `.STEP.`; the offsets were -180 to -257 ms
  with a jitter of about 300 ms, which is not reliable at such a delay. A
  later check, not stored in a file, still showed `no` with offsets of about
  222 to 245 ms. The state of the clock during the runs was not recorded. What
  was checked: the rate check (within 2% of 100 requests per second), the
  order of the keys and all other validity rules passed in all 15 runs, and in
  Experiment 6 a clock jump had made two runs invalid (it was caught by the
  rate check). This is indirect evidence, not proof; it is a limitation of
  this experiment, not a reason to discard it. The state of the machine before
  and after each run is in `meta.json` and was not changed. The service was
  not touched.

**Expectation and decision bars (written before the official run; also in the local file `data/latency_runs/exp10/bars.txt`):**

- Expectation (from Experiment 9, not a measurement): the server-side mean of
  the ML policy minus `none` about -2.4 ms, minus `lru` about -0.49 ms, minus
  `lfu` about -0.1 ms and minus the rule about 0.
- Bars: every run valid; the server-side mean of the ML policy below those of
  `none`, `lru` and `lfu` on each of the 3 seeds; the difference to the rule
  within 0.02 ms (parity, whatever its sign).
- Stated beforehand: if the bar against LFU is missed, the advantage of 0.095
  ms over LFU in Experiment 9 is reported as within the noise. Only
  differences inside one campaign are compared. A comparison of the
  differences of the two campaigns is an exploratory analysis and replaces no
  bar.

**Raw result:**

All 15 runs were valid on the first pass; no run was repeated. Mean over the 3
seeds in the measured window, latencies in ms:

| policy | hit rate | client mean | client p95 | client p99 | server mean | server p95 | server p99 | read (fetch) | decision |
| ------ | -------- | ----------- | ---------- | ---------- | ----------- | ---------- | ---------- | ------------ | -------- |
| none   | 0.0%     | 7.69        | 8.56       | 8.97       | 4.544       | 4.954      | 5.030      | 4.499        | 0.000    |
| lru    | 43.0%    | 5.76        | 8.55       | 8.88       | 2.640       | 4.957      | 5.028      | 4.543        | 0.000    |
| lfu    | 52.3%    | 5.32        | 8.51       | 8.80       | 2.216       | 4.940      | 5.025      | 4.532        | 0.000    |
| rule   | 54.5%    | 5.25        | 8.53       | 8.86       | 2.121       | 4.946      | 5.020      | 4.543        | 0.000    |
| ml     | 54.7%    | 5.25        | 8.53       | 8.83       | 2.111       | 4.939      | 5.019      | 4.544        | 0.000    |

The hit rates differ from those of Experiment 9 because the seeds, and so the
request plans, differ. The `decision` column is 0 for the `ml` policy because
the model is asked in the background.

The ML policy against each other policy on the same seeds (negative: the ML
policy is faster), with the seeds on which the ML policy was faster:

| against | server mean     | server p95 | client mean    | client p95 |
| ------- | --------------- | ---------- | -------------- | ---------- |
| none    | -2.4327 ms, 3/3 | -0.0147 ms | -2.433 ms, 3/3 | -0.031 ms  |
| lru     | -0.5284 ms, 3/3 | -0.0183 ms | -0.506 ms, 3/3 | -0.016 ms  |
| lfu     | -0.1049 ms, 3/3 | -0.0010 ms | -0.069 ms, 3/3 | +0.019 ms  |
| rule    | -0.0096 ms, 3/3 | -0.0073 ms | +0.008 ms, 1/3 | +0.007 ms  |

- Against the bars: all three met. Every run was valid; the server-side mean
  of the ML policy was below `none`, `lru` and `lfu` on all 3 seeds, and
  0.0096 ms below the rule, within the parity limit of 0.02 ms.
- Against the expectation: measured -2.433, -0.528, -0.105 and -0.0096 ms
  against the expected -2.4, -0.49, -0.1 and 0.
- Exploratory comparison with Experiment 9 (the differences of the two
  campaign means, server-side mean; a comparison between campaigns, not a
  bar): none -2.389 and -2.433 ms, lru -0.492 and -0.528 ms, lfu -0.095 and
  -0.105 ms, rule -0.0155 and -0.0096 ms. The two campaigns differ by 0.044,
  0.036, 0.010 and 0.006 ms. The advantage over LFU, which was the one close
  to the measurement noise, repeated.
- The rule: the ML policy was ahead of it by 0.0096 ms on the server side on 3
  of 3 seeds here (2 of 3 in Experiment 9), but on the client side on 1 of 3
  seeds (+0.008 ms), and the difference is below the parity limit. The
  measured read time of the ML runs (4.544 ms) and of the rule runs (4.543 ms)
  is the same here, so the difference is about what the hit-rate gap of about
  0.2 points explains (derived from rounded hit rates, about 0.2% of a 4.5 ms
  read, near 0.009 ms). Parity, not a result for the ML policy.
- The tail: the server-side p99 of all five policies is within 0.011 ms (5.019
  to 5.030 ms), and the ML policy has the lowest. The lower p99 of the rule in
  Experiment 9 (4.909 ms) did not repeat (here 5.020 ms); the cause of either
  was not examined.
- Absolute latencies are higher than in Experiment 9: the mean read 4.50 to
  4.54 ms against 4.34 to 4.40 ms, and `none` 4.544 ms against 4.399 ms on the
  server side. The cause was not examined (a comparison between two
  campaigns), which is why only differences inside one campaign are used.
- Derived from the measured parts, not a measurement: the ML policy has a
  lower mean server-side latency than LFU when a MongoDB read takes more than
  0.00 ms (rounded), than LRU above 0.03 ms and than no cache above 0.02 ms;
  against the rule the formula gives 0.21 ms, which is not meaningful because
  the two hit rates differ by only about 0.2 points.
- Related raw files: `docs/raw-results/exp-10-latency-report.txt` (the
  aggregator's output), `exp-10-latency-report.json` and
  `exp-10-latency-references.txt` (the differences with `lru`, `rule` and
  `lfu` as reference). Per-run logs and the clock snapshots are stored locally
  under `data/latency_runs/exp10/` (not in the repository).

**Deviations from the plan:** none in the protocol; no run was invalid or
repeated. One limitation: the clock check after the campaign reported the
clock as not synchronised (see Parameters). Not run: a real network delay or a
delay with jitter, a second wait value, a bursty workload (outside the scope),
a request rate above 100 per second or concurrent clients, other capacities or
skews, and a per-seed noise estimate (only two campaign means exist per
difference).

**One-line conclusion:** on seeds 1004 to 1006 with the same fixed 3 ms wait,
the server-side mean of the ML policy (2.111 ms) was below no cache (4.544
ms), LRU (2.640 ms) and LFU (2.216 ms) on all 3 seeds and level with the
in-process rule (2.121 ms; 0.0096 ms lower), so all bars are met and the
differences repeat those of Experiment 9 within 0.05 ms; the result is still
for one configuration, a sequential client, a simulated constant wait, and it
does not separate the ML policy from the rule; the clock was not synchronised
at the check after the campaign and its state during the runs is unknown.

---

## Experiment 11 — Offline comparison with a warm-up of 20,000 requests (stationary and burst workloads)

**Date:** 2026-12-08
**Commit hash:** 7a2de9fff3086c7647d5459c957c1bd5251bffe8 — printed as
`code_version` by the tool, without a `+dirty` suffix (the working tree was
clean).

**Parameters:**

- Command: `python evaluation/offline_compare.py --warmup 20000 --out
  data/eval_runs/offline_w20000.json`, with the ML service virtual
  environment. About 2.5 minutes (the last seed finished at 146 s).
- Same as Experiment 3 except the warm-up: seeds 1001 to 1008, 60,000 requests
  per sequence, 100 requests per second, Zipf 0.9, 5,000 posts
  (`post_ids_sha256`
  `08fd32d78b4d6ad273206a3772952be28428b7a5b1e0e570a7370cc828fc8203`),
  capacity 250, model `lightgbm-40b5939e` (threshold 0.25), each seed once
  stationary and once with bursts (burst rate 1/60 per second, burst share
  0.10, duration 30 s, minimum idle 10 s; 12, 11, 9, 13, 6, 15, 6 and 6
  bursts), the 1-minute rule k = 6 and the 10-second rule k = 2 tuned on seed
  142. Hit rates are counted after the first 20,000 requests (the warm-up of
  the latency experiments) and, beside it, over all requests. The model alone
  is simulated, without the gate.
- Purpose: in Experiment 3 (warm-up 2,500) the model was ahead of the rule by
  1.33 points without bursts and 1.45 points with bursts, mostly in the slow
  warm-up of the rule. This run asks whether the model has an advantage over
  the rule with bursts in the steady state.

**Expectation and decision bar (written before the run):**

- Expectation: a lead of about 0.1 to 0.4 points in both conditions, like the
  stationary lead measured on the real service and in the stronger-baselines
  study (0.2 points).
- Bar: with bursts, after the warm-up of 20,000 requests, the model minus the
  1-minute rule at least 0.5 points on at least 6 of the 8 seeds. If it is
  missed, no burst-specific advantage is recorded and no latency campaign with
  bursts is run.

**Raw result:**

Hit rate after the warm-up of 20,000 requests, mean over 8 seeds, and the
model minus each policy (points; seeds on which the model was ahead):

| policy | stationary | model minus it | burst | model minus it |
| ------ | ---------- | -------------- | ----- | -------------- |
| lru    | 43.07%     | +12.63, 8/8    | 45.74% | +11.83, 8/8   |
| lfu    | 52.50%     | +3.20, 8/8     | 53.64% | +3.93, 8/8    |
| rule   | 55.59%     | +0.11, 6/8     | 57.33% | +0.24, 7/8    |
| rule10 | 55.10%     | +0.60, 8/8     | 57.16% | +0.41, 8/8    |
| model  | 55.70%     |                | 57.57% |               |

Over all requests (no warm-up excluded): stationary lru 42.96%, lfu 51.95%,
rule 52.46%, rule10 53.45%, model 54.23% (the model minus the rule +1.76, 8/8,
minus rule10 +0.77); with bursts lru 45.60%, lfu 53.41%, rule 54.24%, rule10
55.45%, model 56.11% (minus the rule +1.88, 8/8, minus rule10 +0.66). The
reproduction check on seed 142 (last 12,000 requests, which the model never
saw): lru 46.22%, lfu 53.62%, rule 58.24%, rule10 57.18%, model 57.99%.

- Against the bar: **missed.** With bursts the model's lead over the rule was
  +0.24 points on average (sd 0.20); per seed (from the rounded hit rates)
  +0.17, +0.32, -0.15, +0.31, +0.17, +0.42, +0.16 and +0.50, so at least 0.5
  points on 1 of 8 seeds (borderline) against the 6 required.
- Against the expectation: +0.24 and +0.11 points, inside the expected 0.1 to
  0.4.
- Bursts against no bursts: the lead over the rule is 0.13 points larger with
  bursts (0.24 against 0.11; derived, not tested). The lead over rule10 is
  smaller with bursts (+0.41 against +0.60). In the steady state the 10-second
  rule is below the 1-minute rule (-0.17 with bursts, -0.49 without), while
  over all requests it is above it (+1.21 and +0.99): it warms up faster.
- Derived: 0.24 points of hit rate is about 0.01 ms of server-side latency at
  a read of about 4.5 ms (the 3 ms wait of Experiments 9 and 10) and about
  0.003 ms at the local read of about 1.07 ms, both below the parity limit of
  0.02 ms, so a latency campaign with bursts would not separate the two.
- Related raw files: `docs/raw-results/exp-11-offline-w20000.txt` and
  `exp-11-offline-w20000.json`.

**Deviations from the plan:** none. Not run: other burst shares, durations or
rates, other capacities or skews, the gate (the model alone is simulated), a
latency campaign with bursts (not justified by the derived 0.01 ms), and a
per-seed noise estimate of the lead.

**One-line conclusion:** with bursts and after a warm-up of 20,000 requests
the model's hit rate (57.57%) was 0.24 points above the 1-minute rule (57.33%,
ahead on 7 of 8 seeds) and 0.11 points above it without bursts (55.70% against
55.59%), so the bar of 0.5 points was missed and the model has no
burst-specific advantage over the rule; the result is a hit-rate simulation of
one burst configuration.

<!-- Add real experiments here going forward -->
