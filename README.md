# CachePilot

CachePilot is a caching layer in front of MongoDB. A machine-learning model decides
**which keys to admit into the cache**, and the system is measured primarily on
**response time** (mean, p95, p99) on the running service. Hit rate is reported as a
supporting metric.

The ML admission policy is compared with LRU, LFU, a no-cache baseline and a simple
frequency rule ("admit a missed key if it was requested at least `k` times in the last
minute"). Several offline studies also include SLRU, 2Q, ARC and W-TinyLFU.

## Headline findings

- The ML policy has a clearly higher hit rate than LRU and LFU, and than SLRU, 2Q, ARC
  and W-TinyLFU in the simulation study.
- On the running service it is faster than no cache, LRU and LFU, and **level with the
  simple frequency rule** (differences below 0.02 ms are treated as parity).
- The model does **not** beat the simple frequency rule by a meaningful margin. This was
  checked from several angles (see [Results](#results) and [Limitations](#limitations)).
- A model that chooses eviction victims beat every simple policy on real public cache
  traces in hit-rate simulation, but this was not reproduced on synthetic workloads and
  is not implemented in the service.

## Architecture

```
workload-generator --HTTP GET /get?key=--> go-cache-service --> MongoDB (posts)
                                              |   |
                                              |   +-- policy "ml": optional frequency gate, then gRPC Decide(features) --> ml-service
                                              |       policy "rule": in-process decision, no gRPC
                                              +-- JSONL request log (one line per request)
                                                          |
                data-pipeline: build_dataset -> labeling -> time_split --> train.py --> model (loaded by ml-service)
evaluation/: offline simulation, simulator-vs-real comparison, latency campaign runner and aggregator
```

| Policy | Storage | Who decides admission |
| --- | --- | --- |
| `none` | stores nothing | nobody, every request reads MongoDB |
| `lru` | LRU | admit everything |
| `lfu` | LFU | admit everything |
| `rule` | LRU | in-process rule on `frequency_1min` |
| `ml` | LRU | optional gate, then a LightGBM model behind gRPC (8 ms timeout, falls back to admit) |

The model only controls admission. Admitted keys never expire (`ttl_ms = 0`) and no policy
chooses eviction victims.

## Repository layout

| Path | Contents |
| --- | --- |
| `go-cache-service/` | Go service: HTTP API, five policies, per-key feature tracker, JSONL logger, MongoDB client |
| `ml-service/` | Python gRPC server, LightGBM training and inference code |
| `proto/` | `cache_decision.proto` (generated stubs for both languages are committed) |
| `workload-generator/` | Deterministic Zipfian workload plans (optional bursts) and an HTTP load generator |
| `data-pipeline/` | Raw logs to features, labels and a time-based train/test split |
| `evaluation/` | Offline comparison, simulator-vs-real comparison, latency campaign runner and aggregator |
| `scripts/` | `seed_posts.py` (seeds MongoDB with posts) |
| `docs/` | Design decisions, rejected alternatives, experiment log, glossary, raw results |

## Getting started

Prerequisites: Go (see `go-cache-service/go.mod`), Python 3.11, a local MongoDB.

```sh
# Go service: format, build, vet, test (run inside go-cache-service/)
cd go-cache-service
gofmt -l .
go build ./... && go vet ./... && go test ./... -count=1
cd ..

# ML service dependencies (pinned in ml-service/requirements.txt)
python3 -m venv ~/cachepilot-venv
. ~/cachepilot-venv/bin/activate
pip install -r ml-service/requirements.txt
```

Seed MongoDB (`scripts/seed_posts.py` needs `pymongo`; `--count` sets the number of posts,
`--wipe` clears the collection first). Re-seeding changes post ids and therefore the
reproducibility fingerprint of the evaluation data.

Run one policy by hand, using environment variables rather than editing `config.yaml`:

```sh
# terminal 1, only for policy ml
cd ml-service && python server/grpc_server.py

# terminal 2
cd go-cache-service
CACHEPILOT_CACHE_POLICY=ml \
CACHEPILOT_CACHE_ML_GATE_MIN_FREQUENCY=5 \
CACHEPILOT_CACHE_ML_ASYNC_QUEUE=256 \
CACHEPILOT_CACHE_CAPACITY=250 \
CACHEPILOT_LOGGING_PATH=../data/run/service.jsonl \
go run ./cmd/server

# terminal 3 (needs requests and pymongo)
cd workload-generator
python3 zipfian_generator.py --keep-alive --seed 1001 --total-requests 20000 \
  --requests-per-sec 100 --zipf-param 0.9 --output-root ../data/run \
  --go-service-log-path ../data/run/service.jsonl
```

Stop the Go service first (SIGINT) so the logger flushes, then the ML service.

Configuration environment variables include `CACHEPILOT_SERVER_PORT`,
`CACHEPILOT_MONGO_URI`, `CACHEPILOT_MONGO_DB`, `CACHEPILOT_MONGO_READ_DELAY_MS`,
`CACHEPILOT_CACHE_POLICY`, `CACHEPILOT_CACHE_CAPACITY`, `CACHEPILOT_CACHE_RULE_MIN_FREQUENCY`,
`CACHEPILOT_CACHE_ML_GATE_MIN_FREQUENCY`, `CACHEPILOT_CACHE_ML_ASYNC_QUEUE`,
`CACHEPILOT_MLSERVICE_GRPC_ADDR`, `CACHEPILOT_MLSERVICE_TIMEOUT_MS` and `CACHEPILOT_LOGGING_PATH`.

### Training the model

The trained model is not committed (`ml-service/model/artifacts/` is git-ignored), so
policy `ml` needs one training pass first.

1. **Record a raw request log.** Seed MongoDB, start the Go service with policy
   `lru`, and run the workload generator with `--output-root ../data/raw_logs` and
   `--go-service-log-path` pointing at the service's log file (see above). The
   generator copies the service log into `data/raw_logs/run_*/service.jsonl`, the
   location `build_dataset.py` reads by default. The current model was trained on a
   60,000-request run with bursts enabled (`--enable-burst`, seed 142);
   `docs/experiment-log.md` (Experiment 2) has the details.
2. **Build features, labels and the time split** from `data-pipeline/`:

   ```sh
   cd data-pipeline
   python build_dataset.py --logs "../data/raw_logs/run_*/service.jsonl"
   python labeling.py --capacity 250
   python time_split.py
   ```

   `build_dataset.py` reads `media_size_kb` from MongoDB, so it needs `pymongo` and
   the seeded database; `labeling.py` and `time_split.py` need only pandas, numpy and
   pyarrow. `pipeline.py` chains the three scripts with default paths under `data/`
   and a single interpreter, so use it only when one environment has all the
   dependencies. The outputs are `features.parquet`, `labeled.parquet`,
   `train.parquet` and `test.parquet` in `data/datasets/`; `--capacity` must match the
   cache capacity the model is trained for.
3. **Train the model** from `ml-service/model/`:

   ```sh
   cd ml-service/model
   python train.py
   ```

   Defaults: validation fraction 0.15, learning rate 0.05, 15 leaves, 50 minimum child
   samples, output `artifacts/model.txt` (see `python train.py --help`). The admission
   threshold is chosen by simulated hit rate on the validation period.
4. **Check inference parity** (single-request and batch scoring must agree):

   ```sh
   python check_inference.py
   ```

   The ML service reads the model from the `model_path` in `ml-service/config.yaml`.
5. **For `evaluation/offline_compare.py`**, also create the media-size file once, with a
   seeded MongoDB: `python evaluation/fetch_media_sizes.py` (needs `pymongo` and
   `requests`; it writes `data/eval/media_sizes.json`).

### Offline comparison and latency campaigns

```sh
# offline comparison of the trained model against the baselines (about 2.5 minutes)
python evaluation/offline_compare.py --warmup 20000 --out data/eval_runs/offline_w20000.json

# latency campaign: 5 policies x 3 seeds x 30,000 requests (about 76 minutes)
python evaluation/run_latency.py --campaign data/latency_runs/my_campaign \
  --ml-gate-min-frequency 5 --ml-async-queue 256 --read-delay-ms 3
python evaluation/aggregate_latency.py data/latency_runs/my_campaign
```

Run campaigns on an otherwise idle machine with a synchronised clock; the tools record the
machine state before and after but never change it. Latencies are only comparable inside one
campaign.

## Results

Latency numbers are server-side means in milliseconds, averaged over 3 seeds, measured on the
running service (30,000 requests per run, the last 10,000 counted, 100 requests per second,
Zipf 0.9, 5,000 posts, capacity 250). Experiment 9 adds a fixed 3 ms wait to every MongoDB
read to emulate a slower database; Experiment 10 repeats it on new seeds.

| Policy | Hit rate (Exp. 9) | Server mean (Exp. 9) | Server mean (Exp. 10) |
| --- | --- | --- | --- |
| none | 0.0% | 4.399 | 4.544 |
| lru | 43.5% | 2.502 | 2.640 |
| lfu | 52.8% | 2.105 | 2.216 |
| rule | 55.2% | 2.026 | 2.121 |
| **ml** | 55.3% | **2.010** | **2.111** |

ML minus the other policy in Experiment 10: none -2.43 ms, LRU -0.53 ms, LFU -0.10 ms
(faster on all 3 seeds each), rule -0.0096 ms (parity). Without the added wait (Experiment 8,
local MongoDB reads of about 1 ms) the ML policy is faster than no cache (-0.52 ms), LRU
(-0.13 ms) and LFU (-0.02 ms) and level with the rule (+0.003 ms).

A fully synchronous model call on every miss (Experiment 6) made the service 0.50 ms
**slower** than no cache. Making it fast needed a frequency gate that rejects most keys
in-process, a cheaper per-request feature tracker, and background decisions.

Summary of the claims and their evidence:

| Claim | Verdict |
| --- | --- |
| A. ML admission has a higher hit rate than LRU and LFU | Supported (also against SLRU, 2Q, ARC, W-TinyLFU in simulation) |
| B. The model beats the best simple rule by a meaningful margin | Not supported |
| C. Response time on the running service improves | Supported against none, LRU, LFU; parity with the rule |
| D. A model that chooses eviction victims beats simple policies | Supported only on real traces in hit-rate simulation |

Why B is not supported: on the stationary workload a ceiling calculation leaves at most about
1.5 hit-rate points for any policy without foresight; the model's lead over the rule is
0.1 to 0.4 points on the service and 0.2 points against stronger baselines; across 11
synthetic regimes the retrained model captured only about 9% to 11% of the available room;
with bursts the lead was 0.24 points; on real traces the admission lead was 0.00 to 0.97 points.

Full details, parameters, commit hashes and raw outputs are in `docs/experiment-log.md`,
`docs/architecture.md` and `docs/raw-results/`.

## Limitations

- One service configuration (5,000 posts, capacity 250, Zipf 0.9, one model) on one machine;
  two latency campaigns of 3 seeds each agree within 0.05 ms, but no per-seed noise estimate
  over many seeds was made.
- The slower-database regime uses a constant simulated wait with no network jitter and a
  sequential client; concurrent open-loop traffic was not measured.
- The training label is a proxy; the useful policy admits only about 0.5% to 1.4% of misses.
- All real-trace, synthetic-workload, baseline, regime, burst and eviction studies are
  hit-rate simulations. They ignore TTL, writes, value sizes (capacity counts objects) and
  real timing. The real-trace studies hash-sample keys from the first 20 million reads of
  public traces; the sampling salts are not independent traces.
- Learned eviction is not implemented in the service, its cost was not measured, and its
  lead on real traces was not reproduced on any synthetic workload tried; the cause is not
  identified.
- Those scratch studies are documented in `docs/` but their scripts are not part of this
  repository.
- TTL is not model-driven.

## Documentation

- `docs/architecture.md`: decisions (problem, decision, reasoning, trade-offs).
- `docs/rejected-alternatives.md`: what was considered and why it was rejected.
- `docs/experiment-log.md`: formal experiments with bars fixed before each run.
- `docs/glossary.md`: one-line reasons for technical decisions.
- `docs/raw-results/`: raw outputs of experiments and studies.

## License

See [LICENSE](LICENSE).
