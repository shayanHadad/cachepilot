# CachePilot — Architecture Decisions

This document records the important design decisions of the project
and the reasoning behind each one, for anyone maintaining or
extending the system.

---

## JSONL Logging: Why, and Its Limitations

### Decision

Raw request logs (`internal/logger`) are written as a plain-text
JSON Lines (`.jsonl`) file — not a separate database, not a message
queue, and not a centralized logging system.
Writing is asynchronous and non-blocking (using a drop-on-full
strategy instead of blocking the main response path when the
internal buffer fills up).
Each record's timestamp is Unix milliseconds (`int64`), the same
convention used for post timestamps (see "Post serialization" below),
so Go and Python read it identically.

### Why this is the right choice for this project

1. **Simplicity and transparency** — a human-readable text file that
   works with simple tools (`cat`, `less`, direct processing with
   pandas), with no need to stand up extra infrastructure.
2. **Full decoupling of producer and consumer** — the Go service has
   no awareness of the final consumer (the data pipeline / ML model
   training); it just records. This decoupling means the downstream
   processing pipeline can be completely changed later without
   touching the main service.
3. **Fits the batch/offline training architecture** — since model
   training happens offline and periodically (not via online
   learning), the model doesn't need real-time data; reading the file
   periodically is entirely sufficient.

### Limitations in a real production system

This decision is appropriate for the scale of this project, but it
has a few known limitations that should be accepted knowingly:

1. **No strong durability** — if the service crashes mid-write, a
   partial JSON line may be left in the file. Production systems
   typically use a message queue (Kafka, Redis Streams) with stronger
   durability guarantees.
2. **Limited scalability** — a single file on a single disk can
   itself become a bottleneck under very high request volume. A
   scalable solution usually involves file rotation plus centralized
   collection (e.g. Kafka → S3, or an ELK stack).
3. **No central schema enforcement** — since raw JSON is written
   directly, changing the `LogEntry` format in the future means old
   and new files have different formats. Production systems use a
   schema registry (e.g. Avro/Protobuf with schema versioning) to
   handle this.
4. **Data loss under heavy load** — the drop-on-full strategy means
   that under very heavy load, some log records are lost (rather than
   blocking). This is acceptable for analytics/model-training metrics
   (and was a deliberate choice to keep the main response path fast),
   but would never be acceptable for, say, a financial transaction
   log. The `Logger.Dropped()` counter exists specifically so this
   rate can be measured and reported rather than hidden.

   > **Update:** nothing reads `Dropped()` or `WriteErrors()` yet:
   > `main.go` closes the logger without reporting either, so a run
   > that lost records would look the same as a clean one. In a check
   > of two 9,000-request runs the live log held all 18,000 records, so
   > nothing was dropped there; the shorter per-run snapshots are
   > explained in "Workload Generator: Bounded Zipf Sampling, Burst
   > Toggle and Per-Run Output".

### Conclusion

This decision was made knowingly, with awareness of its trade-offs,
not out of unfamiliarity with production-grade solutions. For the
goal of this project (comparing cache eviction policies, not building
an industrial logging system), the simplicity of JSONL is worth more
than the scalability/durability of a message queue.

## Post serialization: typed conversion instead of direct map marshaling

**Decision:** When reading a post document from MongoDB, decode it into
a typed struct that mirrors the BSON shape, then explicitly convert
that into a second struct built from plain JSON-friendly types before
marshaling. Do not decode into a generic map and marshal that map
directly.

**Why:**

Decoding into a generic map (`map[string]interface{}`) and marshaling
it directly looks correct but is not: MongoDB's driver types for `_id`
and date fields implement their own `MarshalJSON`, which produces
MongoDB's Extended JSON format instead of plain JSON — e.g. an object
id becomes `{"$oid": "..."}` rather than a plain hex string, and a
timestamp becomes `{"$date": <ms>}` rather than a plain number. Since
both types satisfy Go's `json.Marshaler` interface, the standard
library defers to their custom encoding with no error or warning, so
the generic-map approach fails silently — the bug only surfaces
downstream, when a consumer expects a scalar field and receives a
nested object instead.

The fix is a two-struct pattern: one struct decodes the raw BSON
(using the driver's real types), a second struct holds only plain Go
types (`string`, `int64`, etc.), and an explicit field-by-field
conversion sits between them. This guarantees the JSON that actually
gets cached and logged uses plain, predictable types, regardless of
what the underlying driver's default JSON encoding would have done.

**Timestamp representation:** post timestamps are serialized as
Unix milliseconds (`int64`), not an RFC3339 string, for consistency
with the existing logging timestamp convention — see the JSONL
logging entry above. This avoids ambiguity across the Go/Python
process boundary and keeps timestamp handling uniform across every
component that reads these values (cache layer, offline data
pipeline, feature engineering).

**Trade-off:** this pattern requires keeping two structs in sync
whenever the document schema changes (one field addition means
touching both the BSON-decode struct and the JSON-output struct). This
is an accepted cost in exchange for the serialized output being
explicit and independent of any driver-level default encoding.

---

## Deriving `query_type` at the Serialization Boundary

### Decision

`query_type` ("text_post" vs "media_post") is computed once, inside
the MongoDB read path (`internal/store`), and included directly in
the JSON that gets cached, logged, and passed to the ML decision
service — rather than being recomputed independently by each
consumer.

### Why

`query_type` is a derived field, not something stored in MongoDB
(see the domain model decision: it comes from `media_size_kb == 0`).
Multiple components need it — the request logger, the ML feature
set, potentially the offline data pipeline — and if each computed it
separately from raw post data, a future change to the classification
rule would require updating every call site in lockstep, with no
compiler error if one were missed. Computing it once at the point
where the raw MongoDB document is first read, and carrying it as a
plain field in the serialized JSON from then on, means every
downstream consumer reads the same value instead of re-deriving it.

---

## Per-Key Access Tracking (`internal/features`)

### Decision

A dedicated package maintains a short (five-minute) sliding window of
access timestamps per key, decoupled from both the cache and the ML
transport layer, and exposes a single `Observe(key, timestamp)` call
that returns the current frequency/recency/inter-arrival statistics
for that key.

### Why

The ML decision service needs time-windowed features
(`frequency_1min`, `frequency_5min`, `recency_sec`,
`inter_arrival_avg`) on every cache-miss. Computing these requires
retaining a short history of recent accesses per key somewhere — this
wasn't an explicit part of the original module list and was
identified as a gap while designing the cache manager.

Two design choices are worth calling out:

- **A single `Observe` call instead of separate "record" and
  "compute" calls.** Splitting them invites a subtle ordering bug:
  if the current access is recorded before its own statistics are
  computed, "recency since last access" becomes ~0 on every call,
  silently. `Observe` computes from history _before_ appending the
  current timestamp, making the correct ordering the only one
  possible.
- **Fixed, non-configurable retention windows.** The one- and
  five-minute windows are hardcoded constants rather than
  constructor parameters, so a future caller can't accidentally pass
  a retention shorter than five minutes and silently undercount
  `frequency_5min`.

Cleanup of stale per-key history runs on an independent periodic
timer (not tied to cache eviction), keeping this package fully
decoupled from the cache's own lifecycle.

---

## TTL Bookkeeping and Dual Hit/Miss Counters in the Cache Manager

### Decision

The `Cache` interface (LRU/LFU) has no concept of TTL and never will
— TTL enforcement for the ML-driven policy is handled entirely
inside the cache manager, via its own `key -> expiry time` map,
populated only when the active policy is "ml". Separately, the
manager keeps its own hit/miss counters rather than relying solely on
the underlying cache's counters.

### Why

LRU and LFU are meant to be "pure" baselines with no TTL behavior —
adding a TTL parameter to `Cache.Put` that two of three
implementations would simply ignore was rejected as unnecessary
interface pollution. Instead, the manager treats a cache hit as
"expired" against its own bookkeeping and falls back to a MongoDB
read, without requiring any change to the underlying cache
implementations.

This has one direct consequence for evaluation-metric accuracy: the
underlying cache's own hit/miss counters have no notion of TTL, so
under the "ml" policy they can report a hit for an entry the manager
is about to treat as logically stale. Reading hit rate directly from
the underlying cache would overstate the ML policy's effectiveness.
The manager therefore keeps independent, TTL-aware hit/miss counters
and exposes them via its own `Stats()`, while still deferring to the
underlying cache for the eviction count (a purely capacity-driven
concept with no TTL involvement). For the lru/lfu policies, the
manager's counters and the underlying cache's counters should always
match exactly — a free consistency check during baseline experiments.

### Known limitation

An expired-but-not-yet-overwritten entry can continue occupying a
capacity slot in the underlying cache until the next write to that
key or a natural eviction reclaims it. Fixing this fully would mean
adding explicit deletion to the `Cache` interface and wiring TTL
through every policy implementation — a larger change than
currently justified. Revisit if evaluation runs show this skewing
capacity-pressure results under the "ml" policy.

> **Update:** `Delete(key)` has since been added to the `Cache`
> interface (see "Expired Entries Must Be Removed From the Cache, Not
> Just From the Expiry Map"). Expired entries are now removed on access
> and by the periodic sweep, so a stale entry holds a capacity slot for
> at most one sweep interval. The interface still has no TTL parameter.

---

## Narrowed Scope of `ml_decision.go`; gRPC Client Design

> **Superseded in part:** `ml_decision.go` has since been removed and its
> conversion functions now live in `internal/mlclient`; see "Wire-Format
> Conversion Lives Inside `mlclient`" below. The client design described
> here (no TLS, lazy connect, thin client) still holds.

### Decision

`internal/cache/ml_decision.go` no longer holds a standalone decision
struct — that responsibility moved into `Features`/`Decider` in
`manager.go` once those types were defined directly in the `cache`
package. What remains in `ml_decision.go` is narrower but still
useful: two conversion functions (`ToDecisionRequest`,
`FromDecisionResponse`) that translate between this package's own
types and the generated gRPC wire types. `internal/mlclient` calls
only these two functions and never touches the wire types' fields
directly.

The gRPC client itself (`internal/mlclient/grpc_client.go`) is
intentionally thin: it owns the connection and the RPC call, and
nothing else. It connects without TLS (see the corresponding entry in
`rejected-alternatives.md`) and uses the current lazy-connect client
constructor, meaning a successful client construction does not
guarantee the ML service is reachable — the first real connection
attempt happens on the first RPC call, so "service unavailable"
surfaces there, not at startup.

### Why

Keeping the wire-format conversion logic in one file
(`ml_decision.go`), separate from both the transport code
(`grpc_client.go`) and the orchestration code (`manager.go`), means a
future change to the `.proto` contract (a renamed or added field)
only requires touching one file. It also keeps `manager.go` and
`grpc_client.go` free of any direct dependency on the generated
`decisionpb` types outside that single conversion boundary.

---

## Interface Fix: `Decider.Decide` Also Takes the Key

### Decision

`cache.Decider.Decide` takes `(ctx, key, features)`, not just
`(ctx, features)`.

### Why

The `DecisionRequest` wire message includes the post's key, purely so
the ML service can log/trace a decision back to a specific key on its
own side — the model itself never uses it as an input feature. This
was missed when `Decider` was first drafted (which only threaded
`Features` through) and caught while wiring up the real gRPC client,
which had no way to populate that field without it. Fixed by adding
`key` as an explicit parameter to `Decide`, rather than folding it
into `Features`, to keep `Features` meaning exactly one thing: the
model's actual inputs.

---

## The "ml" Policy's Underlying Storage

### Decision

When `cache.policy` is set to `"ml"`, the service still builds an
`LRU` cache as the concrete `Cache` implementation underneath
`Manager` — there's no separate "ML-native" storage structure.

### Why

`Manager` only decides two things for the ML policy: whether to admit
a value at all, and how long it should live (TTL). Neither of those
is a storage mechanism — something still has to physically hold the
cached bytes, and that something still has a fixed capacity that can
fill up. When it does, an eviction has to happen, and LRU (evict
whatever was least recently touched) is a reasonable default choice
for that fallback, rather than something arbitrary like evicting a
random key.

### Why this matters for the evaluation

It's worth being explicit about this rather than letting it stay an
implementation detail: the "ml" policy is not "ML all the way down".
It's LRU eviction with an ML-driven admission/TTL layer sitting on
top of it. When comparing "ml" against the "lru" baseline in
evaluation, the underlying eviction mechanics are actually identical
in both cases — the only variable being measured is whether the
admission/TTL layer improves on always-admit-no-TTL. This is a
meaningful nuance to state plainly rather than let a reader assume
the ML policy replaced LRU entirely.

---

## Periodic Log Flushing

### Problem found during manual testing

The logger originally only flushed its buffered writer inside
`Close()`. That meant `data/raw_logs/service.jsonl` stayed empty for
the entire time the service was running — data only reached disk on
a clean shutdown. A crash (as opposed to a graceful Ctrl+C) would
have lost every log entry written since the process started, not
just whatever was in the buffer at that moment.

### Fix

The writer goroutine now also flushes on a 1-second ticker,
independent of `Close()`. Since `bufio.Writer` isn't safe for
concurrent use, the periodic flush had to happen on the _same_
goroutine that does all the writing — this ruled out simply spinning
up a second goroutine that calls `Flush()` on its own timer, since
that would race with in-progress writes. Instead, the writer
goroutine's loop now uses `select` over both the entries channel and
the ticker, rather than a plain `for range` over the channel alone.

### What this does and doesn't fix

This bounds the maximum data loss on a crash to roughly one second's
worth of log entries, down from "everything since the process
started." It does not make logging fully crash-safe — anything
written since the last flush is still only in memory until the next
tick. For this project's purposes (training/evaluation data, not a
transactional log), that's considered an acceptable trade-off,
consistent with the drop-on-full policy documented earlier in this
file.

---

## Config Paths Resolve Relative to the Config File, Not the Working Directory

### Problem found during manual testing

`logging.path` in `config.yaml` was a relative path
(`data/raw_logs/service.jsonl`). Relative paths are resolved against
the process's current working directory — so running the service
from inside `go-cache-service/` put the log file at
`go-cache-service/data/raw_logs/`, while running it from the repo
root would have put it somewhere else entirely. This silently broke
the assumption (used throughout the rest of the project, e.g. the
data pipeline) that logs always live at `<repo root>/data/raw_logs/`.

### Fix

`config.Load()` now resolves any relative path fields (currently just
`logging.path`) against the directory containing the config file
itself, not against the working directory the process happens to be
started from. `config.yaml` was updated accordingly
(`../data/raw_logs/service.jsonl`, since the config file lives one
level down inside `go-cache-service/`).

### Why this matters beyond just fixing the immediate bug

This removes an entire class of "works on my machine" failure: the
log file's location no longer depends on which directory a command
happens to be run from — a shell script, an IDE run configuration, or
a future Docker `WORKDIR` can all differ without breaking anything,
as long as the same config file path is passed to `config.Load()`.

> **Limitation:** `main.go` passes the literal path `config.yaml`, which
> is resolved against the working directory, so the service still has to
> be started from `go-cache-service/`. The ML service applies the same
> rule to `model_path`, resolved against its own `config.yaml`. The
> scripts in `data-pipeline/` and `ml-service/model/train.py` use
> defaults relative to the working directory and must be run from their
> own directories (see "Data Pipeline Stages Run Alone or Chained").

---

## Burst Candidates Must Be Idle First

### Problem found during manual testing

The workload generator's burst injection originally picked any
random post to burst, with no regard for whether that post was
already naturally hot. In practice this meant a "burst" frequently
landed on a post that was already being requested often — which has
almost no measurable effect, since a post that's already hot wasn't
at risk of eviction to begin with. A manual A/B test (normal vs.
burst workload) showed close to zero difference in hit rate or
latency, which is what surfaced this.

### Fix

`BurstState` now tracks each post's last-access time. A post only
becomes eligible to start a new burst once it's gone at least
`burst_min_idle_sec` seconds without being requested (or has never
been requested at all). This is what actually models the scenario
the project cares about: a previously cold post suddenly going
viral — not an already-popular post getting a bit more popular.

### Why this is a general rule, not a one-off fix

`burst_min_idle_sec` is a config parameter, not a hardcoded
threshold, and the eligibility check works the same way regardless of
dataset size, Zipfian parameter, or request rate. The underlying rule
("only idle keys can burst") is what matters methodologically, not
any specific value chosen for a particular test run.

> **Update:** `BurstState` no longer exists. The same rule is applied in
> `workload_plan.build_plan` on simulated time (see "Burst Traffic Is
> Planned as a Share of Requests"); `burst_min_idle_sec` keeps its
> meaning.

---

## Logging Which Policy Actually Produced Each Response

### Problem

`LogEntry` originally only recorded hit/miss, not _why_ — for the
"ml" policy specifically, there was no way to tell from the log alone
whether a given response was actually decided by the ML service, or
by the fallback path (when the ML service is slow or unavailable).
Since the fallback behaves like a working response (the request still
succeeds), this distinction was invisible from the outside without
watching the service's stdout in real time.

### Decision

Added a `Source` field to `LogEntry`. Its value depends on how the
response was produced:

- `"cache-hit"` for any cache hit, regardless of policy — no
  admission decision was made, the value was already sitting in the
  cache.
- The policy name (`"lru"` or `"lfu"`) for a miss under a baseline
  policy — there's no separate decision-maker to distinguish there.
- The decider's own reported source for a miss under the "ml"
  policy — either whatever the ML service returns (`"heuristic-v1"`
  today, a model identifier later) or `"fallback-lru"` if the gRPC
  call failed or timed out.

`Manager.admit()` was changed to return this source string instead of
nothing, so `Manager.Get()` can pass it straight into the log entry.

### Why this matters for evaluation

Average hit rate and latency alone can't answer "how often did the ML
service actually make the call, versus falling back?" — which
directly affects how any measured improvement should be interpreted.
With `Source` in every log line, that split can be computed directly
from `data/raw_logs/service.jsonl` without any additional
instrumentation.

> **Update:** in `model` mode the decider's source is the `model_name`
> from the model's metadata (`lightgbm-` plus 8 hex characters), and
> `heuristic-v1` in `heuristic` mode; see "Model Identity Is Stored in
> Its Metadata and Reported as the Decision Source". The field was also
> not being written to the JSONL file until a later fix; see "The
> `source` Field Was Not Written to the JSONL Log".

---

## Splitting the ML Service's gRPC Server from Its Decision Logic

### Decision

`ml-service/server/grpc_server.py` only translates between the gRPC
wire format and a single function call, `model.inference.decide()`.
It has no admission-rule logic of its own. Today, `decide()` is a
simple heuristic (admit if requested at least once in the last
minute, flat 5-minute TTL) — not a trained model yet, since the
training data pipeline doesn't exist yet.

### Why

This split means the eventual trained model can replace the
heuristic by changing only `inference.py` — `grpc_server.py` doesn't
need to change at all, since it was never written to know or care
what's behind `decide()`. This mirrors the same interface-first
approach used on the Go side (`cache.Decider`): the transport layer
and the decision logic are separate concerns, developed and testable
independently.

### Why start with a real heuristic instead of a stub

The heuristic isn't a placeholder that always returns the same
answer — it's a real (if simple) admission rule. This let the full
Go-to-ML gRPC path be tested end to end immediately, without waiting
for `data-pipeline/` and `model/train.py` to exist first, while still
producing meaningful (not arbitrary) cache behavior in the meantime.

> **Update:** this entry describes the original state. The training
> pipeline now exists and `decide()` serves the trained LightGBM model
> by default, with the heuristic kept as an explicit `decision_mode`
> (see "The ML Service Fails Fast Instead of Falling Back Silently").
> The split between `grpc_server.py` and `inference.py` is unchanged.

---

## Fixing Early Stopping for the Admit Model

### Problem

The first working version of `model/train.py` collapsed to always
predicting "admit," never predicting the minority "reject" class at
all (0% precision/recall on `reject`) — despite `scale_pos_weight`
being computed and set correctly from the training set's class
balance. Inspecting the training log showed early stopping
triggering at boosting iteration 1: the model was stopped after a
single tree and never got a real chance to learn anything. Predicted
probabilities on the test set were narrowly ranged (0.68–0.97) and
didn't separate true-reject from true-admit examples at all.

### Root cause

Early stopping was watching `binary_logloss` alone, with only 20
rounds of patience. On this heavily imbalanced target, logloss can
behave noisily in the first few rounds, and the combination of a
single noisy metric with low patience caused the trainer to give up
immediately rather than let the model actually converge.

### Fix

Added `auc` as a second tracked metric alongside `binary_logloss`,
raised early-stopping patience to 50 rounds, and logged every
boosting round (instead of every 50) to make the metric trend
visible. With this change, training ran for 83 rounds and selected
iteration 33 as the best, with validation AUC climbing from 0.881 to
0.894 before gradually overfitting — the kind of curve a healthy
training run is expected to show, confirming the original 1-round
stop was the actual bug, not a sign the task was unlearnable.

A reference result from one full run (60,000 requests, zipf_param=0.9,
5000 seeded posts, cache capacity 250): test ROC AUC 0.899, reject
average precision 0.183 (vs. a random baseline of 0.039 — about 4.7x
better than chance). See `docs/experiment-log.md` for the full,
reproducible record of this run.

### Side finding: not all features are equally useful

A single-feature AUC check (scoring each feature alone against
`label_admit`) showed `frequency_5min` alone (AUC 0.905) actually
outperforms the full multi-feature model (AUC 0.894). `query_type`
and `payload_size_kb` scored close to random (AUC ~0.51) on their
own, and `query_type` has zero LightGBM feature importance (gain =
0.0) in the trained model. This isn't a bug — it's a legitimate
finding worth keeping for the evaluation writeup, and a candidate for
a future feature-selection experiment (does dropping the near-useless
features change anything, for better or worse).

> **Update:** `train.py` states the root cause more precisely: validation
> logloss is computed without class weights while the training objective
> is weighted by `scale_pos_weight`, so the two disagree and logloss
> stops improving at round 1. AUC does not depend on weighting, which is
> why it is the first metric and the only one that can stop training.

## Expired Entries Must Be Removed From the Cache, Not Just From the Expiry Map

### Problem

Under the "ml" policy, `Manager` tracked per-key expiry deadlines in a
separate map, while the values themselves lived in the underlying LRU,
which has no notion of TTL. The periodic cleanup only dropped deadlines
that had passed. Once a deadline was gone, `isExpired` reported the key
as live, so the stale value still in the LRU was served as a hit. A key
could therefore be a logical miss before the first cleanup sweep and a
hit after it, which inflated the hit rate of the "ml" policy relative to
lru/lfu.

### Decision

Add `Delete(key)` to the `Cache` interface. `Manager` now removes the
value together with its deadline, both when a request finds an expired
entry and when the periodic sweep drops it. Entries admitted without a
TTL (for example the `fallback-lru` path) also clear any older deadline
for that key.

### Why

Expiry and presence of a value must not be tracked independently:
removing only the bookkeeping silently turns "expired" into "valid".
The failure only appears when expiry and cleanup interleave, so it was
reproduced with a test (`TestExpiredEntryIsNotServedAsHitAfterCleanup`)
before the fix.

### Trade-offs / Limitations

`Delete` is not counted as an eviction, so `Stats().Evictions` still
means capacity-driven removals only. A concurrent re-admit can still
lose its fresh value to a sweep in a narrow window; the cost is one
extra miss, not a stale hit.

## The ML Service Fails Fast Instead of Falling Back Silently

### Problem

If the ML service answered with a different decider whenever the model
could not be loaded, the results labeled "ml" would quietly become a mix
of deciders, and nothing in the output would show it. The Go service
already has its own fallback (`fallback-lru`) for an ML service that is
unreachable or returns an error.

### Decision

`ml-service/config.yaml` has an explicit `decision_mode`: `model`
(default) or `heuristic`. In `model` mode the service refuses to start
when the model file or its metadata is missing, when the metadata lacks
required keys, when the model file's sha256 does not match the one
recorded in the metadata, or when the feature names in the model or its
metadata differ from the columns the serving code builds. A request that
cannot be scored, such as an unseen `query_type`, is answered with
`INVALID_ARGUMENT`, which the Go client handles like any other error.

### Why

Each layer has one fallback path. Python either decides with the
configured decider or fails visibly, and Go decides what happens when it
fails. `heuristic` mode stays available as an explicit baseline for
evaluation, not as a safety net.

### Trade-offs / Limitations

Trained model files are not committed, so a fresh checkout has to run
`ml-service/model/train.py` before the service will start. The checks run
at startup only.

> **Update:** a model file that does not store the `query_type` categories
> is also refused at startup, because single requests are scored from the
> category codes (see "Single Requests Are Scored From a NumPy Row, Not a
> DataFrame"). Earlier, a missing list silently skipped the unseen
> `query_type` check.

## Model Identity Is Stored in Its Metadata and Reported as the Decision Source

### Problem

A hardcoded source name cannot tell two trained models apart, so a logged
decision could not be tied to the model that produced it.

### Decision

`train.py` writes `model_name` (`lightgbm-` plus the first 8 hex characters
of the model file's sha256), `model_sha256`, `trained_at` and
`code_version` (git commit, with a `+dirty` suffix for uncommitted changes)
into `model_meta.json`. The serving side verifies the hash and returns
`model_name` as `DecisionResponse.source`, which ends up in
`LogEntry.Source`.

### Why

The name comes from the file's content, so it cannot drift from the model
it describes, and evaluation can count decisions per model.

### Trade-offs / Limitations

A model trained from an uncommitted tree records a `+dirty` code version.
Commit before training for any logged experiment. The check covers the
whole working tree, including untracked files and documentation edits,
not only the ML code.

> **Update:** the metadata now carries `admit_probability_threshold` instead
> of `reject_score_threshold`, plus `label`, `capacity`, `validation_hit_rate`
> and `validation_lru_hit_rate`. The serving side requires the new
> threshold key, so a model trained before this change is refused at
> startup.

## Single-Request Scoring Is Checked Against Batch Scoring

### Problem

The model is trained on a batch DataFrame, but the service scores one
request at a time. Column order or `query_type` category handling could
differ between the two paths and produce wrong scores without any error.

### Decision

Serving reuses `prepare_features` from `features/feature_engineering.py`.
`ml-service/model/check_inference.py` scores every row of the test set
through the single-request path and compares probabilities and decisions
with batch scoring, checks that an unseen `query_type` is rejected, and
reports in-process decision latency.

### Why

Parity on a real dataset covers both `query_type` values and the column
order in one check, and it can be re-run after every retraining.

### Trade-offs / Limitations

The latency figure excludes gRPC and network time, while the Go side's
8 ms ML timeout includes them.

> **Update:** serving no longer calls `prepare_features`; single requests
> are scored from a one-row numpy array (see "Single Requests Are Scored
> From a NumPy Row, Not a DataFrame"). `check_inference.py` is unchanged
> and still compares that path with batch scoring, which is what protects
> it. After the change it reported a maximum probability difference of 0
> on 5,999 test rows and a median in-process decision time of 0.082 ms.

---

## Wire-Format Conversion Lives Inside `mlclient`

### Decision

`internal/cache/ml_decision.go` was removed. The conversion between the
`cache` package's own types (`Features`, `types.CacheDecision`) and the
generated `decisionpb` messages now lives in
`internal/mlclient/grpc_client.go`, as two unexported functions,
`toDecisionRequest` and `fromDecisionResponse`. `mlclient.Client`
implements `cache.Decider`, so the `cache` package never imports
`decisionpb`.

### Why

The wire types are only needed where the RPC happens. Keeping the
conversion next to the call means a `.proto` change touches one
package, and the cache manager stays independent of the transport. This
supersedes the `ml_decision.go` part of "Narrowed Scope of
`ml_decision.go`; gRPC Client Design"; the client itself is unchanged
(no TLS, lazy connect, no logic beyond the RPC).

---

## The Cache Manager Depends on a `PostFetcher` Interface

### Decision

`cache.Manager` loads posts through a small `PostFetcher` interface
declared in the `cache` package (`GetPost(ctx, id) ([]byte, error)`)
instead of holding a `*store.Store`. The Mongo store satisfies it, and
`manager.go` no longer imports `internal/store`.

### Why

The manager's admission and TTL logic can be tested with an in-memory
fake, without a running MongoDB; `manager_ttl_test.go` does this with a
fake post source and a fixed decider. It also follows the pattern already
used for `Decider`: the consuming package defines what it needs, and
the concrete implementations live elsewhere.

### Trade-offs / Limitations

The interface is satisfied implicitly, so a signature change in the
store is caught by the compiler where `main.go` wires the two together,
not next to the interface.

---

## The `source` Field Was Not Written to the JSONL Log

### Problem

`LogEntry` carried a `Source` field and the cache manager filled it in,
but the JSONL logger did not write it to the file. Nothing failed: the
service ran and the logs looked normal. The gap only shows up when a log
is analyzed for the model-versus-fallback breakdown.

### Decision

The logger now writes `source` on every record, and
`TestLoggedLineCarriesEveryLogEntryField` (in
`internal/logger/json_logger_test.go`) checks that every `LogEntry`
field appears in the logged line. Logs recorded before the fix (before
2026-10-13) cannot be used for the model-versus-fallback breakdown.

### Why

A field that exists in a struct but not in the output fails silently. A
quick look at the first lines of a fresh log catches it.

### Trade-offs / Limitations

Older logs cannot be re-analyzed for `source`. Experiment 1 does not
depend on it: the dataset pipeline reads only the key, timestamp and
query type from each record.

---

## Offline Features Mirror the Live Tracker; `payload_size_kb` Comes From MongoDB

### Decision

`data-pipeline/build_dataset.py` replays the raw JSONL logs in
timestamp order and computes `frequency_1min`, `frequency_5min`,
`recency_sec` and `inter_arrival_avg` for each request from that key's
history before the request, with the same windows and zero values as
`internal/features/tracker.go`. `payload_size_kb` is the post's
`media_size_kb`, read from MongoDB in one batch query, not the log's
`response_size`.

### Why

A model trained on features computed differently from the ones it sees
at serving time has a systematic mismatch that no offline metric
reveals. Using only prior history keeps future data out of the
features. `response_size` is the full serialized JSON size and is
always above zero, even for text posts, while the ML service sees
`media_size_kb` (0 for text posts).

### Trade-offs / Limitations

- The Python code is a port of the Go tracker, and no automated test
  compares the two, so they have to be changed together.
- The live tracker uses nanosecond timestamps while the log stores
  milliseconds, so offline `recency_sec` and `inter_arrival_avg` can
  differ from the live values by about a millisecond.
- `media_size_kb` is read when the dataset is built, not when the log
  was recorded. The posts must not be re-seeded in between, and a key
  missing from MongoDB silently gets 0.0 (the script only reports how
  many keys were found).
- Every logged request becomes a training row, hits included. At
  serving time the tracker observes every request too, so the feature
  values match, but the model is only queried on cache misses. Training
  rows therefore over-represent hot keys compared with what the model
  scores in production.
- Malformed log lines (for example a truncated last line after a forced
  kill) are skipped with a warning.

> **Update:** `evaluation/offline_compare.py` computes the same four
> features for its simulated request sequences, and
> `evaluation/test_offline_compare.py` checks them against
> `build_features` in `build_dataset.py` for exact equality (see
> "Offline Multi-Seed Policy Comparison"). That test covers the offline
> port only; the port is still not compared with `tracker.go`.

> **Update:** in two real runs with policy `ml` (Experiment 4), the
> hit/miss sequence of the Go service was reproduced exactly by a
> simulation that decides with the model on features computed by the
> Python port, once the real fallbacks were included. That is indirect
> evidence that the port and `tracker.go` agree at the model's admission
> threshold. It is not a comparison of feature values, which is still
> missing.

---

## Look-Ahead Labels Are Computed in a Separate Pass, With a Right-Censoring Trim

### Decision

`data-pipeline/labeling.py` adds labels in a separate step from
`build_dataset.py`. `label_admit` is 1 when the same key is requested
again within `label_window_sec` (default 300 s) after the access, and 0
otherwise. `label_ttl_sec` (seconds to the next access, NaN when there
is none) is kept as an optional target but is not used by training.
Rows within the window of the log's end are dropped, and the step fails
with an explicit error if no rows remain.

### Why

Features look backward only, to match what is available at inference
time; labels look forward. Separate passes make it hard to leak a
look-ahead value into a feature. Near the end of the log, a missing
next access may mean the recording stopped, not that the key was never
requested again (right-censoring). Keeping those rows would
under-label the tail, and because the time split puts the tail of the
log into the test set, the bias would land only in test.

### Trade-offs / Limitations

- The trim discards one window of data: Experiment 1 (600 s of traffic,
  300 s window) kept 29,993 of 59,993 rows. The workload must be
  several times longer than the window.
- The label means "requested again within the window", not "caching it
  would have produced a hit". It ignores cache capacity: a key that
  comes back after many other distinct keys is labeled admit even if it
  would have been evicted first. With 5,000 posts at 100 requests per
  second, about 96% of rows are admit, which leaves the model very
  little to separate.

> **Update:** the 300 s label was replaced by `label_reuse` (see "The Training Label Is Reuse Within the Cache's Reach").
> The separate pass and the right-censoring reasoning still hold, but the
> trim is now the last few hundred rows (250 of 60,000) instead of one
> window, and the 96% positive rate no longer applies.

---

## Time-Based Splits Without a Gap Between Train and Test

### Decision

`data-pipeline/time_split.py` sorts the labeled rows by timestamp and
puts the first `train_fraction` (default 0.8) in the training set and
the rest in the test set. `train.py` carves its validation set the same
way: the last 15% of the training rows by time. There is no random
split anywhere.

### Why

A random split would train on rows that happened after some of the
test rows, which never happens at serving time, so the test score would
overstate performance on unseen future traffic.

### Trade-offs / Limitations

Both splits are by row count with no gap between the parts.
`label_admit` looks `label_window_sec` (300 s) into the future, so the
label of a late training row can depend on requests that fall inside
the test period (and the same holds between fit and validation). In
Experiment 1 the labeled rows cover only the first 300 s of the log, so
the test period is the last minute of that span and training labels
reach into it. The reported test and validation metrics may therefore
be slightly optimistic; the size of the effect has not been measured.
Dropping training rows closer than `label_window_sec` to each split
point (an embargo) would remove the overlap.

> **Update:** resolved. Training rows whose label reaches into a later
> period are flagged and left out (see "Training Labels Never Depend on a Later Period (Exact Embargo)"). The size of the
> earlier effect was not measured.

---

## Admit Model Training Setup

### Decision

`ml-service/model/train.py` trains a LightGBM binary classifier on
`label_admit`. The positive class is admit, so "reject" is the minority
class.

- `scale_pos_weight` is negatives over positives in the fit set,
  computed at training time (0.038 in Experiment 1), which down-weights
  the majority admit class.
- Early stopping watches validation AUC only (patience 50, up to 1000
  rounds); `binary_logloss` is logged but does not stop training.
- The reject-score threshold (`1 - p_admit`) is chosen on the
  validation set to maximize reject-class F1, not fixed at 0.5. It is
  saved in `model_meta.json`, and `inference.py` applies the same rule.
- The test set is used once, for the final report, at both the default
  and the tuned threshold.
- Hyperparameters use the CLI defaults (learning rate 0.05, 15 leaves,
  `min_child_samples` 50); the seed is fixed at 42 in code. No search is
  run.

### Why

The target is heavily imbalanced, so the minority class needs explicit
weighting and a tuned threshold instead of the default cut-off. The
threshold is part of the decision rule, so it travels with the model.

### Trade-offs / Limitations

- The model predicts admission only; TTL is not learned (see "TTL Is a
  Flat Default in Both Decision Modes").
- The threshold was selected on very few validation reject rows (132 in
  Experiment 1) and landed close to 0.5, so it is noisy.
- Validation shares the label-window overlap described in "Time-Based
  Splits Without a Gap Between Train and Test".
- Hyperparameters were not tuned.

> **Update:** `train.py` now fits `label_reuse` (positive class: the key is
> reused within the cache's reach), skips rows whose label reaches into a
> later period, and chooses the threshold by simulated hit rate instead of
> reject-class F1 (see "The Training Label Is Reuse Within the Cache's Reach" and "The Admission Threshold Is Chosen by Simulated Hit Rate").
> `scale_pos_weight` is about 1.17 on the current data. The other points
> above still hold.

---

## TTL Is a Flat Default in Both Decision Modes

### Decision

`inference.py` returns the same fixed TTL, five minutes
(`DEFAULT_TTL_MS`), for every admitted request in both `model` and
`heuristic` mode, and 0 for rejected ones. The model does not predict
TTL, and `label_ttl_sec` is not used. The cache manager sets an expiry
deadline from the TTL at admission; hits do not extend it.

### Why

The first trained model predicts admission only. The five-minute value
is a starting point, not derived from data.

### Trade-offs / Limitations

- Under the "ml" policy an entry is dropped five minutes after
  admission even if the key is still hot, which costs one extra miss
  per hot key per five minutes and can lower the hit rate relative to
  plain LRU. Any measured difference between "ml" and "lru" mixes the
  admission decision with this expiry.
- The project's stated goal is a model-driven TTL. A TTL model or a
  rule based on `inter_arrival_avg` is the natural next step.

> **Update:** replaced. `ttl_ms` is now 0 in both modes (see "Admitted Keys Never Expire (`ttl_ms` Is 0)").
> The measured effects above describe the earlier flat TTL.

---

## Data Pipeline Stages Run Alone or Chained

### Decision

`data-pipeline/` has three stage scripts: `build_dataset.py` (logs to
features), `labeling.py` (features to labels) and `time_split.py`
(labeled rows to train and test sets). Each runs on its own.
`pipeline.py` runs them in order with their default paths and stops at
the first stage that fails. Training (`ml-service/model/train.py`) is a
separate step.

### Why

Separate stages let one be re-run, for example `labeling.py` with a
different `--window-sec`, without recomputing the others. The chained
runner covers the common case.

### Trade-offs / Limitations

- Default paths are relative to the working directory (`../data/...` in
  `data-pipeline/`, `../../data/...` and `artifacts/model.txt` in
  `train.py`), so each script must be run from its own directory.
  `check_inference.py` is the exception: it derives its paths from its
  own location.
- `build_dataset.py` reads every file matching its `--logs` glob and does
  not remove duplicate records, so overlapping log snapshots would be
  counted twice (see "Workload Generator: Bounded Zipf Sampling, Burst
  Toggle and Per-Run Output").

---

## Workload Generator: Bounded Zipf Sampling, Burst Toggle and Per-Run Output

### Decision

`workload-generator/zipfian_generator.py` sends requests to `GET /get`
one at a time, choosing keys among the post ids that exist in MongoDB.

- Popularity follows a bounded Zipf distribution built as an explicit
  weight array (1 / rank^s over the existing posts), not
  `numpy.random.zipf`, whose rank is unbounded and can exceed the
  number of posts.
- Burst injection is off by default and enabled with `--enable-burst`,
  so one generator produces both the stationary and the bursty workload
  needed to compare policies on non-stationary access. While a burst
  is active it takes a share of the traffic (`burst_share`) for
  `burst_duration_sec`; candidates must have been idle for
  `burst_min_idle_sec` (see "Burst Candidates Must Be Idle First" and
  "Burst Traffic Is Planned as a Share of Requests"). Each burst is
  written to `burst_ground_truth.jsonl`.
- Requests are scheduled against absolute times on a monotonic clock,
  so timing does not drift over a long run.
- Each run writes to its own folder, `run_<timestamp>_<normal|burst>`,
  with `results.jsonl`, `burst_ground_truth.jsonl` (burst runs),
  `run_config.json` (every parameter plus the plan and post list
  fingerprints) and a copy of the Go service's log. Parameters are a
  dataclass overridable by CLI flags, not a YAML file.

### Why

The generator is a run-once script re-invoked with different parameters
per experiment, so the command line is the record of what was run, and
a separate folder per run keeps results from overwriting each other.
Bounded weights map every sampled rank to a real post.

### Trade-offs / Limitations

- **Earlier burst design (replaced).** The first design multiplied the
  post's own sampling weight by `burst_intensity`. Measured in two runs
  (5,000 posts, Zipf 0.9, 100 requests per second, intensity 5, 30 s
  bursts, 8 bursts per run), a burst added 1.5 to 1.6 requests on
  average above the key's own base rate (at most 7.5), and only 16 of
  9,000 requests (0.18% of traffic) fell inside a burst window on the
  burst key, which is hard to tell apart from the stationary workload.
  Because eligibility used measured idle time, two runs with the same
  seed and database also differed: the same key at 8,997 of 9,000
  positions, with one of eight bursts on a neighbouring post. "Burst
  Traffic Is Planned as a Share of Requests" replaces this design. Key
  identities still depend on the seeded database: re-seeding creates new
  ids (the run records a fingerprint of the post list).
- **Cumulative log snapshot (measured).** The Go logger appends to its
  file and the generator copies the whole file at the end of a run (a
  copy, not a move, because the service may still be writing). If the
  file is not removed or redirected between runs, each run's
  `service.jsonl` also holds the earlier runs' records: in two
  consecutive runs the second snapshot held all 9,000 records of the
  first run plus its own. Use a separate `CACHEPILOT_LOGGING_PATH`, or
  clear the file, for every run.
- **Snapshot tail (measured).** The copy is made when the last request
  returns, before the logger's buffer is fully flushed, so the last few
  records are missing and the last line can be cut in the middle: the
  first snapshot held 8,994 of 9,000 records and the second ended in a
  truncated line, while the live log held all of them.
  `build_dataset.py` skips a truncated line with a warning. Experiment 1
  was 7 records short (59,993 of 60,000), which is consistent with this.
- Requests are sequential, so a request slower than the scheduled
  interval lowers the achieved rate below `requests_per_sec`. In the
  two runs above, client latency averaged about 5 ms with p99 under 9
  ms, below the 10 ms interval, and 9,000 requests took 90.0 s.

---

## HTTP Surface of the Cache Service

### Decision

The service exposes one endpoint, `GET /get?key=<hex id>`, which returns
the post's JSON. A missing key gives 400, `store.ErrPostNotFound` gives
404 and any other error gives 500 with a generic body. The handler calls
`Manager.Get`, the only place that logs requests.

### Why

Only point lookups by `_id` are supported, so a single endpoint keeps
the surface that benchmarks exercise small.

### Trade-offs / Limitations

- An id that is not a valid hex ObjectID returns 500, not 400 (checked
  with curl; a missing key gives 400 and an unknown valid id gives
  404), because the store reports it as a generic error.
- A request that fails before the cache decision is not logged; the
  workload's `results.jsonl` is the only record of failures. The
  underlying cache still counts such a lookup as a miss while `Manager`
  does not, so the statement that the two counters match under lru and
  lfu holds only when no fetch fails.
- No endpoint exposes `Manager.Stats()` or `Logger.Dropped()`. Hit rate
  is computed from the JSONL log.

---

## Generated Protobuf Stubs Are Committed; the Python Import Is Edited by Hand

### Decision

The stubs generated from `proto/cache_decision.proto` are committed for
both languages: `go-cache-service/internal/mlclient/decisionpb/*.pb.go`
and `ml-service/decisionpb/cache_decision_pb2*.py`. In the generated
Python gRPC module the import was changed by hand to a relative one
(`from . import cache_decision_pb2 as ...`), and
`ml-service/decisionpb/__init__.py` makes the directory a package.
`grpc_server.py` imports the stubs as `decisionpb` after adding
`ml-service/` to `sys.path`.

### Why

Committed stubs mean nobody needs `protoc` to run the services. The
relative import makes the generated module work as part of a package;
the generator emits an absolute import that fails there.

### Trade-offs / Limitations

- Regenerating the Python stubs overwrites the hand-edited import, so the
  edit has to be repeated. The regeneration command in `__init__.py` does
  not mention this step.
- The generated code checks the installed protobuf runtime at import time
  and raises a `VersionError` on an incompatible version. The committed
  stubs record protobuf 5.28.1 in their header, while
  `requirements.txt` pins the runtime to 5.29.3 (same major version, and
  it works). When protobuf is upgraded, the header version should be
  checked and the stubs regenerated.

---

## Python Dependencies Are Pinned for the ML Service Only

### Decision

`ml-service/requirements.txt` pins grpcio 1.68.1, grpcio-tools 1.68.1,
protobuf 5.29.3, pyyaml 6.0.2, lightgbm 4.5.0, scikit-learn 1.5.2,
pandas 2.2.3 and pyarrow 18.1.0. Go dependencies are in `go.mod`
(Go 1.26.1, mongo-driver 1.17.9, grpc 1.83.1, protobuf 1.36.12,
yaml.v3 3.0.1).

### Why

The ML service is the part where a library version changes results (the
model file and the `VersionError` check both depend on it), so it was
pinned first.

### Trade-offs / Limitations

`data-pipeline/`, `workload-generator/` and `scripts/` have no
requirements file. Their docstrings mention `pymongo`, `requests`,
`numpy` and `pandas`, and `build_dataset.py` also needs `pyarrow` to
write parquet. The environment for those steps cannot be recreated from
the repository, and a virtual environment built only from
`ml-service/requirements.txt` lacks `pymongo` and `requests`.

---

## Burst Traffic Is Planned as a Share of Requests

### Problem

Measured on the first burst design (see "Workload Generator: Bounded
Zipf Sampling, Burst Toggle and Per-Run Output"), a burst on a typical
idle post added about 1.5 requests, 0.18% of the traffic, and runs with
the same seed were not exactly identical because burst eligibility
depended on wall-clock timing. Burst mode was therefore hard to tell
apart from the stationary workload and could not be replayed exactly.

### Decision

- The request sequence is built before anything is sent, by
  `workload_plan.build_plan` (numpy only, no I/O, no wall clock).
  `zipfian_generator.py` only sends it.
- A burst takes a fixed share of the traffic: while it is active, each
  request goes to the burst key with probability `burst_share` (default
  0.10). `burst_rate` (default 1/60 per second, previously 0.02) is the
  chance per second that a new burst starts, `burst_duration_sec` (30)
  is its length, and `burst_min_idle_sec` (10) still restricts
  candidates to idle posts. Overlapping bursts take their shares
  independently, in start order. `burst_intensity` was removed, so
  `--burst-intensity` is now rejected.
- Time is simulated as request index divided by `requests_per_sec`, so
  idleness and burst windows come from the plan itself, not from
  measured time.
- Stationary requests and bursts use two separate random streams. With
  bursts off the sequence is the one the generator produced before (a
  unit test compares them), and a burst run is the stationary run with
  some requests replaced by the burst key.
- Each plan has a SHA-256 fingerprint. `run_config.json` records
  `plan_sha256`, `post_ids_sha256` (the ordered post id list) and
  `n_posts`. `results.jsonl` gains `index` and `burst_id`, and
  `burst_ground_truth.jsonl` gains `burst_id`, `rank`, `start_index`,
  `end_index` and `requests` next to the existing `start_ts`, `end_ts`
  and `key`.
- `--dry-run` (with `--dry-run-posts`, default 5,000) prints the plan and
  the burst table on synthetic posts without MongoDB or the service.
  `requests` and `pymongo` are imported only when sending, so a dry run
  and the tests need only numpy. The tests are in
  `test_workload_plan.py` (`python -m unittest -v` from
  `workload-generator/`).

### Why

A share does not depend on the burst post's rank, the number of posts or
the Zipf parameter, so a burst means the same thing across experiments:
about `burst_share × burst_duration_sec × requests_per_sec` requests,
300 with the defaults at 100 requests per second. A deterministic plan
makes runs comparable without recording and replaying a trace, and a
burst run differs from its stationary counterpart only at the replaced
requests.

### Trade-offs / Limitations

- Measured in a real run (18,000 requests at 100 per second, 5,000
  posts, Zipf 0.9, burst rate 0.03): 6 bursts took 1,684 requests
  (9.36% of the traffic), 253 to 308 per burst (8.4% to 10.3% of the
  requests in its window), on posts of rank 304 to 2,907. A dry run on
  synthetic posts printed the same plan hash as the one the real run
  recorded, no request failed, and each burst's start time in the
  ground-truth file matched the planned offset to the millisecond.
- A burst window can be one request slot longer than planned (3,001
  instead of 3,000 slots in two of those six bursts) because of
  floating-point rounding at the end of the window. The result is
  deterministic.
- The `requests` field in `burst_ground_truth.jsonl` is the planned
  count, not a count of responses.
- Bursts are steps: they start and end abruptly, with no ramp or decay.
- The plan depends on the post list. A dry run matches a real run only
  if the database holds the same number of posts, and exact reproduction
  needs the same ordered list (`post_ids_sha256`).
- The measurements in "Workload Generator: Bounded Zipf Sampling, Burst
  Toggle and Per-Run Output" describe the replaced design.

---

## Single Requests Are Scored From a NumPy Row, Not a DataFrame

### Problem

In a first smoke test with policy `ml` (6,000 requests at 100 per second),
33.7% of the misses that needed a model decision (1,111 of 3,296) ended
as `fallback-lru`, because the decision did not return within the 8 ms
timeout. The in-process check had reported about 2.1 ms per decision, so
the live cost was far above the tight-loop figure (see "ML Decision
Latency Depends on the Call Pattern").

### Decision

`inference.admit_probability` builds a one-row numpy array in
`FEATURE_COLUMNS` order and passes `query_type` as its category code (the
index in the category list stored in the model file), instead of building
a pandas DataFrame for every request. At startup the service refuses a
model file that does not store that list.

### Why

A throwaway diagnostic timed the same call back to back (`tight`), every
10 ms (`paced`), and at irregular gaps like cache misses (`sporadic`, 55%
of the 10 ms ticks), both in-process (`local`) and as a gRPC call to the
running service. Median time in ms, and the share of calls over the 8 ms
timeout:

|                | DataFrame p50 | over 8 ms | NumPy p50 | over 8 ms |
| -------------- | ------------- | --------- | --------- | --------- |
| local tight    | 2.22          | 0.0%      | 0.05      | 0.0%      |
| local paced    | 3.95          | 2.3%      | 0.58      | 0.1%      |
| local sporadic | 5.65          | 26.7%     | 0.57      | 0.0%      |
| grpc tight     | 2.75          | 0.0%      | 0.48      | 0.0%      |
| grpc paced     | 4.48          | 17.6%     | 3.20      | 0.0%      |
| grpc sporadic  | 7.09          | 43.3%     | 2.84      | 0.1%      |

Building the frame was almost all of the per-call work. The probabilities
are identical to the DataFrame path and to batch scoring (maximum
difference 0 on 5,999 test rows, no decision differs).

### Trade-offs / Limitations

- The category codes come from the category list in the model file, read
  at startup, so a retrained model brings its own codes.
- `check_inference.py` has to be re-run after every change to the scoring
  code and after retraining; it is the only protection against a wrong
  column order or category code.
- An unseen `query_type` is still rejected with `INVALID_ARGUMENT`.

---

## ML Decision Latency Depends on the Call Pattern

### Problem

The same decision took longer when calls were spaced than when they came
back to back, so a latency figure from a tight loop did not predict live
behavior. In the first smoke test (policy `ml`, 6,000 requests at 100 per
second, 5,000 posts, Zipf 0.9, capacity 250, DataFrame scoring), the
share of model calls that ended as a fallback rose with the gap since the
previous model call: 29.0% for back-to-back calls, 34.5% for a gap of two
requests, 41.6% for three to four and 60.4% for five to nine. Fallbacks
were clustered (71.6% after a fallback, 14.4% after a success) and did
not depend on `query_type` (33.7% for text posts, 33.8% for media
posts). The decision time of the successful calls, estimated as the miss
latency minus the median miss latency under lru, had a median of about
4.9 ms.

### Decision

- The scoring path was made lighter (see "Single Requests Are Scored From
  a NumPy Row, Not a DataFrame").
- The `source` field makes the fallback share measurable in every run, so
  any evaluation run should report it, and should leave out the first
  requests of a run or warm up the gRPC connection first, because the
  first calls fall back while the lazy connection is established.
- The cause of the call-pattern effect was not established.

### Why

After the change, a second smoke test on the same 6,000 keys gave:

|                                            | before (DataFrame)     | after (NumPy)         |
| ------------------------------------------ | ---------------------- | --------------------- |
| `fallback-lru` among model-needing misses  | 33.7% (1,111)          | 0.1% (4)              |
| fallbacks after the first 100 requests     | 34.2%                  | 0.0%                  |
| model-decided miss latency p50 / p99 / max | 6.12 / 9.38 / 10.12 ms | 3.36 / 4.46 / 6.90 ms |
| mean server-side latency per request       | 4.14 ms                | 1.62 ms               |

The four remaining fallbacks are requests 0 to 3, while the lazy gRPC
connection was being established. For comparison, a separate earlier run
under lru on a different request sequence had a mean server-side latency
of 0.68 ms.

### Trade-offs / Limitations

- The cause is open. CPU power management was suspected (the same call is
  slower after idle gaps, in-process and over gRPC) but a power-profile
  experiment was prepared and not run.
- Spaced gRPC calls are still about 2.7 ms slower than back-to-back calls
  (3.20 against 0.48 ms p50). The slowest model-decided miss was 6.9 ms
  against the 8 ms timeout, so a busier machine or concurrent load can
  bring fallbacks back.
- Policy `ml` adds the decision time to every miss (mean 1.62 ms per
  request here against 0.68 ms under lru in the earlier run), which has to
  be weighed against any hit rate gain.
- Hit rate was 45.07% in the first test (mixed deciders) and 47.03% in the
  second, against 42.93% for an offline LRU(250) simulation on the same
  sequence. This is not evidence about the model: the workload used
  seed 42, the seed of the run the model was trained on (Experiment 1), and
  lru was simulated, not run.
- Both smoke tests ran before the changes were committed, so they are not
  logged in `experiment-log.md`.

> **Update:** two real runs with policy `ml` (Experiment 4, 20,000
> requests at 100 per second each) had 16 of 9,742 misses and 2 of 9,416
> misses fall back to `fallback-lru`, both well under the 1% limit. In the
> first run all 16 were among the first 21 requests; in the second there
> was none in the first 100 requests, and the two fallbacks were requests
> 7,490 and 7,491. The second run started with the ML service already
> warm. Why the cold start produced 16 fallbacks here and 4 in the earlier
> smoke test, and why two appeared mid-run, was not examined.

---

## The Training Label Is Reuse Within the Cache's Reach

### Problem

The first label asked whether a key is requested again within 300 s. With
5,000 posts at 100 requests per second almost every key is (96.3%
positive in Experiment 1), so it said nothing about whether caching a key
pays off in a cache of 250 keys. In an offline simulation a model trained
on it admitted 73% of misses and beat plain LRU by only 2.9 points, and an
exact embargo was impossible on a 600 s workload, because a 300 s window
left no validation data.

### Decision

`data-pipeline/labeling.py` writes `label_reuse`: 1 when the key is
requested again before `capacity` other distinct keys have been
requested, which is exactly the condition for the next request to hit an
LRU cache of that capacity when every key is admitted. `--capacity`
defaults to 250 (`cache.capacity` of the Go service) and is stored in
every row as `label_capacity`. One sliding-window pass over the key
sequence computes all labels. Each row also gets `label_end_ts`, the
timestamp of the request at which its label became certain (see
"Training Labels Never Depend on a Later Period (Exact Embargo)"), and `label_ttl_sec` (seconds to the key's next request,
NaN if none) is kept for a future TTL model. A row whose key never
reappears and which is followed by fewer than `capacity` distinct keys is
dropped as right-censored (250 of 60,000 rows in the training run).

### Why

The label asks the question the cache has: will this key still be there
when it is asked for again. In the offline study ("Offline Study of the Admission Policy (Findings)") windows of
2 to 10 s and this exact criterion gave the same hit rate (about 54.8% on
the stationary test sequence) and a 30 s window was slightly worse. The
capacity-based criterion does not depend on the request rate and needs no
window length to be chosen.

### Trade-offs / Limitations

- The label is a proxy: admitting a key also displaces another one, so the
  threshold ("The Admission Threshold Is Chosen by Simulated Hit Rate") is what turns the probability into a good
  policy. At its best the policy admits only about 0.5% of misses.
- It assumes an LRU cache in which every key is admitted; it does not know
  what the model itself would admit.
- A model is trained for one capacity; retrain after changing
  `cache.capacity`.

---

## Training Labels Never Depend on a Later Period (Exact Embargo)

### Problem

Labels look forward, so a late training row can be labeled with requests
from the validation or test period (see "Time-Based Splits Without a Gap
Between Train and Test").

### Decision

`time_split.py` marks every training row whose `label_end_ts` is at or
after the first test request as `label_leaks` (250 rows in the training
run) instead of removing it. `train.py` does not fit on those rows nor on
rows whose label ends after the validation start (500 rows left out in
total), and does not validate on leaking rows. The rows stay in the file
because the cache simulation needs the complete request sequence.

### Why

An exact cut-off replaces a fixed gap. The gap needed depends on when each
label became certain, and with the old 300 s window no gap was possible on
a 600 s workload.

### Trade-offs / Limitations

- The simulation scores the early part of the training period with a model
  that was fitted on it, so the cache it warms is a little optimistic;
  only the validation tail is counted.
- Test rows at the end of the log are dropped as censored, so a test
  period always lacks its last `capacity` requests.

---

## The Admission Threshold Is Chosen by Simulated Hit Rate

### Problem

With the first label the threshold was the one that maximized F1 of the
minority class. With the capacity-aware label that rule picks a
probability threshold of about 0.59, which admits almost nothing: in the
offline study the hit rate fell to 42.4% on the stationary test sequence,
below plain LRU (43.0%). The hit rate depends strongly on the threshold
(model trained on the stationary sequence, same test sequence):

| admit when p is at least | 0.1   | 0.2   | 0.3   | 0.4   | 0.5   | 0.6   | 0.8   |
| ------------------------ | ----- | ----- | ----- | ----- | ----- | ----- | ----- |
| hit rate                 | 49.5% | 54.0% | 54.5% | 50.2% | 45.3% | 41.7% | 34.3% |
| misses admitted          | 46.2% | 13.5% | 1.1%  | 0.6%  | 0.4%  | 0.3%  | 0.1%  |

### Decision

`ml-service/model/admission_sim.py` replays a request sequence through an
LRU cache of the label's capacity with an admission rule (same eviction as
the Go LRU; no TTL and no timing). `train.py` scores the whole training
period, replays it for each candidate threshold (0.05 to 0.95 in steps of
0.05) and keeps the one with the highest hit rate on the validation tail;
the cache is warmed by the earlier rows and ties go to the lowest
threshold. The threshold is saved as `admit_probability_threshold`, and
serving admits when the probability is at least that value. A rule "admit
when `frequency_1min` >= k" is tuned the same way and reported next to the
model.

### Why

Hit rate is what the cache is for. The decision is not "will this key be
reused" but "is it worth displacing another key": at the best thresholds
the policy admits only about 0.5 to 1% of misses, so a classification
metric says little about it.

### Trade-offs / Limitations

- The simulation ignores TTL, latency and timeouts, and the simulator has
  not yet been compared with a real LRU run.
- Only a narrow range of thresholds works (see the table), and the choice
  depends on the validation tail.
- Training run on real data, logged as Experiment 2 (60,000 requests with
  bursts, seed 142, model `lightgbm-40b5939e`): threshold 0.25, validation hit rate 56.79% (LRU
  43.51%, rule `frequency_1min` >= 6 56.97%). On the last 20% of the run:
  LRU 46.72%, the rule 58.65%, the model 58.34% (admits 0.6% of misses).

> **Update:** the simulator has since been compared with real runs of
> the Go service (see "The Offline Simulator Is Checked Against Real
> Service Runs"): the LRU hit/miss sequence was identical on one bursty
> run of 20,000 requests. That check covers one seed and one capacity.

---

## Admitted Keys Never Expire (`ttl_ms` Is 0)

### Decision

`inference.py` returns `ttl_ms=0` for every decision in both modes. The
cache manager treats 0 as no TTL, so admitted keys stay until LRU evicts
them, and the model is admission-only. `label_ttl_sec` is still written for
a future TTL model.

### Why

TTL is not model-driven, and a fixed one adds a second variable to every
comparison: the flat five-minute TTL dropped hot keys after five minutes
and cost a miss per hot key (see "TTL Is a Flat Default in Both Decision
Modes").

### Trade-offs / Limitations

- The project goal includes TTL. Until a TTL model exists, "ml" is an
  admission policy on top of LRU eviction.
- Models trained before this change are refused at startup, because the
  required metadata key `admit_probability_threshold` replaces
  `reject_score_threshold`; the service says to re-run `train.py`.

---

## Offline Study of the Admission Policy (Findings)

### Setup

The study used scratch code that is not in the repository: request
sequences from `workload_plan`, features computed the same way as
`build_dataset.py`, and an LRU simulation with capacity 250. Posts: 5,000,
Zipf 0.9, 100 requests per second, 60,000 requests, hit rate counted after
the first 1,000 requests. Training seeds were 42 (stationary) and 142
(bursts), test seeds 43 (stationary) and 143 (bursts); media sizes were
synthetic.

### Results

| policy                                                     | stationary     | bursts         |
| ---------------------------------------------------------- | -------------- | -------------- |
| LRU                                                        | 42.97%         | 45.88%         |
| LFU (as in the Go service)                                 | 52.53%         | 52.71%         |
| rule `frequency_1min` >= 4 (k chosen on the test sequence) | 53.91%         | 56.12%         |
| model, 300 s label, threshold 0.5                          | 45.88%         | 48.71%         |
| model, capacity-aware label, threshold from validation     | 54.4% to 54.8% | 56.3% to 56.9% |
| hindsight: the 250 most requested keys held all run        | 56.92%         | 58.61%         |

Label windows of 2 to 10 s versus the exact criterion (within 0.4 points),
training on stationary versus burst traffic, and fitting on all requests
versus only those that miss under LRU (under 0.2 points each) made little
difference.

Eight independent seeds per workload (2001 to 2008), with a proxy model:
the repository's pipeline trained on a dataset built without MongoDB from
the seed-142 sequence. Mean ± standard deviation over seeds:

|            | LRU          | LFU          | rule >= 6    | rule >= 4    | model        |
| ---------- | ------------ | ------------ | ------------ | ------------ | ------------ |
| stationary | 43.07 ± 0.28 | 52.19 ± 0.41 | 53.06 ± 0.32 | 53.94 ± 0.27 | 54.78 ± 0.33 |
| bursts     | 45.26 ± 0.93 | 53.46 ± 0.55 | 54.46 ± 0.62 | 55.61 ± 0.65 | 56.33 ± 0.64 |

Paired difference of the model over each policy, stationary / bursts, in
points: LRU +11.7 / +11.1, LFU +2.6 / +2.9, rule >= 6 +1.7 / +1.9, rule

> = 4 +0.8 / +0.7. The model was better in all 8 seeds of every comparison.

### Observations

- Most of the signal is in one feature. On the validation set of the real
  training run, `frequency_1min` alone has an AUC of 0.9445 against 0.9495
  for the full model, and it carries most of the gain importance.
- The model's advantage over a rule depends on how well the rule is tuned:
  `frequency_1min` >= 6 (chosen on validation) is weaker than >= 4.
- A burst-specific advantage is not visible: over rule >= 4 it is +0.84
  points on stationary traffic and +0.71 on bursts. The features only have
  1-minute and 5-minute windows.
- On the last 20% of the real training run the model was 0.3 points below
  the rule (58.34% against 58.65%); that is one 120 s segment, and the
  multi-seed comparison is the better guide.

### Limitations

- The multi-seed numbers come from a proxy model; the real model
  `lightgbm-40b5939e` has not been evaluated on those seeds.
- One configuration (posts, capacity, Zipf parameter), and a simulation
  that has not been compared with the real system.
- Because the study code is not in the repository, it is not logged in
  `experiment-log.md`. The evaluation should include LRU, LFU and the tuned
  frequency rule next to the model, on seeds different from the training
  seeds.

> **Update:** the real model has since been evaluated on independent seeds
> (see "Offline Multi-Seed Policy Comparison" and Experiment 3 in
> `experiment-log.md`). Its paired advantage was about 11 to 12 points over
> LRU, 2.7 to 3.1 over LFU and 1.3 to 1.5 over the tuned rule, in all 16
> paired runs, and its advantage over the rule was about the same with and
> without bursts. The scratch study code itself is still not in the
> repository.

---

## Offline Multi-Seed Policy Comparison

### Problem

Policies had only been compared in scratch code, with a proxy model, and
the baseline rule had been tuned on the sequence it was compared on (see
"Offline Study of the Admission Policy (Findings)"). The real model had
not been evaluated on seeds it had never seen.

### Decision

`evaluation/offline_compare.py` builds the request plan for each
evaluation seed (stationary and with bursts) with
`workload_plan.build_plan`, computes the four window features, scores
every request with the real model through `inference.decide` (the
single-request path the service uses), and replays the sequence through
LRU, LFU, a tuned `frequency_1min >= k` rule and the model on top of LRU,
using `admission_sim.simulate_lru` and an LFU simulator. It reports the
mean and standard deviation over seeds and the model's paired difference
to each baseline, with the hit rate counted after a warm-up (default
2,500 requests) and over all requests.

- Seeds below 1000 are rejected in code, since training uses 42 and 142.
- The rule's `k` is tuned the way `train.py` tunes it: on the validation
  tail (last 15%) of the train period (first 80%) of the training plan
  (seed 142), never on an evaluated sequence. The tool also scores the
  last 20% of that plan as a reproduction check against Experiment 2.
- Post ids and `media_size_kb` are read from MongoDB once by
  `evaluation/fetch_media_sizes.py`, which writes
  `data/eval/media_sizes.json` together with the post id fingerprint
  computed by the generator's own hash function.

### Why

- Features use the windowing of `build_dataset.py`, and
  `test_offline_compare.py` checks them against that file's
  `build_features` for exact equality.
- Time is simulated (request index divided by the rate, millisecond
  resolution like the log), so a run is exactly reproducible; two runs of
  the tool, one before and one after the commit, gave identical figures.
- The model is scored one request at a time because that is the path that
  runs in the service.
- Fetching from MongoDB is a separate script because the ML virtual
  environment has no pymongo and the system interpreter, which has it, has
  no lightgbm. The fingerprint shows whether the id order matches the one
  the generator used.
- LFU follows `lfu.go`: frequency counts only while a key is cached, new
  keys start at 1, a miss on a full cache evicts first and then inserts,
  and ties evict the least recently used key.

### Trade-offs / Limitations

- Simulation only: no timing jitter, TTL, timeouts or fallbacks. Decision
  latency and the fallback share need a run of the real system.
- The simulator has not been compared with a real LRU run, and the LFU
  simulator follows `lfu.go` by reading it, not by a live comparison.
- The rule is tuned on a plan whose first 80% the model was trained on,
  and the tuning replay uses every request, while `labeling.py` drops 250
  censored rows. The tuned `k` came out as 6, the same as in Experiment 2.
- One configuration (5,000 posts, Zipf 0.9, capacity 250) and one model; a
  model is trained for one capacity.
- The Python feature port is checked against `build_dataset.py`, not
  against `tracker.go`.
- A full run (17 plans of 60,000 requests) took about 140 s, mostly in
  model scoring.

> **Update:** the simulator and the LFU implementation were later checked
> against real runs (see "The Offline Simulator Is Checked Against Real
> Service Runs"), so the LFU simulator no longer rests on reading
> `lfu.go` alone. The check covers one seed, one run length and one
> capacity.

> **Update:** a scratch study later found a stronger simple baseline than
> the rule used here: "admit when `frequency_10s` >= 2" beat "admit when
> `frequency_1min` >= 6" by about 0.7 to 1.0 points, so the model's margin
> over the best simple rule is smaller than the 1.3 to 1.5 points reported
> for the 1-minute rule (see "Short-Window Frequency Features Did Not Help
> the Admission Model (Scratch Study)").

> **Update:** `offline_compare.py` now also reports a rule on a 10-second
> window (`rule10`, with `k` tuned on the training plan like the 1-minute
> rule). It exists only offline, because the Go tracker has no 10-second
> window. Experiment 5 re-ran the comparison with it on the formal seeds;
> the figures for LRU, LFU, the 1-minute rule and the model were identical
> to Experiment 3.

---

## The Offline Simulator Is Checked Against Real Service Runs

### Problem

Every offline comparison relies on the simulator predicting what the Go
service does. Until now it had been checked against hand-written cases
and against Experiment 2's own figures, but never against a real run of
the service.

### Decision

`evaluation/compare_real.py` rebuilds the request plan of a run from its
seed and checks that the keys in the service's live log are exactly the
planned keys, in order (and, with `--run-config`, that `plan_sha256`
equals the generator's). It stops if they differ, because hit/miss
sequences are meaningless once requests are misaligned (a failed request
is not logged). It then compares the logged hit/miss sequence with the
simulated one request by request, not only by hit rate.

- `lru` and `lfu`: the algorithms are deterministic and requests are
  sequential, so the sequences are expected to be identical. Any
  difference is a bug in the simulator, the plan or the service.
- `ml`: two simulations are compared with the real run. One is what
  `offline_compare.py` does (simulated time, the model decides every
  admission). The other uses the logged timestamps and lets every logged
  `fallback-lru` admit its key, because a fallback admits without asking
  the model. The tool also counts decisions per source and the share of
  `fallback-lru` among misses after the first 100 requests; above 1% the
  run does not count, and the lazy gRPC connection is why the first
  requests are left out.
- Each run uses its own empty log file and the live log, not the
  generator's snapshot (see "Workload Generator: Bounded Zipf Sampling,
  Burst Toggle and Per-Run Output").

### Why

Equal hit rates can hide differences that cancel out, and they do not say
where the two sequences part. The first differing request does.

### Results

Experiment 4 (seed 1001, 20,000 requests at 100 per second, capacity 250,
one real run each; the model is `lightgbm-40b5939e`):

| run             | hit rate after warm-up, real / simulated       | hit/miss sequence           |
| --------------- | ---------------------------------------------- | --------------------------- |
| `lru`, bursts   | 45.27% / 45.27%                                | identical                   |
| `lfu`, bursts   | 53.99% / 53.99%                                | identical                   |
| `ml`, no bursts | 53.09% / 53.05% (simulated time, no fallbacks) | 29 of 20,000 differ (0.14%) |
| `ml`, bursts    | 55.05% / 55.03% (simulated time, no fallbacks) | 10 of 20,000 differ (0.05%) |

With the logged timestamps and the real fallbacks, both `ml` sequences
were identical. Fallbacks: 16 of 9,742 misses (all in the first 21
requests) and 2 of 9,416 misses (requests 7,490 and 7,491).

A scratch check (code not in the repository) on the same logs tried the
four combinations of simulated or logged time with or without the real
fallbacks. With the real fallbacks added there were 0 differing requests
in all four cases for both runs, whichever time was used; without them
there were 29 and 10 in both timing variants. So in these runs the
fallbacks explain every difference and the timestamps none. None of the
10 differing keys in the bursty run was a key admitted by a fallback, so
the effect reached them through what the cache held (probably a slot
occupied for longer); that mechanism was not examined.

### Trade-offs / Limitations

- One seed, one run length, one capacity and one model.
  `lru`/`lfu` on stationary traffic were not run: the algorithms do not
  depend on whether there are bursts, a choice made before the LFU and
  `ml` results were known.
- Identical hit/miss sequences show no visible difference. They do not
  prove that every model decision matched, because a decision on a key
  that is never requested again leaves no trace.
- Latency, TTL and timeouts were not examined beyond the fallback share.
  The causes of the fallbacks were not established.
- The 1% fallback limit and the bars used to judge the `ml` differences
  (more than 1% of requests, or more than 0.5 points of hit rate) were
  set before the runs and are guesses, not derived from data.

---

## Short-Window Frequency Features Did Not Help the Admission Model (Scratch Study)

### Problem

The central hypothesis is that time-windowed features let the model adapt
to a burst faster than frequency or recency alone. The only windows are 1
and 5 minutes, and in the offline study no burst-specific advantage was
visible. A 5 to 10 s window is the natural lever, but adding it to the
tracker, the proto, both generated stubs, the pipeline and `inference.py`
is a large change, so it was tried offline first.

### Decision

A scratch study (code in `data/scratch_windows/`, not in the repository,
so not logged in `experiment-log.md`) trained three models the way
Experiment 2's model was trained: the same plan (seed 142, bursts), and
the repository's `labeling.py`, `time_split.py` and `train.py` split,
class weight, LightGBM settings and threshold search by simulated hit
rate. Only the feature set differed:

- A: the six current features.
- B: A plus `frequency_10s`.
- C: A plus `frequency_5s` and `frequency_10s`.

Rules "admit when the feature is at least k" on `frequency_1min`,
`frequency_10s` and `frequency_5s` were tuned the same way. Everything was
evaluated on seeds 1101 to 1108 (kept apart from the formal evaluation
seeds 1001 to 1008), 60,000 requests each, stationary and with bursts
(`burst_share` 0.10), capacity 250, 2,500 requests of warm-up excluded,
with the batch scoring path.

The decision bars were fixed before the run: a short-window model is worth
a real implementation only if, over model A, its mean gain under bursts is
at least 0.5 points, it wins in at least 7 of 8 seeds under bursts, and its
gain under bursts exceeds its gain on stationary traffic by at least 0.3
points. The bars are guesses, not derived from data. **No short-window
feature is added to the tracker, the proto or the model.**

### Results

Reproduction check: model A reached best iteration 101, threshold 0.25 and
a validation hit rate of 56.92% (admitting 0.55% of misses), against 102,
0.25, 56.79% and 0.5% in Experiment 2; the 1-minute rule's `k` was 6 as
there (validation 57.02%). The scratch data comes from the offline plan,
not from a real log, so exact equality was not expected.

Hit rate after warm-up, mean over 8 seeds, in %:

| policy                     | stationary | bursts |
| -------------------------- | ---------- | ------ |
| LRU                        | 43.05      | 46.21  |
| rule `frequency_1min` >= 6 | 53.55      | 55.65  |
| rule `frequency_10s` >= 2  | 54.28      | 56.63  |
| rule `frequency_5s` >= 2   | 52.58      | 54.72  |
| model A                    | 55.03      | 57.27  |
| model B                    | 55.04      | 57.31  |
| model C                    | 55.03      | 57.28  |

Paired difference over model A, in points (seeds won out of 8): B +0.01
(5/8) stationary and +0.04 (7/8) under bursts; C -0.01 (3/8) and +0.01
(5/8). Against the bars, model B passed only the "7 of 8 seeds" bar; both
models failed the 0.5-point and the 0.3-point bars by a wide margin. In
model B `frequency_10s` was the second most important feature by gain, so
the model used it without gaining hit rate.

An observation that was not planned, so it is post hoc: the rule on
`frequency_10s` beat the rule on `frequency_1min` by 0.73 points on
stationary traffic and 0.98 under bursts, in 8 of 8 seeds in both cases.
Model A's lead over that stronger rule is about 0.75 points on stationary
traffic and 0.64 under bursts (differences of the means; A also ahead in 8
of 8 seeds, read by hand from the per-seed lines), against 1.48 and 1.62
over the 1-minute rule. The lead is not larger under bursts, and the
difference between the conditions was not tested.

### Trade-offs / Limitations

- Simulation only, one configuration (5,000 posts, Zipf 0.9, capacity 250)
  and one burst shape (`burst_share` 0.10, 30 s). Smaller or shorter
  bursts, where the 1-minute window reacts more slowly, were not tried.
  A burst at this share sends about 10 requests per second to one key, so
  the 1-minute count passes a threshold of 6 in about a second; this is an
  explanation that was not tested.
- Decision latency was not measured, and the extra features would add to
  the request and to the model's scoring cost.
- The rules on `frequency_10s` and `frequency_5s` would need windows the
  tracker does not have, so they exist only offline.
- The formal comparison (Experiment 3) used the 1-minute rule only. A
  formal run with the stronger rule is still to be done on the formal
  seeds.

> **Update:** the formal run was done in Experiment 5 (seeds 1001 to 1008).
> The 10-second rule beat the 1-minute rule by 0.61 points on stationary
> traffic and 0.84 under bursts, in 8 of 8 seeds in both. The model's lead
> over it was 0.72 points on stationary traffic and 0.61 under bursts, also
> 8 of 8 in both, so the lead over the best simple rule is about half of
> what Experiment 3 reported against the 1-minute rule, and it is not
> larger under bursts. The lead over LRU and LFU is unchanged.

> **Update:** the burst hypothesis is no longer the central claim of the
> project; see "Project Scope: Response Time of MongoDB Reads". Wording
> above that calls it central describes the state when the study was run.

---

## Project Scope: Response Time of MongoDB Reads

### Problem

The topic of the project is improving MongoDB response time with
intelligent caches based on machine learning. The work had drifted toward
a narrower claim, that the model adapts better to viral bursts, which was
a planned extension and not the topic. The evidence so far was almost
entirely hit rate; response time had not been measured on the running
service.

### Decision

- The primary metric is response time (mean, p95 and p99), measured on the
  running service. Hit rate is a supporting metric: a hit only matters
  because it replaces a slower read.
- The comparison set is no cache (`none`), LRU, LFU, the ML admission
  policy and, as the strongest cheap baseline, a simple frequency rule.
- Bursts stay an optional workload (`--enable-burst`) and a sensitivity
  analysis. Deeper research on viral traffic is a separate project that
  continues on the branch `viral-research`; the state before this change is
  tagged `pre-refocus`. Experiments 3 to 5 remain valid as hit-rate
  evidence.

### Why

Response time is what a user of the database sees, and a policy can win on
hit rate and lose on latency: the admission decision costs time on every
miss.

### Status of the claims

- Hit rate above LRU and LFU: supported by simulation on independent seeds
  (about 11 to 12 and 2.7 to 3.1 points, Experiments 3 and 5) and by the
  comparison with real runs (Experiment 4).
- Lead over the best simple rule: about 0.6 to 0.7 points (Experiment 5).
- Response time: not yet measured. A pilot and a derived estimate are in
  "A No-Cache Policy and Per-Request MongoDB Read and Decision Times".

> **Update:** response time was measured in Experiment 6 (stationary
> workload, local MongoDB, 3 seeds, server-side mean over the last 10,000 of
> 30,000 requests). LFU, the in-process rule and LRU were 0.44, 0.38 and 0.34 ms
> faster than no cache on all 3 seeds; the ML policy was 0.50 ms slower, on
> none of the seeds faster, so on the local database the claim that the model
> improves response time is not supported. Its hit rate (55.5%) was about 0.3
> points above the rule's (55.2%) in the real service. A slower database,
> where the model could still pay off, was not measured (see "Response-Time
> Measurement Campaign (Experiment 6)").

> **Update:** the response-time claim was measured again with a frequency gate
> in front of the model call (Experiment 7; see "A Frequency Gate in Front of
> the Model Call (Experiment 7)"). The ML policy then beat no cache and LRU on
> the server side on all 3 seeds, but not the rule or LFU, so the claim holds
> against the first two baselines only.

> **Update:** the response-time claim was measured a third time after the
> per-request work was made cheaper and the model decision was moved to a
> background worker (Experiment 8; see "Admission Decisions Off the Response
> Path (Experiment 8)"). On all 3 seeds the ML policy was faster than no cache
> (-0.516 ms), LRU (-0.126 ms) and LFU (-0.0235 ms) on the server side, and level
> with the rule (+0.003 ms, faster on 2 of 3 seeds, which is parity). Its p99
> (1.381 ms) was the lowest of the five policies. The claim therefore holds
> against no cache, LRU and LFU, and the ML policy and the rule are equivalent
> on response time.

> **Update:** the lead over the best simple rule is small everywhere it was
> measured: about 0.1 to 0.4 points of hit rate on the real service, not the
> 0.6 to 0.7 points of the offline short-window comparison. A ceiling
> calculation shows that on the stationary Zipf workload no admission policy
> could gain more than about 1.5 points (0.016 ms) over the rule (see "A Ceiling
> on Admission Policies Under Independent Requests (Calculation and
> Re-analysis)"). A scratch study on real Twitter cache traces found 3.5 to 3.8
> points of room for an oracle, but the model used 0.00 to 0.39 points of it (see
> "Real Production Traces (Twitter Cache Traces, Scratch Study)"). The
> conclusion about the rule is therefore a measured parity, not an open
> question.

> **Update:** richer features (value size, key namespace, client, write
> history, longer key history, access gaps) did not change this conclusion on
> real traces: the model's lead over the best simple policy stayed between 0.0
> and 1.0 points (mean of 5 samples per cluster) and was 0.00 on a cluster that
> was not used to choose anything (see "Richer Features and Training
> Diagnostics on Real Traces (Scratch Study)").

> **Update:** a learned eviction policy (a model chooses which cached key to
> evict, every miss is admitted) was ahead of the best simple policy on real
> traces in hit-rate simulation: +2.73 to +4.26 points on the three training
> clusters and +6.16 points on a confirmation cluster fixed beforehand,
> positive on 20 of 20 samples (see "Learned Eviction on Real Traces (Scratch
> Study)"). The conclusions above about admission are unchanged. No
> response-time claim follows from it: the simulation ignores writes, TTL and
> value sizes, the cost of scoring candidates is unmeasured, and the service has
> no hook for choosing an eviction victim.

> **Update:** the response-time claim was measured a fourth time with a fixed
> 3 ms wait added to every MongoDB read (Experiment 9; see "Response Time with a
> Slower Database (Experiment 9)"). On all 3 seeds the ML policy was faster than
> no cache (-2.389 ms), LRU (-0.492 ms) and LFU (-0.095 ms) on the server side,
> and level with the rule (-0.0155 ms, faster on 2 of 3 seeds, which is parity).
> The wait is constant and simulated, and the result does not separate the ML
> policy from the rule.

> **Update:** the response-time claim was measured a fifth time, as a
> repetition of Experiment 9 on new seeds (1004 to 1006; Experiment 10 in
> `experiment-log.md`). On all 3 seeds the ML policy was faster than no cache
> (-2.433 ms), LRU (-0.528 ms) and LFU (-0.105 ms) on the server side, and
> level with the rule (-0.0096 ms, faster on 3 of 3 seeds, which is parity).
> The differences were within 0.05 ms of those of Experiment 9, so the claim
> against no cache, LRU and LFU repeated on seeds that were not used before
> for latency. The system clock was synchronised before the campaign and not
> at the check after it; the state during the runs was not recorded (see the
> entry for what was checked). The conclusion about the rule is unchanged:
> parity.

> **Update:** the burst workload was compared again offline with a warm-up of
> 20,000 requests (Experiment 11 in `experiment-log.md`) and a scratch study
> measured how soon a burst key is admitted (see "Detection Delay of Bursts
> (Scratch Study)"). The model's lead over the rule was +0.24 points of hit
> rate with bursts (ahead on 7 of 8 seeds) against +0.11 without (6 of 8); the
> bar of 0.5 points was missed, so the model has no burst-specific advantage
> over the rule. The model cannot admit a burst key before the key's first
> burst request, because all its features look backwards; it admits at about
> the third (a median of 0.28 s after the burst starts), as fast as the
> 10-second rule and earlier than the 1-minute rule. The scope decision
> stands: burst work stays on the separate branch.

> **Update:** learned eviction (claim D) was also tested combined with a
> frequency admission rule on the three synthetic regimes (see "Learned
> Eviction Combined with an Admission Rule (Scratch Study)"): the bar was
> missed in all three, so the claim stays supported only on real traces in
> hit-rate simulation. It is not supported on the stationary workload, on two
> drifting workloads, or with admission, and it is not in the service.

### Trade-offs / Limitations

- The burst code, the burst metrics work and the viral-traffic questions
  are not part of the scope of this project's conclusions.
- Entries written before this change that call the burst hypothesis
  central are left as they are and carry an update note.

---

## A No-Cache Policy and Per-Request MongoDB Read and Decision Times

### Problem

To say that a cache improves response time there has to be a baseline that
always reads MongoDB, and the log could not separate the cost of the
MongoDB read from the cost of the admission decision.

### Decision

- Policy `none`: a cache that stores nothing (`cache.NewNop`), selected like
  the other policies (`CACHEPILOT_CACHE_POLICY=none`). Its source in the log
  is `none`.
- Two new log fields: `fetch_ms` (the MongoDB read) and `decision_ms` (the
  wait for the admission decision, including the wait for the timeout when
  the call falls back). Both are 0 for a hit, and `decision_ms` is 0 for the
  policies without a decider. Logs recorded before this change lack the
  fields and must be read as unknown, not as zero.
- The workload generator has an optional `--keep-alive` flag that sends all
  requests over one HTTP session. It is off by default so earlier runs stay
  comparable, and it does not change the request plan.

### Why

A measured baseline is better than taking the latency of LRU misses as an
approximation. Separate timings make the break-even point between the
decision cost and the saved reads computable from measured parts.

### Pilot measurements

These come from short throwaway runs (one seed; 1,000 requests with
`none` and two runs of 2,000 requests with `lru`, 100 requests per second,
5,000 posts, Zipf 0.9), so they are not logged as experiments:

- `none`, after the first 100 requests: `fetch_ms` mean 1.081 ms (p50 1.11,
  p95 1.40, p99 1.55); server-side latency mean 1.121 ms; client latency
  avg/p50/p95/p99 5.67 / 6.12 / 7.28 / 8.32 ms. About 4.5 ms of the client
  time is therefore outside the service (HTTP and the Python client; not
  decomposed further).
- `lru`, without and with `--keep-alive`: client latency avg 5.24 and 4.40
  ms (p95 7.28 and 5.68). The hit rates were 0.420 and 0.443 and the mean
  server latency 0.675 and 0.631 ms, so the lower client time comes from the
  persistent connection and not from more hits. The run with the persistent
  connection did not show the extra delay of about 40 ms that a server
  writing headers and body in separate segments produced in a local test.

### Derived estimate (not a measurement)

If the read takes T ms, a hit costs about 0.06 ms (from the `lru` pilot) and
a miss costs T + 0.04, the ML policy adds a decision cost D to every miss.
Taking D = 2.2 ms (an estimate from the earlier smoke test, where model-decided
misses had a median of 3.36 ms; not yet measured with `decision_ms`) and the
hit rates after warm-up from Experiment 3 on stationary traffic (LRU 43.03%,
LFU 52.26%, 1-minute rule 53.63%, model 54.96%), the model is faster than:

| baseline                                                               | when the MongoDB read takes more than |
| ---------------------------------------------------------------------- | ------------------------------------- |
| no cache                                                               | about 1.8 ms                          |
| LRU                                                                    | about 8.3 ms                          |
| LFU                                                                    | about 37 ms                           |
| a frequency rule decided inside the Go process (decision cost about 0) | about 75 ms                           |

With the bursty hit rates the figures are about 1.7, 8.5, 30 and 65 ms. The
local MongoDB measured above takes about 1.1 ms, so on it the model would
be slower than all four; a rule decided in-process would be faster than the
model unless the database is very slow. These are consequences of the
assumed D and of the measured hit rates, and they are replaced by
measurement once `decision_ms` is available for the model.

> **Update:** measured in Experiment 6. The mean decision time on misses was
> 2.015 ms for the model (2.2 ms was assumed above) and 0.019 ms for the rule;
> the hit cost was 0.05 to 0.07 ms (0.06 assumed). Break-even read times
> computed from the measured parts of each policy: the model is faster than no
> cache above 1.69 ms, than LRU above 7.77 ms and than LFU above 34.2 ms,
> close to the estimates above (1.8, 8.3 and 37 ms). Against the rule the
> formula gives 229 ms, which is not meaningful because the hit rates differ
> by only about 0.3 points. The local read took 0.91 to 1.08 ms depending on
> the policy.

### Trade-offs / Limitations

- The pilots are small, on a local database and a sequential client.
- The generator sends one request at a time at 100 per second, an interval
  of 10 ms, while the client latency is already 4.4 to 5.9 ms. Emulating a
  slower database by adding a fixed delay to the read would push requests
  past the interval, the achieved rate would fall, and the ML features
  (counts per real-time window) would change with it. A concurrent
  generator keeps the rate, but then several misses for the same key can be
  in flight at once and the hit/miss sequence no longer equals the
  sequential simulation. Emulation is therefore deferred.

---

## The Frequency Rule Policy and the Slow Warm-Up of Admission Policies

### Problem

For response time the model's decision is paid on every miss (an estimated
2.2 ms per call, not yet measured with `decision_ms`), while its hit-rate
lead over a simple frequency rule is small. To measure the strongest cheap
baseline on the running service, the rule has to be decided inside the Go
process, with no call to the ML service.

### Decision

- Policy `rule`: admit a missed key when it was requested at least
  `cache.rule_min_frequency` times in the last minute (default 6, the `k` of
  Experiments 3 to 5; environment variable
  `CACHEPILOT_CACHE_RULE_MIN_FREQUENCY`). Values are stored in an LRU and
  never expire; the log's source is `rule`.
- It is a `Decider` (`cache.NewRuleDecider`) and goes through the same
  tracker and manager path as `ml`, so the `NewManager` signature did not
  change. The manager's checks for "uses a decider" now cover both policies.
- `compare_real.py --policy rule` compares the logged hit/miss sequence with
  a simulation on simulated time and on the logged timestamps.

### Pilot (throwaway, not logged as an experiment)

One run of 2,000 requests (seed 1001, no bursts, 100 per second, persistent
connection): the sources were only `rule` and `cache-hit`; `decision_ms` on
misses averaged 0.018 ms (maximum 0.531 ms); the hit rate after the first
200 requests was 0.262. The simulator gives 0.262 for the same plan and
`k` = 6. This is a comparison of one aggregate figure, not of the sequence.

### Slow warm-up of admission policies (simulation, derived)

Hit rate per window of 3,000 requests (30 s at 100 per second) on the same
stationary plan, 5,000 posts, Zipf 0.9, capacity 250:

| window (requests) | LRU   | LFU   | rule (1 min, k = 6) |
| ----------------- | ----- | ----- | ------------------- |
| 0-3,000           | 0.420 | 0.463 | 0.283               |
| 3,000-6,000       | 0.435 | 0.512 | 0.436               |
| 6,000-9,000       | 0.425 | 0.511 | 0.481               |
| 9,000-12,000      | 0.422 | 0.525 | 0.507               |
| 12,000-15,000     | 0.416 | 0.509 | 0.506               |
| 15,000-18,000     | 0.417 | 0.522 | 0.519               |
| 18,000-21,000     | 0.424 | 0.529 | 0.536               |
| 21,000-24,000     | 0.424 | 0.530 | 0.554               |
| 24,000-27,000     | 0.452 | 0.534 | 0.563               |
| 27,000-30,000     | 0.434 | 0.535 | 0.555               |

LRU is at its level immediately, LFU within the first minute, and the rule
needs about 200 s (20,000 requests) to settle, because a key has to be
requested often enough to be admitted before the cache holds the hot set.
The model admits an even smaller share of misses, so it probably behaves
like the rule; that was not measured.

Consequences: the 2,500-request warm-up of the hit-rate experiments is
shorter than the convergence of the admission policies, so their means
include part of it. All policies share this, so the comparisons stay fair,
but the steady-state lead of the admission policies is probably larger than
reported. Latency measurements therefore use runs of 30,000 requests and
count only the last 10,000 (the first 20,000 are warm-up). This choice was
made from the simulation above, before any latency of the policies was
measured.

### Trade-offs / Limitations

- The pilot is one short run; the sequence-level comparison of the rule with
  the simulator on a real log still has to be run.
- The window table is for one seed and the stationary workload.

> **Update:** in Experiment 6 (3 seeds, 30,000 requests, last 10,000 counted)
> the rule's decision took 0.019 ms on average per miss against 2.015 ms for
> the model, and the real hit rates were 55.2% for the rule, 55.5% for the
> model, 52.8% for LFU and 43.5% for LRU.

---

## Response-Time Measurement Campaign (Experiment 6)

### Problem

The response-time claim of the project had only a pilot and a derived
estimate behind it (see "A No-Cache Policy and Per-Request MongoDB Read and
Decision Times"). Measuring it takes many runs of several minutes each, with
fresh services, an unchanged machine and a way to tell a valid run from a
broken one, and the earlier tools only covered hit rate.

### Decision

- `evaluation/run_latency.py` runs a campaign: for each seed every policy
  runs on the same request plan, one after the other, each with a fresh Go
  service (and a fresh ML service for `ml`) and its own log. The order of the
  policies inside a seed is random but fixed by `--order-seed` and saved in
  `campaign.json`, so machine drift does not stick to one policy. A finished
  run has a `DONE` marker; a resumed campaign skips those runs, moves
  unfinished ones to `_discarded/` and redoes them. A resumed campaign stops
  if the settings, the order, the Go binary hash or the model hash differ
  from the start; a changed git state alone only warns. The state of the
  machine (load, CPU governor, power supply) is recorded before and after
  every run and never changed.
- `evaluation/aggregate_latency.py` checks every finished run (all requests
  answered and logged, client and server keys equal position by position,
  clean Go exit, no failures, rate within 2% of nominal, expected sources, for
  `ml` one `lightgbm-` model name and at most 1% of `fallback-lru` among the
  misses of the measured window) and lists runs that `campaign.json` names but
  that have no `DONE` marker. Valid runs are summarised over the measured
  window: the requests after the warm-up (20,000 of 30,000). It reports mean
  and standard deviation over seeds and the paired difference to a reference
  policy (`none`) with the number of seeds won.
- Server-side latency (the manager's time) is the primary measure, because it
  contains only what the policy changes; client-side latency is reported
  beside it and adds about 2.7 to 3.1 ms of HTTP and client overhead that
  does not depend on the policy.
- A derived section calculates, from measured parts only, the MongoDB read
  time at which the ML policy and another policy have the same mean
  server-side latency. A policy with hit rate h, hit cost t, other miss
  overhead o and decision time d on misses has the mean h*t + (1-h)*(T + o +
  d) for a read time T, so with c = o + d the break-even is T = (h_ml*t_ml +
  (1-h_ml)*c_ml - h_o*t_o - (1-h_o)*c_o) / (h_ml - h_o). The ML policy is
  faster above T when its hit rate is higher and below T when it is lower.
  Every part is measured per policy and only seeds that every policy has are
  used.

### Why

Fresh services and a fixed random order give every policy the same cold-start
conditions, without letting one policy always run first or last. Checking
validity from the logs (alignment, rate, fallbacks) tests the measurement
itself and does not depend on the result. Using per-policy parts matters
because only `rule` and `ml` observe every request in the tracker, so their
hit cost and overhead are not the same as for the other policies.

### Trade-offs / Limitations

- The generator is sequential at 100 requests per second against a local
  MongoDB (a read of about 1 ms), so the campaign says nothing directly about
  a slow or remote database; the break-even times are a calculation about that
  regime. Emulating a slower database is deferred for the reasons given in "A
  No-Cache Policy and Per-Request MongoDB Read and Decision Times".
- The rate check uses wall-clock timestamps. A jump of the system clock of
  about 90 minutes, with clock synchronisation off, made two runs invalid in
  the campaign (their monotonic run time was normal) and they had to be
  repeated. The cause of the jump is unknown. The `rule` and `ml` features use
  the same timestamps, so a jump inside such a run can also disturb them.
  Clock synchronisation should be on, or the timestamps checked, before a
  long campaign.
- The measured MongoDB read differs between policies (0.91 ms for `none`,
  0.97 to 1.08 ms for the others). A possible explanation is that the misses
  of a caching policy are of less popular posts and therefore slower to read;
  it was not examined.
- The break-even against a policy with almost the same hit rate (the rule, 0.3
  points below the model) is not stable: the denominator is small and the
  result was 229 ms, which should not be read as a threshold.
- The campaign used 3 seeds, one workload (stationary), one configuration
  (5,000 posts, capacity 250, Zipf 0.9) and one machine, and took about 76
  minutes for 15 runs. Bursty traffic is outside the scope of this measurement
  (viral traffic is studied on the branch `viral-research`).
- Revisit when the decision is moved off the response path, when a slower
  database can be emulated, or when the model changes: the conclusion that the
  model is slower than no cache holds only for the model, the 2.0 ms decision
  and the local database measured here.

### Results

Logged as Experiment 6 in `experiment-log.md`: on the local database the
model was 0.50 ms slower than no cache on the server side (0 of 3 seeds
faster, with a measured decision of 2.015 ms per miss) while LRU, LFU and the
in-process rule were 0.34 to 0.44 ms faster, so the response-time claim for the
model is not supported there.

> **Update:** the conclusion that the model is slower than no cache holds for
> the model with a 2.0 ms decision on every miss. With a frequency gate that
> sends only a small share of the misses to the model, the ML policy was faster
> than no cache and LRU on all 3 seeds (Experiment 7; see "A Frequency Gate in
> Front of the Model Call (Experiment 7)"). It was still not faster than the
> rule or LFU.

---

## A Frequency Gate in Front of the Model Call (Experiment 7)

### Problem

In Experiment 6 every miss under the ML policy waited 2.0 ms for the model,
while the model admits only about 1% of the misses, so most calls end in
"reject". The hit-rate lead over the rule was too small to pay for that.

### Decision

- `cache.GatedDecider` wraps a `Decider`. A missed key whose
  `Frequency1Min` is below the gate is rejected at once, with source
  `ml-gate` and no TTL; any other key goes to the wrapped decider and its
  decision and error are returned unchanged. The manager did not change.
- It is switched on by `cache.ml_gate_min_frequency` (environment variable
  `CACHEPILOT_CACHE_ML_GATE_MIN_FREQUENCY`). The default 0 means off, a negative
  value is refused, and only policy `ml` uses it. `main.go` wraps the gRPC
  client when the value is above 0.
- `aggregate_latency.py` accepts the `ml-gate` source in an `ml` run, and still
  requires exactly one `lightgbm-` model name and no baseline sources.
  `run_latency.py` has `--ml-gate-min-frequency`; the value is part of
  `campaign.json` and `meta.json`, so a resumed campaign cannot change it.
  `compare_real.py` was not changed: its `ml` simulation does not know the
  gate, so it must not be used on a gated run.
- The gate value is 5, chosen by the scratch study below.

### Why

The features depend only on the request history, not on the cache contents,
so the model's decision for each request can be computed once and every gate
replayed on it. A gate only rejects: it cannot add admissions, and it keeps
the model's decision for the keys it lets through.

### Scratch study (code in `data/scratch_prefilter/`, not in the repository)

Not logged in `experiment-log.md`. Offline request sequences, stationary, seeds
1101 to 1108, 60,000 requests, warm-up 20,000, capacity 250, an LRU replay
checked against `simulate_lru`. The derived latency is a calculation from
the Experiment 6 parts (hit 0.071 ms, read 1.058 ms, other overhead 0.101 ms,
model call 2.015 ms) and an assumed 0.019 ms for the cheap check (the
measured decision of the in-process rule). The bar was fixed before the run:
mean hit rate at most 0.2 points below the full model and at most 5% of the
misses still calling the model.

| variant     | hit % | gate minus full model, mean (worst seed) | misses calling the model | derived server mean |
| ----------- | ----- | ---------------------------------------- | ------------------------ | ------------------- |
| LRU         | 42.98 |                                          |                          |                     |
| rule k=6    | 55.39 |                                          |                          |                     |
| full model  | 55.59 |                                          | 100.0%                   | 1.449 ms            |
| gate 1      | 55.59 | -0.00 (-0.01)                            | 53.8%                    | 1.039 ms            |
| gate 2      | 55.72 | +0.13 (+0.04)                            | 25.9%                    | 0.790 ms            |
| gate 3      | 55.75 | +0.15 (+0.05)                            | 12.3%                    | 0.669 ms            |
| gate 4      | 55.79 | +0.20 (+0.14)                            | 5.6%                     | 0.610 ms            |
| gate 5      | 55.52 | -0.07 (-0.17)                            | 2.4%                     | 0.585 ms            |
| gate 6      | 54.49 | -1.10 (-1.28)                            | 1.1%                     | 0.585 ms            |
| gate 8      | 51.33 | -4.26 (-4.62)                            | 0.3%                     | 0.612 ms            |
| gate 10     | 48.06 | -7.54 (-8.32)                            | 0.1%                     | 0.647 ms            |

Gate 5 is the one with the fewest model calls whose hit rate stayed within
the bar; gate 4 keeps a higher hit rate but 5.6% of the misses still call the
model, above the 5% limit. Gates 2 to 4 even had a higher hit rate than the
full model, so the model admits some rarely requested keys that do not help
the cache (an observation, not examined further). The study also showed that
gate 5 is almost the in-process rule with k = 5 followed by the model: its
hit rate is 0.13 points above the rule's.

### Results

Logged as Experiment 7 in `experiment-log.md`: the decision cost fell from
2.015 to 0.088 ms per miss, and the ML policy was faster than no cache (0.49
ms) and LRU (0.06 ms) on the server side on all 3 seeds, but slower than the
rule (0.03 ms) and LFU (0.05 ms) on all 3 seeds, with a server-side p99 of
3.5 ms against about 1.5 ms for the others.

### Trade-offs / Limitations

- On the local database the ML policy does not beat the best simple
  baselines. Its hit-rate lead over the rule is about 0.1 to 0.3 points, and
  the gate leaves little that the model decides beyond what the rule would.
- The gate value was chosen on offline sequences, which ignore timing; it
  was not tuned on the service. It depends on the workload and the capacity
  (the model is trained for one capacity), and should be chosen again when
  they change.
- The model calls that remain are expensive and spaced out, which is the
  pattern in which a call was slower in earlier measurements ("ML Decision
  Latency Depends on the Call Pattern"). The p99 shows the cost. The share of
  misses that still call the model was not counted from the logs.
- The predicted server mean (0.585 ms) was 0.04 ms below the measured one.
- Revisit when the decision can be moved off the response path (an
  asynchronous decision), when the model is scored in-process or over a
  cheaper transport, or when a slower database can be emulated, which is the
  regime where a model that costs about 2 ms per call could pay off against
  LFU.

> **Update:** the p99 of 3.5 ms and the deficit of 0.03 to 0.05 ms to the rule
> and LFU measured here fell with cheaper per-request work (a scratch
> campaign on one seed) and with the model decision made in the background
> (Experiment 8): the ML policy was then faster than no cache, LRU and LFU on
> all 3 seeds and level with the rule, with a p99 of 1.38 ms. See "Admission
> Decisions Off the Response Path (Experiment 8)".

---

## Cheaper Per-Request Work in the Tracker and the Manager (Scratch Measurements)

### Problem

After the frequency gate (Experiment 7) the ML policy was still 0.03 ms
slower than the rule and 0.05 ms slower than LFU on the server side. From the
measured parts of that campaign, the policies that use the access tracker
(`rule` and `ml`) paid more per request than `lru` and `lfu` also for hits
(0.077 ms against 0.053 ms) and for the rest of a miss (0.087 ms against 0.054
ms), and the in-process rule's decision took 0.021 ms although it only
compares two integers.

### Decision

Three changes that keep the behavior (the first and the third have tests):

- `features.Tracker`: the one-minute count is found by binary search on the
  sorted history instead of a scan, the mean inter-arrival gap is the span
  between the first and the last timestamp divided by the number of gaps
  instead of a sum of gaps, and `Observe` prunes the history once before it
  computes the statistics.
- `Manager.Get` decodes the post metadata once per request and passes it to
  `admit`; before, the ML and rule policies decoded it twice on a miss.
- Deciders that can answer in-process (the gate and the rule) implement an
  internal `quickDecider` (`DecideQuick`). The manager asks it first and
  creates the timeout context only for the cases that need the full call, so
  a gate rejection or a rule decision creates no context.

### Why

Scratch measurements on the project machine (Go benchmarks and a paced test
that are in the repository as `*_bench_test.go` and
`paced_overhead_test.go`; means in microseconds; not logged as experiments):

| operation                              | back to back | 10 ms busy wait | 10 ms sleep |
| -------------------------------------- | ------------ | --------------- | ----------- |
| `Observe` (Zipf 0.9, history about 290) | 2.99         | 5.03            | 17.98       |
| `decodeMeta` (a post of 500 bytes)     | 3.93         | 12.86           | 54.85       |
| timeout context and a gate rejection   | 0.71         | 7.90            | 18.30       |
| `isExpired`                            | 0.06         | 0.28            | 1.17        |
| the four together                      | 7.69         | 26.07           | 92.30       |

- The service receives a request every 10 ms. The cost per request that is
  specific to the tracker policies, calculated from this table with a miss
  share of 0.447, is about 5 us back to back, 14.5 us after a busy wait and 51
  us after a sleep; calculated from the measured parts of Experiment 7 it is
  about 37 us, between the last two. The rule's decision measured in the
  service (0.021 ms) matches the timeout context and gate after a sleep (18.3
  us), not the 0.7 us back to back.
- Benchmark of the tracker (back to back): `Observe` went from 2,967 to 226
  ns, `computeStats` on 300 and on 2,000 timestamps from 2,609 and 17,286 ns to
  62 and 72 ns. The mean history of a request is about 290 timestamps.
- A randomized test compares the new `Observe` with the original
  implementation on 300 sequences of 400 accesses (ties, exact window
  boundaries, gaps that empty the history): counts and recency are equal and
  the mean gap agrees within 1e-9.
- A scratch campaign (not logged; `lfu`, `rule` and `ml` on seed 1001, so only
  an indication) after these changes: the rule's decision fell from 0.021 ms
  to under 0.0005 ms, and the server-side mean of the ML policy minus that of
  LFU fell from +0.048 ms (Experiment 7, mean of 3 seeds) to +0.029 ms; what
  was left was the model call (0.064 ms per miss).

### Trade-offs / Limitations

- Back-to-back benchmarks understate the cost in the service by 3 to 14
  times. The cause of the slowdown after an idle gap (processor frequency and
  idle states, or cold caches) was not established: the busy wait, which keeps
  the processor awake, was still 3.4 times slower than back to back.
- The binary search relies on the history being sorted, as `prune` already
  did. With concurrent requests, timestamps taken before the tracker's lock
  could be appended a few microseconds out of order; the experiments send
  requests one at a time.
- The mean inter-arrival gap differs from the old sum of float gaps in the
  last digits.
- The first metadata decode, which every policy pays, was left as it is: it
  cannot change the ranking of the policies.
- Revisit if the tracker windows become configurable, if requests arrive
  concurrently in an experiment, or if the cost after an idle gap is examined
  directly.

---

## Admission Decisions Off the Response Path (Experiment 8)

### Problem

With the gate (Experiment 7) about 3.5% of the misses still waited about 2 ms
for the model. That left the server-side p99 of the ML policy at 3.5 ms
against about 1.5 ms for the other policies and cost the mean about 0.03 ms
(a calculation: 0.064 ms per miss in a scratch campaign, times the miss
share).

### Decision

- `Manager.EnableAsyncDecisions(queueSize)`, for the `ml` policy only, switched
  on by `cache.ml_async_queue` (environment variable
  `CACHEPILOT_CACHE_ML_ASYNC_QUEUE`; the default 0 is off and a negative value
  is refused). A miss that the decider cannot answer in-process (a key above
  the gate) is answered to the client at once. A single background worker
  decides it, in queue order, with the usual 8 ms timeout on a fresh context
  (the request's context is gone by then), and admits the key if the decision
  says so. Gate rejections and the rule's decisions stay on the response path.
- The queue is bounded (256 in Experiment 8). If it is full, the key is
  admitted at once with source `fallback-lru`, the same outcome as a failing
  decider, so the aggregator's limit of 1% of the misses covers it.
- The request's log line is written by the worker with the real source (the
  model name or `fallback-lru`) and the `latency_ms` of the response.
  `decision_ms` is the time spent waiting for a decision on the response path,
  so it is about 0 for a background decision. `latency_ms` excludes the
  hand-over to the worker (a channel send).
- `Manager.Close` finishes every queued decision before it returns, so every
  log line is written before the logger closes (`main.go` closes the manager
  first). The HTTP server must be stopped first: a request queued after `Close`
  is not decided.
- Tools: `run_latency.py --ml-async-queue N` (given to the Go service for `ml`
  runs only and recorded in `campaign.json` and `meta.json`, so a resumed
  campaign cannot change it). `aggregate_latency.py` sorts the server log of a
  run with a queue by timestamp (a stable sort) before it compares the keys,
  because the log lines of background decisions can come after the lines of
  later requests; other runs are untouched. `compare_real.py` does not model
  the gate or the delay and must not be used on such a run.

### Why

- The model call was the expensive part and its result is not needed to
  answer the client: the next request for the same key arrives about 10 ms
  later at 100 requests per second, and a decision takes about 2 ms. Moving
  the call off the response path takes it out of the latency without changing
  what the model decides.
- One worker keeps the decisions in order, which makes runs reproducible, and
  at 100 requests per second only about 1.6 decisions per second are needed.
- The log line written by the worker keeps the source, the model name and the
  share of fallbacks in one line as before. The alternative is in
  `rejected-alternatives.md` ("Recording Background Decisions in a Separate
  File").

### Results

Logged as Experiment 8 in `experiment-log.md`: 15 valid runs; the server-side
mean of the ML policy was 0.530 ms, below `none` (1.046), `lru` (0.656) and
`lfu` (0.554) on all 3 seeds and level with the rule (0.527; faster on 2 of 3
seeds, 0.003 ms slower on average, which counts as parity); the p99 fell to
1.381 ms (3.511 ms in Experiment 7). The hit rate was 55.3%, as before. A
scratch campaign on seed 1001 before the formal run (not logged) gave the ML
policy minus LFU at -0.025 ms.

### Trade-offs / Limitations

- A key is admitted a little later (a model call of about 2 ms plus waiting
  in the queue), and a repeated request inside that time is a miss. At 100
  requests per second the hit rate did not change at the printed precision
  (55.3% in Experiments 6, 7 and 8, mean over 3 seeds); at a higher request
  rate, or with several requests for one key in flight, it could. The sequence
  of hits and misses no longer equals the sequential simulation exactly.
- The duration of a background decision is not recorded, only its source, so
  a slow model shows up only as timeouts (`fallback-lru`).
- Not tested: a request rate above 100 per second, concurrent clients, a
  queue that fills up under load, a shutdown with a long queue (draining takes
  at most the queue size times the 8 ms timeout, a calculation of about 2 s for
  256).
- The model's own lead over the rule is about 0.1 points. The background
  decision removes the cost but not that limit, so the ML policy and the rule
  are level.
- The lines of the request log can be out of request order in these runs. The
  number of such lines was not counted in the formal run (0 in a 3,000-request
  pilot). A consumer that assumes log order, for example the offline data
  pipeline, must sort by timestamp first.
- Revisit if the request rate or the number of clients grows, if the model
  gets slower (more timeouts), if the model is scored in-process, or if a
  consumer needs the log in request order.

---

## A Ceiling on Admission Policies Under Independent Requests (Calculation and Re-analysis)

### Problem

After Experiment 8 the ML policy and the in-process rule were level (0.530
against 0.527 ms on the server side) and the aim was to make the ML policy
clearly better than the rule as well. The question was whether any admission
policy can be clearly better on this workload.

### Decision

No change to the system. The limit was calculated, checked against a log, and
the Experiment 8 runs were analysed again with other warm-ups. This is a
scratch analysis, not an experiment.

### Why

- With independent requests and a fixed Zipf distribution, the best any
  admission policy can do is to keep the most popular keys; no dynamic policy
  does better on average. For Zipf 0.9, 5,000 posts and capacity 250 their
  share of the requests is 56.71% (a calculation that assumes a plain Zipf over
  the rank). The share of the 250 most requested keys in one 30,000-request log
  of Experiment 8 was 57.22%, a little higher, as expected when the top keys
  are chosen on the same sample.
- In the measured window the ML policy reached 55.3%, the rule 55.2%, LFU
  52.8% and LRU 43.5%. A perfect policy could therefore gain about 1.5 points
  over the rule, which is 0.016 ms at the measured read of 1.067 ms and less
  than the parity limit of 0.02 ms.
- Re-analysis of the Experiment 8 runs with an earlier start of the measured
  window (chosen after seeing the results, so not a bar). Mean over 3 seeds,
  server-side mean in ms and hit rate:

| warm-up (requests) | ML hit | rule hit | LFU hit | ML minus rule      | ML minus LFU (difference of the printed means) |
| ------------------ | ------ | -------- | ------- | ------------------ | ---------------------------------------------- |
| 2,500              | 52.4%  | 51.5%    | 52.2%   | -0.0019, 2/3 seeds | about -0.002                                   |
| 5,000              | 53.3%  | 52.6%    | 52.4%   | -0.0013, 2/3 seeds | about -0.009                                   |
| 10,000             | 54.4%  | 53.8%    | 52.7%   | -0.0013, 2/3 seeds | about -0.018                                   |
| 20,000 (Exp. 8)    | 55.3%  | 55.2%    | 52.8%   | +0.0030, 2/3 seeds | -0.0235, 3/3 seeds                             |

The ML policy is level with the rule in every window. Its hit-rate lead in the
shorter windows (0.6 to 0.9 points) did not show in latency, because the
measured MongoDB read of the rule runs was about 0.013 ms shorter than that of
the ML runs, which cancels most of 0.006 to 0.010 ms (a calculation). The
margin over LFU grows with the window because LFU reaches its hit rate later.

### Trade-offs / Limitations

- The ceiling holds for independent requests and a fixed popularity. It says
  nothing about workloads whose popularity changes in time; see "Real
  Production Traces (Twitter Cache Traces, Scratch Study)".
- The difference between the ML policy and the rule is smaller than the
  variation of the measured read time between runs (about 0.01 ms), so even a
  real hit-rate lead of 0.1 to 0.4 points could not be told apart from noise
  with 3 seeds.
- Revisit if the workload changes (popularity drift), where a model could have
  room that a fixed-window rule does not.

---

## Real Production Traces (Twitter Cache Traces, Scratch Study)

### Problem

On the stationary synthetic workload nothing can be clearly better than the
frequency rule (previous entry), and a synthetic workload with popularity drift
would test an assumption of our own. The question was whether a public
production trace gives an admission model room that the synthetic workload
does not.

### Decision

A scratch study, offline, in two stages with bars fixed before each run, so
that no service campaign is spent on a workload where the model cannot win. The
code is in `data/scratch_trace/` (not in the repository, like the other
scratch studies).

- Data: the Twitter cache traces (Twemcache, 54 clusters, one week each, open
  under CC-BY, published with the OSDI 2020 analysis of Twitter's in-memory
  caches). Clusters 52, 24 and 44 were chosen before any data was seen: 52 is
  on the list the trace authors recommend for admission and eviction studies, 24
  and 44 follow it on that list (17 and 18 are marked as low miss ratio and were
  skipped). The files are tens of gigabytes, so only the first 20 million read
  requests (`get` and `gets`) of each were streamed.
- Sampling: all requests of a key are kept when the key's hash falls under the
  sampling rate, the highest rate that leaves at most 10,000 distinct keys. The
  sampled requests are replayed in order at 100 requests per second, the
  convention of the experiments (time is index / 100), so the window features
  mean what they mean there. The trace's own timestamps are not used.
- Capacity 5% of the distinct keys (the project's 250 of 5,000); 2% and 1% are
  printed as a sensitivity check and are not part of the bars. The first 60% of
  the sequence is the training period, the last 40% the test period; the model
  is trained on each cluster with the project's own `labeling.py`,
  `time_split.py` and `train.py`, and the rules' thresholds are chosen on the
  validation tail like the model's.

### Why

Stage 1 asks how much room there is: an oracle that admits a missed key exactly
when the training label says it will be requested again in time is compared
with the best of LRU, LFU, the 1-minute rule and the 10-second rule. Bar: at
least 2.0 points on at least 2 of 3 clusters, since a model cannot gain more
than the oracle. Stage 2 asks whether the model uses that room: bar of at
least 2.0 points over the best simple policy on at least 2 of 3 clusters
(2 points are about 0.02 ms on the local database, the parity limit of the
experiments).

### Results

The three traces (first 20 million reads; a calculation on the whole slice):

| cluster | span of the slice | distinct keys | keys read once | Zipf exponent | top-1000 keys still in the top in the second half | loss of a fixed set from the first half | sampling rate, requests, keys |
| ------- | ----------------- | ------------- | -------------- | ------------- | ------------------------------------------------- | --------------------------------------- | ----------------------------- |
| 52      | 21 min            | 2.79 million  | 47.9%          | 0.79          | 86.6%                                             | 1.9 points                              | 1/500, 31,711, 5,576          |
| 24      | 109 min           | 0.65 million  | 42.9%          | 0.90          | 81.9%                                             | 2.1 points                              | 1/100, 127,334, 6,433         |
| 44      | 79 min            | 1.73 million  | 52.6%          | 0.89          | 78.2%                                             | 3.3 points                              | 1/200, 91,410, 8,961          |

Popularity changes only mildly inside these slices.

Stage 1, capacity 5%, hit rate on the test period (the bar is met on 3 of 3):

| cluster | LRU    | LFU    | rule         | rule10       | oracle | oracle minus the best simple policy |
| ------- | ------ | ------ | ------------ | ------------ | ------ | ----------------------------------- |
| 52      | 68.89% | 66.47% | 65.08% (k=2) | 63.55% (k=2) | 72.69% | +3.80 points (LRU)                  |
| 24      | 77.83% | 75.21% | 78.89% (k=4) | 78.61% (k=2) | 82.66% | +3.77 points (rule)                 |
| 44      | 75.89% | 71.70% | 77.11% (k=2) | 76.58% (k=1) | 80.65% | +3.54 points (rule)                 |

The room is 3.4 to 5.7 points at 2% and 1% as well, and about 2.5 times the
1.5 points of the synthetic workload. On cluster 52 the simple admission rules
are worse than plain LRU.

Stage 2, capacity 5%, hit rate on the test period after the pipeline's
right-censored rows are dropped (the bar is met on 0 of 3):

| cluster | LRU    | LFU    | rule         | rule10       | model  | oracle | model minus the best simple policy | share of the oracle's room | test AUC |
| ------- | ------ | ------ | ------------ | ------------ | ------ | ------ | ---------------------------------- | -------------------------- | -------- |
| 52      | 69.44% | 66.95% | 65.36% (k=1) | 63.45% (k=1) | 69.44% | 73.20% | +0.00 points (LRU)                 | 0%                         | 0.877    |
| 24      | 78.03% | 75.40% | 79.01% (k=1) | 78.79% (k=2) | 79.39% | 82.82% | +0.39 points (rule)                | 10%                        | 0.927    |
| 44      | 76.34% | 72.22% | 77.55% (k=2) | 77.53% (k=2) | 77.67% | 81.04% | +0.12 points (rule)                | 3%                         | 0.946    |

- At 2% and 1% the model's lead was +0.41 and +0.28 points on cluster 24, 0.00
  and -0.17 on cluster 44, and 0.00 on cluster 52. On cluster 52 the model
  learned to admit every miss (threshold 0.05), which is LRU.
- The numbers of the two stages differ slightly because stage 2 drops the
  requests whose label is not yet certain at the end of the sequence, like the
  pipeline does.
- Conclusion: there is room on real traces (3.5 to 3.8 points for an oracle),
  but the project's model with its features uses at most a tenth of it and is
  level with the best simple policy, as on the synthetic workload. No service
  campaign was run.

### Trade-offs / Limitations

- A slice is the first 20 million reads of a one-week trace (21 to 109 minutes,
  at a time of day that was not examined). Popularity may drift more over days.
- The sampled trace is replayed at 100 requests per second; the real timing,
  sizes and write requests are ignored, and the study is a hit-rate simulation
  without latency.
- The model had four useful features: `payload_size_kb` and `query_type` were
  constants because the sampled trace keeps only the key. The trace also has
  value sizes, client identifiers and key namespaces (for example the prefix of
  the key), which the model never saw. That the oracle's room is mostly
  information about the future that these features cannot hold is a hypothesis;
  the high AUC (0.88 to 0.95) with a small gain is consistent with it.
- There was no gate in stage 2, one capacity carries the bar, and the training
  periods are small (19,000 to 76,000 rows).
- Revisit if features beyond the key history (key namespace, value size) are
  added to the model, or if a trace with strong popularity drift is available.

> **Update:** the features this entry lists as missing (value size, client
> identifier, key namespace, write history) were added in a follow-up study,
> together with longer key history and access gaps. The room of the oracle was
> not closed. See "Richer Features and Training Diagnostics on Real Traces
> (Scratch Study)".

---

## Richer Features and Training Diagnostics on Real Traces (Scratch Study)

### Problem

The real-trace study ("Real Production Traces (Twitter Cache Traces, Scratch
Study)") found that an oracle admission policy is 3.5 to 3.8 points of hit rate
above the best simple policy, while the model gained 0.00 to 0.39 points. The
model had only key-history features. Two questions were open: would features
that a real service has (value size, key namespace, client, write history,
longer key history) let the model use more of that room, and was the small gain
caused by the training procedure (threshold grid, class weighting,
hyperparameters, sample size) rather than by the features? The aim was a model
that beats every other policy on real traces.

### Decision

A series of scratch studies. They are not logged as experiments and the scripts
are not in the repository (`data/scratch_trace/`). Each had a bar fixed before
its run, and each reused the project's own labeling, split, training and
simulation code.

- **Data.** The first 20 million reads of clusters 52, 24, 44 and 45 were
  streamed again with every column and every operation (about 56 bytes per line
  on cluster 24; 1.6 M, 0.14 M, 0.42 M and 3.6 M requests that are not reads on
  52, 24, 44 and 45). Only reads are replayed through the cache; writes only
  feed features of later reads.
- **Feature groups** (look-back only): `size` (value size of the request, key
  size), `namespace` (first token of the key, the 30 most frequent in the
  training period), `writes` (writes so far, time since the last write, its
  TTL), `client` (client id, distinct clients so far), `history` (all earlier
  requests of the key, age of the key, 10-second and 30-second counts). `all`
  is the five groups together.
- **Repetition.** Five sampling salts per cluster. Salt 0 reproduces the earlier
  sample: the project's own features on salt 0 gave exactly the earlier numbers
  (+0.00, +0.39 and +0.12 points on clusters 52, 24 and 44). Capacity 5% of the
  distinct keys, 10,000 distinct keys at most in the first round and 30,000 in
  the second.
- **Bar** (first two rounds): the mean over the salts of `all` minus the best of
  LRU, LFU, the 1-minute rule and the 10-second rule, on the test period, at
  least 1.0 points on at least 2 of the 3 training clusters. Cluster 45, which
  was not used to choose anything, was the planned confirmation.
- **Diagnostics** (salt 0, one sample per cluster): a threshold sweep from 0.0
  to 0.9 plus thresholds from quantiles of the training scores, training
  without `scale_pos_weight`, and three leaf and min-child settings.
- **Temporal group** (third round): the gaps between the last 8 accesses of the
  key and three exponentially decayed access counters (half-lives 10 s, 60 s and
  300 s). Bar as before; the confirmation cluster was fixed beforehand by a
  rule (the first cluster of the authors' list for admission and eviction
  studies that was not used and is not marked low miss ratio: cluster 29, then
  17) and was not run because the bar was missed.

### Why

Results, points of hit rate above the best simple policy on the test period,
mean over 5 salts (measured, simulation):

| cluster | best simple | project features | `all`, 10,000 keys | `all`, 30,000 keys | `all` + temporal | oracle room, 10,000 keys |
| --- | --- | --- | --- | --- | --- | --- |
| 52 | LRU | +0.01 | +0.01 | +0.00 | -0.07 | +3.17 |
| 24 | rule | +0.13 | +0.48 | +0.34 | +0.40 | +2.74 |
| 44 | rule | +0.16 | +0.97 | +0.94 | +0.85 | +3.91 |
| 45 | LRU | +0.00 | +0.00 | +0.00 | not run | +3.19 |

- The bar was missed on all 3 training clusters in each of the three rounds (the
  closest value was +0.97 on cluster 44). On cluster 45 every variant had a lead
  of +0.00 in both sample sizes, because the model admitted every miss.
- The features did help a little: on clusters 24 and 44 the lead of `all` is
  0.3 to 0.8 points above that of the project's features, and `all` is ahead of
  the best simple policy on every one of the 10 salts of those two clusters
  (differences of printed rates, 0.07 to 1.90 points). The groups with the
  largest effect on cluster 44 were `writes` (+0.70) and `size` (+0.61), on
  cluster 24 `client` (+0.46) and `history` (+0.37); the spread between groups
  is of the order of the noise (sd 0.2 to 0.4).
- A larger sample did not help (30,000 keys against 10,000), so the amount of
  data was not the limit. The temporal group lowered the lead on all 3 clusters
  (`all` + temporal minus `all`: -0.08, -0.08 and -0.11 points).
- The training procedure was not the cause. In the diagnostics the best
  threshold chosen by looking at the test period (optimistic) was 0.0 on
  clusters 52 and 45, that is admit everything, and between 0.15 and 0.3 on
  clusters 24 and 44, inside the project's grid. Training without
  `scale_pos_weight` and three other leaf settings moved the lead by about 0.1
  points on cluster 44 (+0.71 to +0.80) and by up to 0.6 points on cluster 24,
  which is the noise of choosing a threshold on a small validation period. The
  best optimistic lead over all configurations was +0.83 on cluster 24 and +1.21
  on cluster 44, and 0.00 on clusters 52 and 45. A bar of 1.0 point was
  therefore close to what this approach could reach even with the test period
  visible.
- Derived, not measured: about 0.9 points of hit rate at a MongoDB read of about
  1.07 ms (Experiment 8) is about 0.01 ms of server-side latency, below the
  0.02 ms parity limit.
- Hypothesis: the model separates keys well (test AUC 0.84 to 0.96) but its
  scores are nearly two-level (on cluster 24 the median score is 0.95 and the
  95th and 99th percentiles are both 0.99), so most of the signal is "the key
  was seen in the last minute", and the oracle's remaining room is information
  about the future that key-side features cannot hold.

The study is closed. The claim that the ML policy beats every policy on real
traces is not made: it is ahead of the best simple policy on two clusters by
less than 1 point and level with LRU on two others, and the confirmation on an
untouched cluster failed. No service campaign was run on trace data.

### Trade-offs / Limitations

- The salts are different samples of keys from the same stretch of the same
  trace, not independent traces; the real spread between clusters and times is
  larger than the printed sd.
- The best simple policy is chosen per salt on the test period, which favors the
  baselines and makes the printed leads conservative.
- The simulator does not model writes invalidating cached entries or TTL
  expiry, and time is the replay clock (read index divided by 100), so write
  and TTL features only act as model inputs.
- On cluster 45 the trace shows a value size of zero on 33 to 41% of reads (0.3
  to 3% on the others), so it was not a clean test of the size features; the
  model admitted everything there, so this did not change its result.
- Three rounds on the same training clusters and one confirmation cluster:
  every further attempt after a missed bar makes a later number less reliable.
- Revisit if the model is given control of eviction (the usual place where
  learned cache policies gain on these traces), a training target other than
  reuse before the cache fills is used, a trace with strong popularity drift is
  available, or latency is measured on a service fed with trace data.

> **Update (2026-12-07):** the revisit condition about eviction above was met.
> A model that chooses the eviction victim was ahead of every simple policy on
> all three training clusters and on a confirmation cluster fixed beforehand; see
> "Learned Eviction on Real Traces (Scratch Study)". The conclusions above about
> admission are unchanged.

---

## Learned Eviction on Real Traces (Scratch Study)

### Problem

Admission control on real traces never reached its bars: three rounds of
richer features on clusters 52, 24 and 44 and a confirmation on cluster 45
gave leads of 0.00 to 0.97 points over the best simple policy (see "Richer
Features and Training Diagnostics on Real Traces (Scratch Study)"). An
admission oracle still had 2.6 to 3.9 points of room, which key-history
features could not use. The other place where a model can act is the choice of
which cached key to evict. Does a model that chooses the eviction victim beat
every simple policy in hit-rate simulation on the same traces?

### Decision

Run a scratch study (script `trace_eviction.py` under `data/scratch_trace/`,
not committed) on the same samples, salts, capacity (5% of the distinct keys),
60/40 split and replay clock as the earlier trace studies. The best simple
policy is the best of LRU, LFU, the 1-minute rule and the 10-second rule on the
test period, chosen per salt. Every miss is admitted; the model chooses the
victim. The bars were fixed on 2026-12-07 before the first run:

- Stage 1 (no model): Belady (evict the cached key whose next request is
  farthest) minus the best simple policy is at least 5.0 points, mean over 5
  salts, on at least 2 of the 3 training clusters; otherwise stage 2 is not run.
- Stage 2 (learned eviction): learned minus best simple is at least 2.0 points
  on at least 2 of the 3 training clusters.
- Confirmation on cluster 29 (the first unused cluster on the trace authors'
  list, reserved by a rule fixed before its data was seen): mean lead of at
  least 1.0 points, positive on at least 4 of 5 salts, and above the
  sampled-LRU control on average.

The learned policy scores features of each cached key as of the miss (time
since the last access, counts in the last 10 s, 1 min and 5 min, the gaps
between the last 8 accesses and their mean, three exponentially decayed
counters, the number of earlier accesses, the key age) and predicts
log(1 + requests until its next request), capped at 20 times the capacity. The
training data come from the LRU evictions of the training period: 16 random
cached keys per eviction, and only evictions whose label window ends inside the
training period are used. The model is a LightGBM regression (15 leaves, 50
samples per leaf, learning rate 0.05, early stopping on the last 15% of the
samples by time). In the test period it scores 64 random cached keys at each
eviction and evicts the one with the farthest predicted next request. A control,
sampled LRU, uses the same 64 candidates with no model.

### Why

All bars were met, and the confirmation was met on data that was not used to
choose anything. Points of hit rate on the test period, mean over 5 salts:

| cluster | Belady minus best simple | learned minus best simple | learned minus sampled LRU | salts positive |
| --- | --- | --- | --- | --- |
| 52 (LRU best) | +9.04 | +4.26 | +4.26 | 5 of 5 |
| 24 (rule best) | +6.15 | +2.73 | +3.65 | 5 of 5 |
| 44 (rule best) | +9.34 | +3.36 | +4.81 | 5 of 5 |
| 29 (confirmation) | +10.61 | +6.16 | +6.16 | 5 of 5 |

- Stage 1 was met on 3 of 3 training clusters (bar 5.0), stage 2 on 3 of 3 (bar
  2.0), and the confirmation on cluster 29 on all three conditions (mean lead
  +6.16 against 1.0, 5 salts positive against 4, +6.16 over sampled LRU against 0).
- The learned policy is ahead of the best simple policy on all 20 salts of the
  four clusters. The smallest per-salt leads are +1.45 and +1.71 (cluster 24)
  and +1.59 (cluster 44); the bar is on the mean over salts.
- Sampled LRU equals LRU within 0.07 points (for example 68.90% against 68.89%
  on cluster 52, salt 0), so the gain comes from the model and not from the
  sampling of 64 candidates.
- The learned policy closes about 47%, 44% and 36% of the gap between the best
  simple policy and Belady on clusters 52, 24 and 44, and about 58% on cluster 29
  (derived from the means above).
- Stage 1 on salt 0 reproduces the best simple rates of the first trace study
  (68.89% on cluster 52, 78.89% on cluster 24, 77.11% on cluster 44), which
  checks that the sampling and the replay are unchanged.
- The confirmation run printed "missed" for its stage 1 line only because that
  bar requires at least 2 clusters and one was given; the value (+10.61 against
  5.0) is above the bar, stage 2 was run, and the confirmation rule does not
  depend on stage 1.

### Trade-offs / Limitations

- The supported statement is: on real traces a learned eviction policy is ahead
  of every simple policy in hit-rate simulation (4 clusters, 20 salts). Admission
  on the same traces stays negative, and the policy in the service is
  admission-only.
- It is a simulation. The simulator ignores writes invalidating cached entries,
  TTL expiry, value sizes (the capacity counts objects, not bytes) and real
  timing; the keys are hash-sampled; the salts are different samples from the
  same stretch of the same trace, not independent traces, so the printed spread
  understates the real one; the best simple policy is chosen per salt on the
  test period, which favors the baselines.
- No response-time claim follows. At about 0.9 points of hit rate per 0.01 ms
  (Experiment 8), 3 to 6 points would be roughly 0.03 to 0.07 ms on a read of
  about 1.07 ms (an order-of-magnitude calculation from a small gap, not a
  measurement), before the cost of scoring 64 candidates at each eviction, which
  is unmeasured. The stationary Zipf workload of the service has little room for
  eviction (see "A Ceiling on Admission Policies Under Independent Requests
  (Calculation and Re-analysis)").
- Using it in the service is a large change: the `Cache` interface has no hook
  for choosing a victim, the tracker would need per-key access histories for the
  cached keys, and scoring needs a model in Go or a batch gRPC call. It has not
  been started.
- Revisit if the decision is taken to port the policy, which then needs a
  latency campaign on a service fed with trace data; if capacity is counted in
  bytes with value sizes, writes and TTL modelled; or if more clusters, in
  particular write-heavy ones, are added with a new bar fixed beforehand.

---

## Response Time with a Slower Database (Experiment 9)

### Problem

The local MongoDB reads a post in about 1 ms, so even a large gain in hit rate
is a small gain in time (Experiments 6 to 8). The response-time claim against
no cache, LRU and LFU needs a regime in which a read costs more. A delay added
inside a sequential generator could not emulate a slower database (rejected
earlier), so the delay has to sit in the service's read path. Which wait gives a
regime that the existing client can still measure?

### Decision

Add an option `mongo.read_delay_ms` (environment variable
`CACHEPILOT_MONGO_READ_DELAY_MS`, 0 to 100, default 0 = off): `DelayedFetcher`
wraps the `PostFetcher` and waits a fixed time before every read, and stops
early if the request's context ends. The latency runner gets `--read-delay-ms`,
passes it to the service of every policy and records it in `campaign.json` and
`meta.json`. Experiment 9 uses 3 ms.

### Why

- The wrapper sits on the read path only, so the policies, the manager and the
  decision code are untouched, and `fetch_ms` in the log includes the wait.
- 3 ms because a request has 10 ms at 100 requests per second: with the wait,
  `none` takes about 7.5 ms on the client side with a p99 of 9.6 ms. A larger
  wait would let the client fall behind its schedule and fail the 2% rate check,
  and the rate cannot be lowered because the frequency features, the gate and the
  rule all depend on 100 requests per second.
- Result (Experiment 9): the server-side mean of the ML policy minus no cache
  -2.389 ms, minus LRU -0.492 ms and minus LFU -0.095 ms (3 of 3 seeds each),
  and minus the rule -0.0155 ms (2 of 3 seeds, parity). The calculation made
  before the run from Experiment 8 had -2.2, -0.48, -0.10 and 0.

> **Update:** Experiment 10 repeated this campaign on seeds 1004 to 1006. The
> server-side mean of the ML policy minus no cache, LRU and LFU was -2.433,
> -0.528 and -0.105 ms (faster on 3 of 3 seeds each), within 0.05 ms of the
> differences above (0.010 ms for LFU), and minus the rule -0.0096 ms (3 of 3
> seeds, parity). The rule's lower p99 seen here did not repeat (all five
> policies were within 0.011 ms at p99). The absolute latencies were higher
> than in this campaign (the read 4.50 to 4.54 ms against 4.34 to 4.40 ms;
> cause not examined), which is why only differences inside one campaign are
> compared.

### Trade-offs / Limitations

- The wait is constant and simulated: no network jitter, no connection effects,
  and only reads of MongoDB are delayed. The measured addition was about 3.3 ms,
  not 3 ms (a comparison between two campaigns).
- The experiment shows a bigger effect of the hit-rate gain on the slower
  policies; it does not separate the ML policy from the rule, whose hit rates
  differ by about 0.1 points. At the tail the rule had the lower p99 (4.909
  against 5.001 ms); not tested over seeds, cause not examined.
- One configuration, 3 seeds, one wait value.
- Revisit if a concurrent open-loop client or a real network delay is available,
  or a second wait value is wanted to show how the margins scale.

---

## Learned Eviction on the Project's Synthetic Workload (Scratch Study)

### Problem

Learned eviction was ahead of every simple policy on real traces (see
"Learned Eviction on Real Traces (Scratch Study)"). Does it also help on the
stationary Zipf workload that the service is tested with, that is, does porting
it to the Go service have a reason there?

### Decision

Run the stage 1 and stage 2 code of `trace_eviction.py` unchanged on the
workload plans of seeds 1101 to 1108 (Zipf 0.9, 5,000 posts, 60,000 requests,
100 requests per second, no bursts, capacity 250, 60/40 split, best simple
policy chosen per seed on the test period). The script is
`trace_eviction_synth.py` (scratch, not committed). Bars fixed before the run:
stage 1 (Belady minus best simple) at least 3.0 points on the mean; stage 2
(learned minus best simple) at least 1.8 points on the mean and positive on at
least 6 of 8 seeds. The 1.8 points come from the parity limit of 0.02 ms and
about 0.9 points of hit rate per 0.01 ms in Experiment 8 (a linear calculation
from a small gap).

### Why

- Stage 1 was met: Belady minus the best simple policy +8.53 points on average
  (+7.93 to +8.83). An admission oracle had only +0.0 to +0.48 points of room.
  Belady sees the future, so this is room for an oracle, not for a policy
  without foresight (the ceiling of about 1.5 points for admission is a
  different quantity).
- Stage 2 was missed: learned minus the best simple policy -0.35 points on
  average (-0.67 to -0.25), positive on 0 of 8 seeds. The learned policy reached
  54.9% to 55.9% against 55.2% to 56.2% for the best simple policy (the rule with
  k = 5 on all 8 seeds), and +12.21 points above sampled LRU.
- The LRU rate was the same in both stages on every seed (no warning from the
  consistency check).
- A hypothesis, not tested: with independent requests the best choice is to keep
  the most frequent keys; the model learns this from the access history and
  reaches the level of the rule, but there is nothing more to learn.

> **Update:** the same stage 1 and stage 2 code was run on two drifting
> synthetic workloads (the popularity ranking is replaced every 10,000 or
> every 20,000 requests; see "Learned Eviction on Drifting Workloads (Scratch
> Study)"). Stage 1 was met (+13.51 and +11.90 points), stage 2 was missed:
> learned minus best simple +0.01 points (positive on 5 of 8 seeds) and -0.93
> points (0 of 8). The conclusion of this entry stands: porting learned
> eviction to the Go service is not justified on the project's synthetic
> workloads.

### Trade-offs / Limitations

- Scratch study; the best simple policy is chosen per seed on the test period
  (favors the baselines), but the sign is the same on all 8 seeds.
- One capacity (250), one skew (0.9), one training period of 36,000 requests.
- Combining learned eviction with the admission rule was not tried (it would be a
  new attempt on the same data).
- Porting it to the service is therefore not justified on this workload (see
  "Porting Learned Eviction to the Go Service" in `rejected-alternatives.md`).
- Revisit if a workload with temporal structure (drift, scans) is used for the
  service.

---

## Cost-Aware Admission: Read Time Does Not Depend on the Post (Scratch Study)

### Problem

A cost-aware admission rule (value = probability of reuse times the cost of a
miss) can only help if the cost of a miss differs between posts. Does the read
time of a miss depend on the type or the size of the post?

### Decision

Read the live service logs of Experiment 8 (script `fetch_cost_by_size.py`,
scratch, read-only) and compare `fetch_ms` of misses by `query_type` and by five
equal-count bins of `response_size`. Rule fixed before the run: the idea
continues only if the most expensive group is at least 0.20 ms above the
cheapest (about 20% of the mean read time; the noise between runs was about 0.1
ms).

### Why

- Policy `none` (every request is a read), 90,000 misses: mean `fetch_ms` 0.999
  ms for media posts and 0.996 ms for text posts (gap 0.002 ms); the five size
  bins 0.995 to 1.002 ms (gap 0.007 ms); Spearman correlation of size and
  `fetch_ms` +0.011, share of variance 0.000.
- All policies, 274,986 misses: gaps 0.004 ms (type) and 0.007 ms (size).
- The posts of the corpus are small and alike (221 to 823 bytes in the response).
- The rule was not met by a factor of about 30, so the idea was dropped.

### Trade-offs / Limitations

- The result is for this corpus; a corpus with large or very different payloads
  could behave differently.
- It also removes the reason to count the cache capacity in bytes on this corpus.
- Revisit if the posts of a workload differ much in size or in read cost (see
  "Cost-Aware Admission Based on Post Size or Type" in
  `rejected-alternatives.md`).

---

## Stronger Baselines Against the ML Admission Policy (Scratch Study)

### Problem

The hit-rate claim for the ML admission policy (claim A) was tested against
LRU, LFU and a frequency rule. Stronger general-purpose policies (SLRU, 2Q,
ARC, W-TinyLFU) are the usual references; if one of them reached the model,
the claim would be weaker than it looks.

### Decision

Replay the stationary workload plans of seeds 1101 to 1108 (Zipf 0.9, 5,000
posts, 60,000 requests, 100 requests per second, capacity 250) through five
new policies and the project's five, with the script `baselines_study.py`
(scratch, not committed, with its own 14 tests in `test_baselines_study.py`):

- SLRU (80% protected), 2Q (A1in 25%, A1out 50%), ARC, and W-TinyLFU (1%
  window, SLRU main cache, 4-row count-min sketch of 256 counters per row with
  4-bit counters, halving every 10 x capacity accesses, a tie rejects the
  candidate), plus a W-TinyLFU with exact counters as an upper bound without
  sketch collisions. The parameters come from the papers and were not tuned on
  this workload.
- From the project: LRU, LFU, the 1-minute rule (k = 6) and the 10-second rule
  (k = 2), both tuned on seed 142, and the model with its real threshold.
- Hit rate after a warm-up of 20,000 requests is the primary measure; a
  warm-up of 2,500 is a secondary view.
- Bars fixed before the run: claim A holds if the model's mean minus the best
  new baseline is at least 0 points and the model is ahead or within 0.1
  points on at least 6 of 8 seeds; it is weakened if a new baseline is above
  the model by more than 0.5 points; otherwise parity. The best new baseline
  is the one with the highest mean on the evaluated seeds (favors the
  baselines).
- Checks before the run: the new policies agree with independent list-based
  implementations on six sequences, ARC invariants hold, and the LRU and model
  means reproduce the gate study (42.98% and 55.59%).

### Why

Mean hit rate over the 8 seeds after a warm-up of 20,000 requests (the model
minus the policy, in points; seeds on which the model was ahead):

| policy         | hit rate | model minus it | model ahead |
| -------------- | -------- | -------------- | ----------- |
| lru            | 42.98%   | +12.62         | 8 of 8      |
| lfu            | 52.52%   | +3.08          | 8 of 8      |
| rule (k = 6)   | 55.39%   | +0.20          | 7 of 8      |
| rule10 (k = 2) | 54.99%   | +0.61          | 8 of 8      |
| slru           | 52.74%   | +2.86          | 8 of 8      |
| 2q             | 51.01%   | +4.58          | 8 of 8      |
| arc            | 52.09%   | +3.50          | 8 of 8      |
| wtinylfu       | 53.41%   | +2.18          | 8 of 8      |
| wtinylfu exact | 54.61%   | +0.99          | 8 of 8      |
| model          | 55.59%   |                |             |

- Verdict by the bar: claim A holds. The best new baseline was W-TinyLFU with
  exact counters, 0.99 points below the model, with the model ahead on 8 of 8
  seeds. With a warm-up of 2,500 requests the gap to it was 0.51 points
  (secondary view).
- The simple rule is still the strongest baseline: it is 0.78 points above the
  best new policy (derived). The model's lead over the rule is 0.20 points
  (ahead on 7 of 8 seeds, within 0.1 points on all 8), the same parity as
  before; on seed 1108 the rule was ahead (55.57% against 55.48%).
- The W-TinyLFU sketch costs about 1.2 points against exact counters (53.41%
  against 54.61%; derived): the sketch has 256 counters per row for 5,000
  keys.
- A hypothesis, not tested: requests are independent with a fixed Zipf skew,
  so only frequency matters and the recency-based structure of ARC, 2Q and
  SLRU has nothing to use; W-TinyLFU counts over a window of 2,500 accesses
  against the rule's one minute (6,000 requests).
- Raw output: `docs/raw-results/scratch-baselines-result.txt` and
  `scratch-baselines-result.json`.

### Trade-offs / Limitations

- The implementations are the project's own, checked against independent
  implementations written from the papers, not against a reference library
  (Caffeine or an ARC library).
- The parameters were not tuned on this workload; a W-TinyLFU with a longer
  counting window or a larger sketch might be closer to the rule. This was not
  tried, because tuning on the evaluated seeds would invalidate the bar.
- The best new baseline is chosen on the evaluated seeds (favors the
  baselines), and the sign was the same on all 8 seeds.
- Only the project's synthetic workload (independent requests), hit rate only,
  one capacity (250). Real traces have temporal structure on which ARC or
  W-TinyLFU might do better; not tested. No latency was measured.
- Revisit if a workload with drift or scans is used, or if a reference
  implementation of W-TinyLFU is available.

---

## Where Admission Has Room, and What the Model Gets of It (Scratch Study)

### Problem

Claim B (the model beats the best simple rule by a meaningful margin) is not
supported in the project's regime: a ceiling calculation leaves at most about
1.5 points for any policy without foresight, and the model was level with the
rule everywhere it was measured. Two questions were left open: is there a
workload regime in which an admission policy has real room over the best
simple policy, and if there is, does the model take it?

### Decision

Two scratch studies on the project's synthetic workload (hit-rate simulation,
seeds 1101 to 1108, 60,000 requests, 100 requests per second, hit rate counted
after a warm-up of 20,000 requests). Neither script is committed.

Step 1, `regime_ceiling.py` (15 tests in `test_regime_ceiling.py`): 11 regimes
over 5,000 posts: Zipf 0.6, 0.9 and 1.2, each with a capacity of 1%, 5% and
10% of the posts, and two drifting workloads (Zipf 0.9, capacity 5%) in which
the mapping from popularity rank to post is replaced by a fresh random one
every 10,000 or every 20,000 requests. For each regime and seed it replays
LRU, LFU, the 1-minute rule and the 10-second rule (one k per regime, the one
with the best mean on the evaluated seeds, which favors the baselines) and an
oracle: an LRU that admits a miss exactly when `label_reuse` says the key comes
back before `capacity` other distinct keys. The best simple policy is chosen
per seed. Bar, fixed before the run: a regime has room if the mean of (oracle
minus best simple) is at least 2.0 points and it is at least 2.0 points on 6
of 8 seeds; if no regime has room, claim B cannot be supported by admission
on the tested regimes.

Step 2, `regime_model.py` (8 tests in `test_regime_model.py`): in the three
regimes that had room, plus the project's regime as a control, the project's
model recipe was retrained with the project's own code (labeling, time split,
training, threshold by simulated hit rate) on the plan of seed 142 of the
regime, with the project's six features and no gate, and compared with the
best of six simple policies: LRU, LFU, the 1-minute rule, the 10-second rule
and two new rules, "admit when `frequency_5min` >= k" and "admit when
`frequency_1min` >= a or `frequency_5min` >= b". Bar, fixed before the run: a
regime passes if the mean of (model minus best simple) is at least 1.0 point
and the model is above the best simple policy on at least 6 of 8 seeds; the
study passes if one of the three regimes passes; if not, no confirmation is
run.

Checks before the runs: the oracle label equals the repository's
`label_reuse` on 25 random sequences (a test that imports
`data-pipeline/labeling.py`), and the project's regime reproduced the earlier
numbers (LRU 42.98%, LFU 52.52%, rule k = 6 55.39%, rule10 k = 2 54.99%, and
the analytic ceiling 56.71%).

### Why

Step 1, mean hit rate in percent (room is the oracle minus the best simple
policy, in points):

| regime                      | best simple | oracle | room  | seeds with room | keep the most popular keys |
| --------------------------- | ----------- | ------ | ----- | --------------- | -------------------------- |
| Zipf 0.6, capacity 1%       | 13.38       | 12.62  | -0.75 | 0 of 8          | 13.68                      |
| Zipf 0.6, capacity 5%       | 27.01       | 27.67  | +0.65 | 0 of 8          | 28.34                      |
| Zipf 0.6, capacity 10%      | 35.87       | 38.29  | +2.42 | 8 of 8          | 38.23                      |
| Zipf 0.9, capacity 1%       | 37.86       | 37.42  | -0.44 | 0 of 8          | 38.35                      |
| Zipf 0.9, capacity 5%       | 55.57       | 55.95  | +0.38 | 0 of 8          | 56.71                      |
| Zipf 0.9, capacity 10%      | 63.68       | 65.22  | +1.54 | 0 of 8          | 65.60                      |
| Zipf 1.2, capacity 1%       | 70.24       | 70.14  | -0.10 | 0 of 8          | 70.70                      |
| Zipf 1.2, capacity 5%       | 83.22       | 83.71  | +0.49 | 0 of 8          | 84.06                      |
| Zipf 1.2, capacity 10%      | 87.48       | 88.39  | +0.92 | 0 of 8          | 88.63                      |
| drift every 10,000 requests | 49.53       | 53.46  | +3.93 | 8 of 8          | not defined                |
| drift every 20,000 requests | 51.33       | 54.73  | +3.40 | 8 of 8          | not defined                |

- Three regimes have room by the bar: Zipf 0.6 with capacity 10% and the two
  drifting workloads. The project's regime has 0.38 points, as expected from the
  earlier ceiling calculation. In all other stationary regimes the room is at
  most 1.54 points.
- The oracle is not an upper bound: in four regimes (capacity 1%) it is below
  the best simple rule, because it only knows whether a key comes back in time,
  not which admissions are best. Read the room as an indicator.
- In the drifting workloads LFU falls to 13.41% and 17.85% (stale counters keep
  old keys), while the rules and the model stay near 49% to 52%.

Step 2, mean hit rate in percent, 8 seeds (lead is the model minus the best
simple policy, in points):

| regime                      | best simple    | model | oracle | lead  | lead, lowest to highest seed | seeds ahead |
| --------------------------- | -------------- | ----- | ------ | ----- | ---------------------------- | ----------- |
| Zipf 0.6, capacity 10%      | 36.18 (combo)  | 36.37 | 38.29  | +0.19 | +0.12 to +0.35               | 8 of 8      |
| drift every 10,000 requests | 49.53 (rule10) | 49.95 | 53.46  | +0.42 | +0.21 to +0.49               | 8 of 8      |
| drift every 20,000 requests | 51.33 (rule)   | 51.65 | 54.73  | +0.32 | +0.22 to +0.39               | 8 of 8      |
| control: Zipf 0.9, 5%       | 55.66 (combo)  | 55.32 | 55.95  | -0.35 | -0.67 to -0.17               | 0 of 8      |

- Verdict by the bar: missed in all three regimes (the leads are 0.19, 0.42
  and 0.32 points against a bar of 1.0). The confirmation on new seeds was
  therefore not run. Claim B stays not supported, now with evidence from 11
  regimes and from the real traces.
- The model was above the best simple policy on all 8 seeds in each regime, so
  the lead is small and consistent, not zero. At a read of about 4.5 ms it
  corresponds to roughly 0.01 to 0.02 ms (derived), parity by the project's
  own limit.
- The model took about 9% to 11% of the room (derived from the means: 0.19 of
  2.11, 0.42 of 3.93, 0.32 of 3.40). The rest needs knowledge of the future.
- The new 5-minute rules added 0.31 points over the best of the four older
  simple policies in Zipf 0.6 with capacity 10% and nothing in the drifting
  workloads (0.09 in the control), so a part of the room in the low-skew regime
  is reachable without a model.
- Hypothesis (not tested): the model sees only history features of the key,
  which the rules already use; the remaining room depends on future requests.
- Raw output: `docs/raw-results/scratch-regime-ceiling.txt` and `.json`,
  `scratch-regime-model.txt` and `.json`.

### Trade-offs / Limitations

- Synthetic workloads with independent requests only. The drifting workload is
  constructed here (a complete replacement of the popularity ranking at fixed
  intervals), not a model of viral traffic, and no burst workload was used.
- Hit rate only, one catalog size (5,000 posts), counted in objects, no
  latency, no TTL.
- The model is trained on one plan (seed 142) per regime with the project's
  six features and no gate; no other features or training targets were tried.
  The control model, retrained on a stationary plan without bursts, reached
  55.32%, against 55.59% for the deployed model (trained with bursts); the
  cause was not examined.
- The rule parameters were chosen on the evaluated seeds and the best simple
  policy per seed, which favors the baselines and understates the model's lead.
- Requests whose key never comes back are given the label 0 by the oracle; the
  repository's label drops them as right-censored.
- Revisit if a workload with temporal structure of a kind not covered here is
  used, if more features that carry information beyond the key's own history
  become available, or if the viral-traffic work on the separate branch
  produces a workload whose room can be measured the same way.

---

## Detection Delay of Bursts (Scratch Study)

### Problem

The first idea of the project was that the model would anticipate a post going
viral. How early does the model admit a burst key, and is it earlier than the
simple rules?

### Decision

Measure the detection delay on the project's burst workload with the script
`burst_detection.py` (scratch, not committed, with 7 tests in
`test_burst_detection.py`): seeds 1101 to 1108, burst rate 1/60 per second,
burst share 0.10 (about 10 requests per second to the burst key), duration 30
s, minimum idle 10 s, 60,000 requests at 100 per second, capacity 250. A burst
qualifies if it starts at request 6,000 or later (a minute of history) and
lasts its full 30 s inside the sequence: 77 bursts.

- Position: the number of burst requests before the first one whose decision
  is "admit" (the decision the policy would take if that request missed; the
  model and the rules are scored on the features of every request). Delay: the
  request index of that burst request minus the start of the burst, in seconds
  at 100 per second. A burst that is never admitted would count all its
  requests (none happened).
- Compared: LRU (admits everything), the 1-minute rule (k = 6), the 10-second
  rule (k = 2) and the model without the gate. The hit rate of the burst
  requests is reported beside it.
- Bar fixed before the run: the median over the bursts of the paired
  difference in position, model minus the 1-minute rule, at most -3 means
  earlier, at least +3 later, otherwise about the same. Expectation written
  before: the same or later, because both read `frequency_1min`.

### Why

No policy can admit a key before its first burst request, because every
feature looks backwards (counts and gaps of earlier requests of the same key);
the label is reuse before `capacity` other keys, not virality. So the model
does not predict a burst; the question is how fast it reacts.

| policy | median position | mean | p90 | median delay | burst-request hit rate |
| ------ | --------------- | ---- | --- | ------------ | ---------------------- |
| lru    | 0               | 0.0  | 0   | 0.08 s       | 99.66%                 |
| rule (k = 6) | 6         | 5.5  | 6   | 0.70 s       | 97.79%                 |
| rule10 (k = 2) | 2       | 2.0  | 2   | 0.29 s       | 99.01%                 |
| model  | 2               | 2.1  | 4   | 0.28 s       | 98.95%                 |

- Verdict by the bar: **model earlier.** The median paired difference to the
  1-minute rule was -3.0 (mean -3.43); the model was earlier on all 77 bursts.
  The expectation (same or later) was wrong. A hypothesis, not tested: the
  model also uses the 5-minute count and the gap between requests, not only
  `frequency_1min`.
- The model is not earlier than the 10-second rule (median 2 for both; mean
  2.1 against 2.0), so the advantage over the 1-minute rule is the advantage
  of a short window, not of learning. The 10-second rule exists only offline;
  the Go tracker has no 10-second window.
- The effect is small: about 3.4 fewer misses per burst than the 1-minute
  rule, with about 9.6 qualifying bursts per sequence of 60,000 requests, is
  about 33 requests, about 0.05 points of hit rate (derived), a part of the
  0.24 points of Experiment 11. No burst was never admitted, and the burst
  requests hit the cache 98% to 99.7% of the time under all four policies.
- Raw output: `docs/raw-results/scratch-burst-detection-result.txt` and
  `.json`.

### Trade-offs / Limitations

- Hit-rate simulation of one burst configuration (burst share 0.10, 30 s), 77
  bursts from 8 seeds, one capacity.
- The model was scored without the gate. The service rejects keys with
  `frequency_1min` below 5 before the model sees them, so the model's position
  there is at least about 5 (an inference from the code, not measured); the
  advantage over the 1-minute rule would shrink to about one request.
- The burst key is picked among keys idle for at least 10 s, mostly unpopular
  ones; a burst on a popular key, a slower ramp-up or a burst that overlaps
  another was not examined.
- Revisit if the viral-traffic work on the separate branch produces a workload
  with a ramp-up before the peak, where a forward-looking feature could
  matter.

---

## Learned Eviction on Drifting Workloads (Scratch Study)

### Problem

Learned eviction was ahead of the best simple policy on real traces (+2.7 to
+6.2 points) but not on the stationary synthetic workload (-0.35 points). Is
the lead a matter of temporal structure? The regime study built two drifting
workloads in which an admission oracle had 3.4 to 3.9 points of room and LFU
collapsed, so they are the natural place to look.

### Decision

Run the stage 1 and stage 2 code of `trace_eviction.py`, unchanged, on the two
drifting workloads of `regime_ceiling.py` (Zipf 0.9, 5,000 posts, capacity
250, 60,000 requests at 100 per second; the mapping from popularity rank to
post is replaced by a fresh random one every 10,000 or every 20,000 requests),
seeds 1201 to 1208, with the script `eviction_drift.py` (scratch, not
committed, 6 tests in `test_eviction_drift.py`). Every miss is admitted; the
first 60% of the requests is the training period, which covers 3.6 and 1.8
phases; the best simple policy (LRU, LFU, the 1-minute rule, the 10-second
rule) is chosen per seed on the test period.

- Bars, the same as for the stationary workload and fixed before the run, for
  each regime: stage 1 (Belady minus best simple) a mean of at least 3.0
  points; stage 2 (learned minus best simple) a mean of at least 1.8 points
  and positive on at least 6 of 8 seeds. Overall: supported if both regimes
  meet both bars, partial if one does, not supported otherwise; no
  confirmation if the bars are missed. Expectation written before: stage 1 met
  by a wide margin, stage 2 met with a probability of about 40 to 50 percent
  (a hypothesis).
- Checks before the drift runs: on the stationary workload, seeds 1101 and
  1102 gave stage 1 +8.70 and +7.93 and stage 2 -0.28 and -0.67, inside the
  ranges recorded for that workload; and in the drift workload of the first
  seed 17 (and 18) of the 250 most requested keys of the first phase were also
  among the top 250 of the second phase (about 13 by chance), so the ranking
  did change.

### Why

| regime | best simple policy | Belady minus best simple | learned minus best simple | per seed | seeds positive | learned minus sampled LRU |
| ------ | ------------------ | ------------------------ | ------------------------- | -------- | -------------- | ------------------------- |
| drift every 10,000 | rule k = 3 (5 seeds), rule10 k = 1 (3 seeds) | +13.51 (+13.30 to +13.80) | +0.01 | -0.79 to +0.67 | 5 of 8 | +7.09 |
| drift every 20,000 | rule k = 3 (8 seeds) | +11.90 (+11.47 to +12.28) | -0.93 | -2.08 to -0.38 | 0 of 8 | +8.05 |

- Verdict by the bars: stage 1 met in both regimes, stage 2 missed in both, so
  the lead is **not supported on the drifting workloads**. The confirmation
  was not run.
- The learned policy is far above LRU (about 48.6% to 51.6% against about 42%
  to 43.5%) and the sampled LRU control equals LRU within 0.1 points, so the
  model learns something; it does not beat the best simple policy, which is a
  frequency admission rule. The oracle for admission had +3.0 to +4.6 points
  of room on these seeds (+3.04 to +4.64).
- Compared with the stationary workload (-0.35, 0 of 8 seeds), the result is
  slightly better with the shorter phase (+0.01, 5 of 8) and worse with the
  longer one (-0.93, 0 of 8): no consistent gain from drift. The lead on real
  traces is not reproduced by this kind of ranking drift; its cause was not
  identified.
- A hypothesis, not tested: the study admits every miss, and the rule's
  advantage is that it keeps one-time keys out of the cache, which an
  eviction-only policy cannot do. Combining eviction with admission would test
  it; seeds 1201 to 1208 are now used, so it needs new seeds and a bar fixed
  beforehand.
- Consequence: porting learned eviction to the Go service remains unjustified
  (see "Porting Learned Eviction to the Go Service" in
  `rejected-alternatives.md`).
- Raw output: `docs/raw-results/scratch-eviction-drift-result.txt` and
  `.json`. The run took about 8 minutes.

> **Update:** the combination with an admission rule was then tested on new
> seeds with a bar fixed beforehand (see "Learned Eviction Combined with an
> Admission Rule (Scratch Study)"): not supported. The revisit condition about
> combining eviction with admission below is therefore used up.

### Trade-offs / Limitations

- The drift is constructed (a complete random replacement of the popularity
  ranking at fixed intervals, independent requests inside a phase), not a
  model of viral traffic or of real access patterns.
- Hit rate only, one capacity (250), objects not bytes, no latency, no writes
  or TTL. The best simple policy is chosen per seed on the test period, which
  favors the baselines; the sign is negative or zero on most seeds.
- Not tried: features that detect a ranking change, training on the most
  recent phase only, or a different training period; any further attempt on
  seeds 1201 to 1208 would be less reliable.
- Revisit if eviction is combined with admission on new seeds with a bar fixed
  beforehand, or if a workload with scans or another kind of structure is
  available.

---

## Learned Eviction Combined with an Admission Rule (Scratch Study)

### Problem

The earlier eviction studies admitted every miss, and the learned policy could
not beat the best simple policy, a frequency admission rule, on the synthetic
workloads (stationary -0.35 points; drifting +0.01 and -0.93 points). Does a
model that chooses the eviction victim add anything when the cache is also
protected by an admission rule?

### Decision

Test a combined policy with the script `eviction_admission.py` (scratch, not
committed, 8 tests in `test_eviction_admission.py`): a miss enters the cache
only if its key had at least k requests in the last 6,000 requests (one minute
at 100 per second), k tuned on the last 15% of the training period for "rule +
LRU" (12 values, ties to the lowest); the victim is chosen by the learned
model of `trace_eviction.py`, unchanged, trained on the evictions of "rule +
LRU" in the training period. Controls: "rule + LRU" and "rule + sampled LRU"
with the same k.

- Workloads: the stationary workload and the two drifting workloads of the
  regime study (Zipf 0.9, 5,000 posts, capacity 250, 60,000 requests), seeds
  1301 to 1308 (not used before), first 60% training, hit rate on the last
  40%; the best simple policy is chosen per seed on the test period (favors
  the baselines).
- Bar, fixed before the run and the same as for the earlier eviction studies,
  per regime: combined minus best simple a mean of at least 1.8 points and
  positive on at least 6 of 8 seeds; a regime in which a seed has too few
  training samples (the cache is rarely full) counts as not met. Overall:
  supported if all three regimes meet it, partial if one or two do, not
  supported if none. Secondary, no bar: combined minus "rule + LRU".
  Expectation written before: stationary missed, drifting the only chance,
  about 15 to 20 percent for "supported" (a hypothesis).
- Checks before the run: with k = 0 the pipeline reproduced
  `trace_eviction.stage2` exactly (54.9125% on seed 1101), and the tests
  compare the admission simulator with an independent list-based LRU.

### Why

| regime | k | training samples | combined minus best simple | seeds positive | combined minus rule + LRU | seeds positive |
| ------ | - | ---------------- | -------------------------- | -------------- | ------------------------- | -------------- |
| stationary | 5 or 6 | 0 on 6 seeds, 48 on one, 1,104 on one | +0.20 (one usable seed) | 1 of 1 | +0.20 | 1 of 1 |
| drift every 10,000 | 2 | 57,920 to 61,376 | +0.36 (-0.23 to +0.85) | 7 of 8 | +1.01 (+0.46 to +1.38) | 8 of 8 |
| drift every 20,000 | 4 or 5 | 3,456 to 7,360 | -1.21 (-1.61 to -0.42) | 0 of 8 | -1.00 | 0 of 8 |

- Verdict by the bar: missed in all three regimes, **not supported**. The
  confirmation was not run.
- Stationary: the strict rule (k = 5 or 6) keeps the cache from filling, so
  evictions are rare and the choice of victim hardly matters (a hypothesis, in
  line with the ceiling calculation).
- Drifting every 10,000 requests: the model adds about 1.01 points to "rule +
  LRU" on all 8 seeds, and the sampled-LRU control equals "rule + LRU" within
  0.08 points, so the gain comes from the model. But "rule + LRU" with k tuned
  on the training period (k = 2) is below the best simple policy, chosen per
  seed on the test period (rule k = 3 or the 10-second rule), so the lead over
  the best simple policy is only +0.36 points, about 0.016 ms at a read of 4.5
  ms (derived), below the parity limit of 0.02 ms.
- Drifting every 20,000 requests: the model loses about 1.00 point against
  "rule + LRU" on all 8 seeds; it was trained on only 3.5 to 7.4 thousand
  samples. The cause was not examined (a hypothesis: few samples, and a change
  of the ranking inside the training period).
- Consequence: learned eviction stays a result of real traces in hit-rate
  simulation; it was not reproduced on the stationary workload, on two
  drifting workloads or with admission, and the cause of the lead on real
  traces is not identified. Porting it to the Go service remains unjustified
  (see "Porting Learned Eviction to the Go Service" in
  `rejected-alternatives.md`).
- The run took about 3 minutes (175 s). Raw output:
  `docs/raw-results/scratch-eviction-admission-result.txt` and `.json`.

### Trade-offs / Limitations

- Synthetic workloads only, hit rate only, one capacity (250), objects not
  bytes, no latency, no writes or TTL.
- The admission rule of the combined policy has its k tuned on the training
  period, while the best simple policy is chosen on the test period, which
  favors the baselines; the second measure (against "rule + LRU" with the same
  k) does not have that asymmetry.
- The exploratory option on real trace samples was not run; those data were
  used before and no unused cluster is left.
- Seeds 1301 to 1308 are now used; a further attempt on them would be less
  reliable. Not tried: a model trained on more samples (for example collected
  without the admission rule), features that detect a change of the ranking.
- Revisit if a workload with another kind of structure, or a reason for the
  lead on real traces, is found.
