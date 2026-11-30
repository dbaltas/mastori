# Todos

Notes on state: revised 2026-11-18 to match `docs/cloud-k8s-prep.md` (revised
plan). Items 1–3 were confirmed open in code at `49100ff`; they were surfaced
by the 2026-11-15 mockworker-scaling experiment
(`benchmark/experiments/20261115-mockworker-scaling.yaml`). Items are grouped
by milestone; every fix ships with unit tests covering happy path and
error/edge cases.

## Milestone 0 — local prerequisites (kind, no cloud spend)

### Redis hygiene (from the 2026-11-15 experiment)

- [x] **Expire finished chunk streams.** `internal/worker/runner.go` writes
  `jobs:chunks:<job_id>` with only `MaxLen: 10000`; nothing ever deletes or
  expires the stream. ~80MB/run accumulated; 1.74GB / 238K keys invalidated
  afternoon measurements and OOMKilled Redis mid-run. Fix: `EXPIRE
  jobs:chunks:<job_id>` (5–10 min) when the worker publishes the final `done`
  chunk (or when the API finishes streaming). Per-key TTL, safe during
  concurrent runs. Optional: a `make redis-flush` escape hatch (manual, between
  runs only — kills in-flight jobs and consumer groups). Done 2026-11-18:
  `ChunksTTL` on the runner (default 10m, `WORKER_CHUNKS_TTL_SECONDS`, 0 →
  default, negative disables), `make redis-flush` target added.
- [x] **Scheduler recreates its consumer group.** `scheduler.go` calls
  `XGroupCreateMkStream` once at startup; after a FLUSHDB the scheduler keeps
  erroring on `read jobs` until restarted. Detect `NOGROUP` on the read loop
  and recreate the group (or recreate on every iteration — MkStream is idempotent).
  Done 2026-11-18: `ensureGroup` helper, `NOGROUP` detection recreates the
  group, `dispatch_error{nogroup}` metric.

### Dead-worker reclaim

- [x] Jobs dispatched to a worker that crashes are never reclaimed or
  re-dispatched (`jobs:worker:<id>` streams accumulate; clients hang until
  timeout). Look at `XAUTOCLAIM`/pending inspection on worker streams, driven
  by registry liveness. Done 2026-11-18: minimal reclaim — scheduler pass
  (1s ticker) finds `jobs:worker:*` streams whose registry heartbeat is gone,
  re-dispatches stranded entries via the shared MULTI `place()`, deletes the
  dead stream, `mastori_scheduler_reclaims_total` metric, sets `run:interrupted`.
  Failure behavior still to be covered by the Failure CI kind tests below.

### Run status + results schema v0.1 (decided 2026-11-18)

- [x] Add `status: running|valid|invalid` to the run/result format. A mid-run
  Redis restart, scheduler crash, or unreclaimed worker loss ends the
  experiment with status `invalid`. No Redis PVC on cloud; restart voids the
  run by design. Done 2026-11-18: summary written as `running` at run start,
  rewritten at finalize; `invalid` on any measured-request failure or the
  scheduler's `run:interrupted` flag (warmup-only failures keep the run valid).
- [x] Add `schema_version: 0.1` to every exported result and run manifest.
  Done 2026-11-18: on both JSONL records and the run summary.
- [x] Update the HF results repo writer (benchmark submodule) to carry
  version `0.1` in the same change. Done 2026-11-18: benchmark submodule
  pointer moved to `423ae0f` (schema v0.1 doc on the HF repo, pushed).
- [x] Unit tests: happy path → `valid`, each interruption path → `invalid`,
  version field present in all exports. Done 2026-11-18:
  `internal/traffic/status_test.go`, reclaim tests in `internal/scheduler`.

### Kustomize refactor + pool placement

- [x] Split `deploy/kubernetes/` into kustomize base + `local` overlay.
  NodePort + `extraPortMappings` stay in the `local` overlay only;
  `make cluster-up && make cluster-deploy` must behave identically on kind.
  Done 2026-11-19: `deploy/kubernetes/base` + `overlays/{local,inference,aws}`.
- [x] Add `nodeSelector`/tolerations/topology spread to every workload (API,
  Redis, scheduler, mock workers, observability). GPU nodes get the
  `mastori/gpu: true` taint; only inference workloads tolerate it. Verify
  placement on kind with the existing labeled nodes. Done 2026-11-19
  (kustomize refactor commit); GPU-pool taints applied by `make cluster-up`.
- [x] Fake NVIDIA devices for the kind GPU pool: `cmd/fakegpu` +
  `internal/fakegpu` DaemonSet (`overlays/inference/fakegpu.yaml`) patches
  node status allocatable with `nvidia.com/gpu` and re-asserts it every
  2s (kubelet rewrites node status ~every 10s and drops extended resources
  it does not manage); `vllmworker` requests/limits
  `nvidia.com/gpu: 1`, replicas 1. Unit tests in `internal/fakegpu`;
  fast CI renders the overlay (`make kustomize-verify`). Done 2026-11-19.

### Export / teardown loop

- [ ] Define and implement the export-before-destroy checklist: JSONL
  results, run manifest (provider, instance types, driver, image digests,
  node info), Prometheus snapshot, traces → git results repo. Make targets
  for provision → run → export → destroy.

### Integration tests (scope agreed 2026-11-18)

- [ ] **Fast CI:** render every kustomize overlay, validate schemas, reject
  mutable image tags.
- [ ] **kind CI:** deploy the local overlay, run the existing
  API→Redis→scheduler→worker flow (extend current integration tests).
- [ ] **Failure CI:** restart Redis, scheduler, and workers; assert defined
  recovery behavior and `invalid` statuses.

### Datasets in-cluster cache reuse

- [x] The traffic Job's `datasets` initContainer re-fetches the full dataset
  cache from Hugging Face on **every run** (~15–25s of per-run overhead over
  the NAT) into a fresh `emptyDir`. Done 2026-11-21 (S3-backed remote cache):
  `/datasets prepare` restores a single tar.gz pack from the private S3
  bucket keyed on the `datasets.yaml` manifest SHA
  (`datasets/<manifestSHA>/cache.tar.gz` + `.sha256` sidecar); on a miss it
  fetches from HF, packs, and uploads (first run pays the fetch once). S3 VPC
  gateway endpoint in Terraform keeps in-region pulls free of NAT processing
  charges; IRSA role for the `traffic` ServiceAccount (read+write, this
  bucket only); 90-day expiry reclaims stale manifest versions. Kind/local
  runs keep the direct fetch (`DATASETS_S3_BUCKET` unset). Unit tests with an
  in-memory store (`internal/datasets/store_test.go`) and an S3-API
  integration test against throwaway LocalStack (`make test-integration`,
  `test/integration/datasets_cache_test.go`).

### Structured environment capture

- [x] **Automate provenance capture at experiment start.** The 2026-11-19
  EKS environment snapshot was a manual scrape under time pressure (image
  digest, api-configmap, deployments, node type/capacity grabbed from the
  live cluster right before destroy — the failed-NAT lesson made the window
  unpredictable). Done as `make cluster-env-capture EXPERIMENT=<name>`:
  raw kubectl dumps (nodes, pods, configmaps, image digests, kubectl
  version, host info, dataset manifest SHA) into
  `benchmark/results/<experiment>/environment/`, plus a generated
  `PROVENANCE.md` skeleton. `cluster-run-traffic`/`aws-run-traffic` call it
  automatically when `EXPERIMENT` is set and no `PROVENANCE.md` exists yet.
  Still hand-finished: the context notes (co-location caveats, Redis state,
  image build source). GPU driver/CUDA info joins in Milestone 2.

### Local quality (pre-cloud, not blocking)

- [ ] 3 workers regressed vs 2 at 20K requests (dispatch/Redis contention);
  3 workers won on throughput only at 30K. Investigate whether the bottleneck
  is the scheduler loop, worker-list caching (250ms stale), or Redis itself;
  add dispatch-rate metrics if needed.
- [ ] Queue-aware (V2) policy: least-loaded uses stream length only; consider
  queue depth + in-flight-aware dispatch before cloud experiments.
- [ ] **CPU-capped local knee check.** The first EKS run showed the knee
  arriving earlier than on the host (p95 2163ms at 10K/30s vs 1243ms on
  kind; everything shares one m6g.xlarge vs a spread-out M4 Pro). Test the
  contention hypothesis: cap the kind node to m6g.xlarge shape
  (`docker update --cpus 4 --memory 16g kind-control-plane`) and rerun the
  1K/5K/10K loop. If p95 at 10K moves from ~1.2s toward ~2.2s, CPU
  contention is confirmed as the cause; revert with `--cpus 0 --memory 0g`.
- [ ] Rerun the knee sweep with the vllmworker/Ollama inference layer
  (it was 0 replicas in the 2026-11-15 run) so mock findings have a
  real-inference comparison. Same experiment config shape.

## Milestone 1 — AWS, CPU/mock-worker EKS, private (eu-north-1)

- [ ] **Request GPU quota on day 1**, in parallel with everything below
  (new accounts start at zero; approvals can take days).

- [ ] **Verify claims before committing spend:** EKS free-tier terms, GPU
  instance availability and pricing in eu-north-1, with dated calculator links.
- [x] **Terraform (one module, no provider abstraction):** VPC (2 AZ subnets,
  workloads in one AZ), NAT + EIP, EKS control plane, one **on-demand**
  Graviton managed node group (private subnet, no public IPs), security
  groups, IAM roles (cluster, nodes, IRSA). No load balancer — private
  access via port-forward/tunnel, access steps documented in the run checklist.
  Done 2026-11-18 in `2606353`; node group carries the `mastori/pool=cpu`
  label every workload selects (`eks.tf`, 2026-11-18). `terraform plan/apply`
  still to be exercised against a real account.
- [ ] **ECR + CI:** multi-arch image builds (`buildx`), push to ECR,
  deployments pin images by digest; provenance recorded in the run manifest.
  Partial 2026-11-18: multi-arch buildx images publish to **GHCR**
  (`3ab82c7`) — the ECR move (to bound NAT cost, with VPC endpoints) and
  digest pinning are still open; the `aws` overlay meanwhile rewrites to
  `ghcr.io/dbaltas/mastori:latest` with `imagePullPolicy: Always`.
- [x] **Introduce ECR (with VPC endpoints) to control image-download costs.**
  Motivated by the 2026-11-20 g5.xlarge smoke test: `vllm/vllm-openai` is
  ~25GB uncompressed (~10–12GB compressed over the wire from Docker Hub
  through the NAT), plus 3.5–16GB model weights per model. Every GPU node
  pull pays NAT data processing + egress from Docker Hub; a same-region ECR
  pull with VPC gateway endpoints is free of NAT processing charges.
  Done 2026-11-21: long-lived module `infra/aws-ecr` (own state, survives
  `aws-destroy`) with repos `mastori`, `mastori/vllm`, `mastori/weights`;
  `infra/aws` reads the repo via data source and creates `ecr.api`/`ecr.dkr`
  interface endpoints (azs[0] only) + the free S3 gateway endpoint; `aws`/
  `aws/traffic`/`aws-inference` overlays rewritten to ECR refs. Validated
  live: base workloads pulled from ECR with **zero** NAT-gateway bytes
  during the pull window (pulls bypass NAT via the endpoints). Heavy images
  mirrored once from inside the cluster (`overlays/aws/mirror-jobs.yaml`,
  `make aws-mirror-images`): `vllm-openai:v0.34.0` 11.3GB, Qwen3-4B weights
  6.3GB — one-time NAT in ≈ $0.83 + endpoint processing ≈ $0.19; registry
  storage ≈ $1.80/mo. Digest pinning (above) stays a separate item.
  Open: switch `docker-publish.yml` CI to ECR (needs AWS creds in Actions;
  GHCR remains the fallback), and re-check the NAT CloudWatch metrics
  anomaly (datapoints stayed empty even during the mirror window — routing
  leaves only the NAT as internet egress, so topology is the proof).
- [x] **`aws` overlay:** IRSA annotations, node sizes, region. Nothing
  app-specific in the overlay. Done 2026-11-18:
  `deploy/kubernetes/overlays/aws` — image rewrite + `Always` pull policy
  only; IRSA deferred (nothing in Milestone 1 calls AWS APIs), node sizes
  stay in Terraform tfvars. The traffic Job lives in
  `overlays/aws/traffic/traffic-job.yaml` and is applied by
  `make aws-run-traffic`; kind still applies the same file raw.
- [x] **In-cluster traffic Job:** `cmd/traffic` as a Job on the CPU pool
  calling the API ClusterIP; limits 1 CPU / 500 Mi. Done 2026-11-18 in
  `bd4aa68` (TRAFFIC_* env config, stdout records, summary provenance SHA).
- [x] **Datasets in-cluster:** fetch dataset prompts inside the cluster
  (fetcher Job on the CPU pool or preloaded), so no data lands on nodes and
  the traffic Job has prompts to replay. Done 2026-11-18: datasets
  fetch + validate initContainers inside the traffic Job (`bd4aa68`).
- [ ] **Cost guardrails:** AWS Budgets alert, documented `make destroy`
  teardown target.
- [ ] **Acceptance:** EKS up, one CPU node, API + Redis + scheduler + mock
  workers healthy, one benchmark run via the in-cluster traffic Job, results
  + manifest + metrics snapshot pushed to the results repo, cluster destroyed,
  results intact. 2026-11-18: `make aws-deploy` / `aws-status` /
  `aws-run-traffic` targets and the fast manifests+terraform CI workflow
  landed; everything else above still needs a real EKS run.

## Milestone 2 — GPU / vLLM on EKS (gated: quota + capacity confirmed)

### 2026-11-23 tok/s utilization session (exploratory, teardown done)

- [x] Bring-up + 12-run tok/s ladder; results in
  `benchmark/results/20261123-eks-gpu-vllm-toks/` (runs/ 12 summaries +
  JSONL, metrics/prometheus-20261123-1703-1745.json 157 metrics,
  environment/ hand-finished, runs/MANIFEST.md full tables + findings).
  All runs valid, 0 failures, 0 rejections at every layer.
- [x] **Hardware substitution caught in provenance**: the node was
  **g5.xlarge A10G** (tfvars fallback; g6.xlarge dry in 1a, then in
  1b the ASG took g5.xlarge). So today's 6.5K prefill / 1.6K decode
  plateau figures are A10G — the 11-22 19K/12.2K ceilings are L4;
  do not diff across. A10G-vs-L4 same-shape comparison still needed.
- [x] **vLLM waiting-queue telemetry now live** (the 11-22 gap):
  `vllm:num_requests_waiting` scraped every run; peaked at 727–739 in
  saturation runs, 0 in sub-knee runs. vLLM's internal queue is
  self-limited ~740; system-wide running+waiting ~990 < 1024 budget.
- [ ] **Traffic sender silently skips offered arrivals** (found today,
  scope agreed with user, NOT implemented): the measured send loop
  re-derives delays from current elapsed time and blocks on the
  inflight semaphore without accumulating a schedule
  (`internal/traffic/runner.go` measured loop, `tracked:false`) — at
  600 rq/s offered, ~7.9K of ~12K arrivals were never sent, with no
  counter. Fix: offered/sent/skipped accounting in the summary (+ the
  true steps-average `requested_rate` — today it reported the default
  `rate` flag 10 instead). Unit tests per AGENTS.md. **This is the
  first item for the next session.**
- [ ] **Valve order documented**: runner semaphore (silent) → API 429
  `server busy` at `MAX_INFLIGHT=1000` (marks run invalid) → vLLM
  admission 429/503 (dies in the worker as a timeout, per the backlog
  investigation). With current caps vLLM's own admission cap is
  unreachable in-cluster; reaching it needs TRAFFIC_MAX_INFLIGHT and
  API MAX_INFLIGHT > ~2500.
- [x] promcapture default-match anchoring bug fixed
  (`vllm:.*|DCGM_.*|mastori_.*`, `TestDefaultMatchAnchoredNames`).
  Done 2026-11-30: on main (`2cef61c`, CI workflow in the tf merge);
  push pending with the rest of main.
- [ ] Export-before-destroy for this session done for metrics+runs+
  provenance; results submodule committed (`2e44ea9`, story included,
  pointer bumped in `d2a5584`) — **only the push is open**
  (Milestone 2 "formal experiment dir" item).


- [ ] **NVIDIA stack:** GPU Operator (or device plugin), pinned driver/CUDA
  versions, `dcgm-exporter` metrics, DCGM pre-run diagnostics before a GPU
  enters a comparison. Partial 2026-11-20 (groundwork): GPU node group
  Terraform-side (`infra/aws/eks.tf`, `AL2023_x86_64_NVIDIA` AMI, scale-to-
  zero, `mastori/pool=gpu` label + `mastori/gpu` taint); NVIDIA device
  plugin + dcgm-exporter via Helm (`make aws-nvidia`, tolerations for the
  mastori/gpu taint, GFD labels on); Prometheus scrapes dcgm on port 9400
  (RBAC glue in `overlays/aws-nvidia`). Still open: verify driver/CUDA on a
  live node, pin versions, DCGM pre-run diagnostics.
- [ ] **Real vLLM server Deployment:** model weights, `nvidia.com/gpu`
  requests, HF token secret, model cache on PVC or object storage (not
  re-downloaded per pod), GPU startup/readiness probes. `cmd/vllmworker`
  stays a CPU-pool bridge (or sidecar) in front of it. Partial 2026-11-20:
  `overlays/aws-inference` deploys adapter + vllmworker with
  `nvidia.com/gpu: 1` on the GPU pool (GHCR images); vllmworker stays
  Pending until the GPU pool is scaled (`make aws-gpu-scale`). The adapter
  backend URL still points at the kind-local Ollama endpoint.
  Partial 2026-11-21: real vLLM server wired in `overlays/aws-inference`
  (`vllm-server.yaml`: ECR `mastori/vllm:v0.34.0`, Qwen3-4B weights exported
  from the ECR weights image by an initContainer into an emptyDir, served
  OpenAI-compatible on `vllm:8000`; bridge `vllmworker` calls it directly,
  GPU-unclaimed). Not yet verified end to end: first bring-up was killed by
  the root-volume bug (see GPU node learnings) and the stack was torn down
  before the fix could prove out. Next run order: `aws-apply`, `aws-nvidia`,
  `aws-gpu-scale GPU_NODES=1`, `aws-deploy-inference`, then verify
  `vllm` /health + one `/v1/chat/completions` before any traffic.
  **GPU node learnings (2026-11-21 run 1) — first-thing check-list:**
  - g5.* is NOT offered in eu-north-1a (11-20 smoke test ran elsewhere);
    default is g6.xlarge (L4, 24GB) — and g6.xlarge is 4 vCPU / 16GB, same
    shape as g5.xlarge (verified via describe-instance-types; don't assume
    8/32). Node allocatable: ~3920m CPU, ~14.4Gi — size pods for that.
  - LT root volume: AL2023 EKS AMI roots on /dev/xvda; a /dev/sda1 mapping
    attaches an unused second disk instead of growing root → 20GB ephemeral
    and kubelet evictions. Fixed in `infra/aws/eks.tf` (LT v2, /dev/xvda
    120GB) but UNVERIFIED — confirm `kubectl get node <gpu>` capacity ≈ 120GB
    before re-running anything heavy.
  - NFD worker (nvdp chart) must tolerate the mastori/gpu taint or the GPU
    labels never land and the device-plugin DaemonSet never schedules
    (chicken-and-egg). Fixed via `nfd.worker.tolerations` in `make aws-nvidia`.
  - dcgm-exporter needs `serviceMonitor.enabled=false` (no Prometheus-Operator
    CRDs in this stack). Fixed in `make aws-nvidia`.
  - The vllmworker bridge must NOT request nvidia.com/gpu (JSON6902 unclaim
    in overlays/aws-inference) — the GPU belongs to the vllm server pod.
  - Pods cannot reach IMDS (hop limit 1): ECR auth inside pods comes from the
    `ecr-push-creds` secret (12h token; `make aws-mirror-images` refreshes).
  - Rolling updates of GPU-pod deployments deadlock (new pod waits for the
    GPU the old pod holds): recycle with `scale --replicas=0` → delete pods
    → `scale --replicas=1` instead of waiting on a hung rollout.
  - GPU nodegroup now spans both private AZs (`eks.tf`) and tfvars carries
    `gpu_instance_types = ["g6.xlarge", "g5.xlarge"]` (2026-11-23): 1a ran
    dry of g6.xlarge (InsufficientInstanceCapacity); node came up in 1b as
    g6.xlarge. Terraform-replacing the nodegroup resets scaling to 0 —
    re-run `aws-gpu-scale GPU_NODES=1` after any nodegroup replacement.
    Root-volume fix verified live: ephemeral-storage ≈ 120GB, gpu=1
    advertised. The inference-adapter is scaled to 0 on EKS (not in the
    cloud request path; vllmworker → vllm directly), and the
    inference-config overlay patch now points OLLAMA_BASE_URL at
    `http://vllm:8000` so the configmap is coherent if it's ever used.
  - Prometheus targets verified up at bring-up (vllm:8000, dcgm:9400,
    scheduler:8081, api): `vllm:num_requests_running/waiting`,
    `vllm:kv_cache_usage_perc`, `vllm:*_tokens_total`, scheduler queue
    gauges, `DCGM_FI_DEV_GPU_UTIL_RATIO` all present.
- [ ] **GPU node group** scales to zero; Budgets alert on; spot allowed only
  with the interrupted-run-is-invalid rule. Node group done 2026-11-20
  (`desired=min=0` default, ON_DEMAND; spot via `gpu_capacity_type`).
  Budgets alert + `make destroy` teardown doc still open (Milestone 1 item).
- [ ] Run the knee sweep end to end; verify GPU metrics are scraped and the
  run manifest records GPU model, driver, CUDA, instance type.
- [ ] Day-1 gates before first GPU run: request GPU quota, verify g5.xlarge
  availability in eu-north-1, dated pricing/calculator check.
  Update 2026-11-21: gate resolved by substitution — g5.* unavailable in
  1a, GPU default is g6.xlarge (L4); dated calculator check still open
  (~$0.80/h on-demand L4, re-verify before relying on it). Knee-cap
  experiment plumbing is ready: one GPU node
  (`make aws-gpu-scale GPU_NODES=1`), vllm + qwen3-4b weights already in
  ECR (no HF/Docker Hub downloads on nodes), `overlays/aws/traffic`
  rewritten to ECR. Run recipe: scale GPU to 1, `make aws-deploy-inference`,
  then `make aws-run-traffic TRAFFIC_MODEL=qwen3-4b TRAFFIC_WORKLOAD=short
  TRAFFIC_STEPS="5:60s,10:60s,20:60s,40:60s,80:60s" TRAFFIC_WARMUP=1m`
  (TRAFFIC_STEPS is supported by cmd/traffic applyEnv). The aws-inference
  overlay now scales mockworker to 0 itself (2026-11-24 review fix), so the
  manual scale-down step is gone. Output length is no longer open:
  `TRAFFIC_MAX_TOKENS` (+ `TRAFFIC_IGNORE_EOS`, `TRAFFIC_TEMPERATURE=0`)
  sends an explicit cap with every request (2026-11-24 review fix), so the
  knee analysis gets a known output length without INFERENCE_MAX_TOKENS.
- [ ] **Get the AWS account ID out of git.** `273354666694` is hardcoded in
  the overlays (ECR refs in `kustomization.yaml` files, `mirror-jobs.yaml`,
  `vllm-server.yaml`, traffic IRSA role/bucket) and in `infra/aws-ecr`. The
  2026-11-22 hardcode of the traffic placeholders was reverted; the rest
  predates it. Durable fix: generate ECR registry / bucket / role ARN from
  `terraform output` at deploy time (small make target), then scrub history
  before the repo goes public.
- [ ] **Clean up `make aws-run-traffic`.** The target grew ad-hoc
  (TRAFFIC_* env passthrough, model/workload/steps wiring, the mockworker
  scale-down dance); restructure it before the knee sweep so the run recipe
  above is one command instead of a checklist.
- [ ] **Queue before vLLM + 429 handling at high request rates.** Question
  to answer during the knee sweep: does the queue-before-inference path
  hold at 1k req/s, and does the adapter/worker return 429s the traffic
  runner handles (retry/backoff) instead of failing runs? 2026-11-22 GPU
  samples showed full-GPU bursts then idle — measure whether request
  queuing smooths that or dumps bursts straight onto the GPU.
- [ ] **GPU/vLLM knee sweep 2026-11-22 (exploratory) — done, findings in
  `benchmark/results/20261122-eks-gpu-vllm-knee/runs/MANIFEST.md`.**
  Real vLLM + Qwen3-4B on g6.xlarge L4: flat floor through ~1-2K offered
  (p50 ~630ms, TTFT ~36ms), knee between 10K and 20K (completion 100%→~50%),
  no strong forward/reverse hysteresis; L4 ceiling ~19K prefill / ~12.2K
  decode tok/s (client-side); failure taxonomy mapped (429 admission cap,
  503 Redis pool starvation, dial-refused bursts, deep-queue OOMs).
  Open items from it:
  - [ ] Deploy REDIS_POOL_SIZE (code committed `1d056d6`, needs push → CI →
    GHCR → api rollout restart) and rerun the reversed ladder error-free
    (20K/30K points: no 429, no pool-starvation 503, no OOM).
  - [ ] Add a Prometheus scrape for `vllm:8000/metrics` (engine counters:
    `vllm:prompt_tokens_total` / `generation_tokens_total`) — the one
    telemetry gap; today only client-side + DCGM + api metrics were scraped.
  - [ ] Fix `make aws-gpu-scale GPU_NODES=0` (it sets maxSize=0, invalid;
    must clamp maxSize=1 while min/desired go to 0).
  - [ ] Formal experiment dir: `PROVENANCE.md` hand-finished, results
    submodule committed/pushed, story written; then teardown.
  - [ ] Decide the admission-cap story for the formal run: 429-at-1000
    (knee under admission control) vs open admission at 5000 (pure
    saturation latency profile) — today's data supports either; pick one
    methodology and record it. Decided 2026-11-23 for the tok/s GPU
    utilization runs: open admission (no 429 shaping, MAX_INFLIGHT high) so
    the engine is driven to true saturation and peak tok/s is measurable;
    the 429-at-cap variant stays an option for a later formal knee run.
### GPU/vLLM queue-cap re-baseline 2026-11-24 (`benchmark/results/20261124-redis-queue-cap/`)

First session with every P0 measurement fix live + the scheduler admission
cap (`SCHEDULER_WORKER_QUEUE_LIMIT=100`, `fa078c7`), run as the randomized
protocol pilot (`scripts/randomized-protocol.sh`, review 05 §6/H7). 8 runs,
two shuffled passes of the 5/10/20/40 ladder, 2m windows, 30s warmup, Redis
flush between runs. Story + experiment YAML written; story numbers generated
by `scripts/story-numbers.py` (review 05 §6 analysis rule). Results still in
`results/cluster/` + untracked experiment dir — needs submodule commit/push.

- Findings: queue moved home (vLLM waiting 0 all session, platform queue
  up to ~2,260, worker stream pinned at cap 100, vLLM running max 100 of
  the pinned max_num_seqs 256, 10,077 `workers_full`); A10G decode ceiling
  ~2.6K output tok/s at batch ~100 (TPOT p50 ~38.7 ms), valid-run p50
  6.09–10.02 s = service time at the cap (TTFT p50 70–130 ms); above
  capacity (~10 r/s at 256 tokens) the 60 s `REQUEST_TIMEOUT` valve is
  deterministic (successes 1,200/800 repeat across reps, clean timeout_504
  stream errors, no 429/503/OOM).
- New issue found: **the 60 s valve wastes ~24% of decode** (917,200 of
  3,795,664 engine tokens generated for requests abandoned at the
  deadline — abandon-after-dispatch; rate-40 warmups hit the valve too).
  Fix direction: deadline-aware dispatch in the scheduler.
- Open for the formal re-baseline / Experiment 7 (review §5): N ≥ 5 per
  config with engine restarts between configs (the restart step did not
  fire this session — RESTART_ENGINE=0; 23.2% cache-hit carryover),
  cache control or ≥10× unique prompts (M1), direct `vllm bench serve`
  baseline (M3), Poisson arrivals (M2), scrape ≤ 5 s, DCGM diag (M7),
  billing log (M8), and the `skipped_offered` 1–6 root cause on valid
  runs (root-caused 2026-11-30: accounting artifact — the schedule never
  sends at the window start, once per step segment, while offered counted
  the analytic integral; fixed with exact `scheduled_requests` in the
  summary, schema 0.3). Cap × `max_num_seqs` sweep still pending (H5).

### Benchmark methodology review 2026-11-24 (mastori-notes/review-2026-11-24/05-benchmark-methodology.md)

- [x] **H2 — completions stream mis-parsed.** `internal/worker/openai.go`
  parsed chat-completions `choices[].delta.content` while calling
  `/v1/completions`, so every real vLLM token was dropped: client TTFT
  equaled e2e, TPOT/ITL were uncomputable, and quality eval was impossible.
  Done 2026-11-24: worker parses `choices[].text` (the real completions
  schema), the local adapter emits the real shape for `/v1/completions`
  (role/content deltas stay on chat), regression tests pin both directions
  (chat-shaped stream yields no text chunks), and a vLLM-shaped stream
  fixture (`internal/worker/testdata/`) covers the parser.
- [x] **H2 — smoke gate.** One preflight streaming request must show
  `chunks > 1`, `TTFT < e2e`, and (for `ignore_eos` runs)
  `tokens_out == max_tokens`, or the run aborts. Done 2026-11-24:
  `TRAFFIC_SMOKE=true` (default in the cluster run targets), result recorded
  in the summary (`smoke_check`).
- [x] **H1 — mock workers steal GPU traffic.** Empty `WORKER_MODELS`
  matches every model, and round-robin then split the 11-22 GPU session 1:2
  with two mock workers. Done 2026-11-24: inference overlays register
  mockworker for `mock` only (`components/inference/mockworker-patch.yaml`),
  the aws-inference overlay scales mockworker to 0 itself, and runs gate on
  the scheduler: preflight `workers_healthy == TRAFFIC_EXPECTED_WORKERS`
  (fail-closed abort) plus per-worker `dispatched_total` captured into the
  summary (`dispatched_by_worker`).
- [x] **H3 — 16-token output default.** vLLM completions defaults
  `max_tokens=16`; 100% of the 11-23 requests finished on `length`. Done
  2026-11-24: `TRAFFIC_MAX_TOKENS`/`TRAFFIC_IGNORE_EOS`/`TRAFFIC_TEMPERATURE`
  flow through traffic → API → job → worker → vLLM (job-level params win
  over the worker's `INFERENCE_MAX_TOKENS`), and each JSONL row records the
  requested cap (`max_tokens`) next to actual `tokens_out`. Still open: per-
  workload output distributions (needs the §13 spec in the benchmark
  submodule).
- [x] **H5 (partial) — pin and record the vLLM scheduler knobs.** The 11-23
  story assumed `max_num_seqs=1024` while the engine ran the default 256.
  Done 2026-11-24: `vllm-server.yaml` pins `--max-num-seqs 256` explicitly
  (any sweep is a deliberate recorded change), and the summary records the
  sender inflight cap context (`max_inflight` via generation params +
  preflight worker counts). Still open: the story rewrites (H4) and the
  closed-loop/goodput protocol (H6/H7) for the re-baseline.

- [x] **Review follow-ups (2026-11-30, P1 #10/#11 + worker B3):**
  `run:interrupted` is now a monotonic Redis counter — the scheduler INCRs
  on reclaim (no TTL; 03 review #3), the driver reads it at run start and
  finalize and invalidates only when it moved (`interrupts_at_start/end`,
  stale history no longer taints later runs, concurrent runs comparable).
  Resolved config + traffic-binary git SHA were already embedded in every
  summary (`RunConfig`, vcs rev/modified). Worker sets the chunk-stream
  TTL with the terminal error chunk (was deferred to process return, so a
  failed job was observable as failed-but-un-expired). Schema bumped to
  0.3; `go test -race` clean.
- [x] **Architecture code review** — done 2026-11-24 as
  `mastori-notes/review-2026-11-24/` (system boundaries, scheduler
  position, provider layout); fixes landed on main 2026-11-24/30, the
  deliberate deferrals stay in the infra section above.
- [x] **Golang code review** — same review, files 02/03/06 (context and
  timeouts, goroutine lifetimes, error wrapping, test gaps); fixes landed
  on main 2026-11-24/30.

### Infra review 2026-11-24 (mastori-notes/review-2026-11-24/04-infra-terraform-k8s-ci.md)

Done 2026-11-24 (uncommitted in the `tf` worktree — coordinate applies):

- [x] **T-H1** — node groups `ignore_changes` desired/min (CPU + GPU); an
  apply can no longer drain scaled nodes mid-run. `make aws-gpu-scale
  GPU_NODES=0` clamps maxSize=1 (AWS rejects maxSize=0).
- [x] **T-H2 (prepared, not activated)** — commented S3 backend blocks in
  both `versions.tf` (`use_lockfile`), migration steps in
  `infra/aws/README.md`. Activation = bucket create + `terraform init
  -migrate-state` in both roots; deliberately NOT run while another session
  may be executing terraform.
- [x] **T-M1** — EKS access management: `access_config` +
  `aws_eks_access_entry`/`aws_eks_access_policy_association`
  (AmazonEKSClusterAdminPolicy), bootstrap creator-admin off.
  Default mode `API_AND_CONFIG_MAP` (safe on the live cluster); flip tfvars
  to `"API"` after `admin_principals` is set and verified.
- [x] **T-M2** — node groups follow `launch_template.latest_version` (both).
- [x] **T-M3** — GPU LT: gp3 throughput 500 / iops 6000, `encrypted`, IMDS
  hop limit 1 + required tokens; CPU LT: 50GB root + same metadata_options.
- [x] **T-M4** — tfvars example g5→g6 + single-type-per-series warning;
  README AZ/cross-AZ section rewritten; `make aws-gpu-type-check
  INSTANCE_TYPE=…` guard fails a mismatched run before traffic.
- [x] **T-M5** — managed `aws_eks_addon` for vpc-cni/kube-proxy/coredns/
  eks-pod-identity-agent (adopt on the live cluster restarts aws-node /
  coredns pods — not mid-run); unused `pod_cidr` removed.
- [x] **T-M6/T-M7** — log group `depends_on`; `upgrade_policy STANDARD`.
- [x] **T-L1** — provider `~> 6.0` (lock already on 6.73.0, no re-init);
  CI terraform 1.9.8 → 1.14.8 to match local.
- [x] **T-L2/L3/L4** — IRSA `aud` condition; `s3:HeadObject` dropped,
  `AbortMultipartUpload` added; TLS-only bucket policy, MPU abort rule,
  `BucketOwnerEnforced`.
- [x] **T-L6** — public endpoint + /32 documented as the supported path;
  `public_access_cidrs` uses null (no permanent diff).
- [x] **T-L8** — ECR default `IMMUTABLE` (in-place update; corrected
  re-mirrors need NEW tags, mirror-vllm skips existing); aws-ecr-destroy
  failure documented in Makefile + README; `*.log` gitignored.
- [x] **Nits** — unused instance profile dropped; ManagedBy/Stack default
  tags; stale vpc.tf comment fixed.
- [x] **K-H1** — aws-inference builds from `../aws` (+ images rewrite kept
  at overlay level: a parent's images transform does not reach component
  resources); mockworker→0 + WORKER_MODELS=mock stay as defense in depth.
  The code-level "empty WORKER_MODELS ≠ match-all" change is deliberately
  NOT made: the local stack's serve-any default is load-bearing there; the
  overlays pin explicitly instead.
- [x] **K-H2** — vLLM Recreate (deadlock gone); weights image is now
  busybox-based (bake: `crane append --base busybox:1.37`, tag
  `qwen3-4b-1cfa9a7`), pulled by the kubelet with node credentials — the
  12h push token is out of the vLLM pod-start path entirely.
- [x] **K-M1** — vLLM args pinned (gpu-mem-util, batched tokens, dtype,
  seed, prefix caching, chunked prefill); HF weights pinned to revision
  1cfa9a7… with per-file sha256 checks; crane pinned v0.22.1 + sha256;
  helm charts pinned (nvdp 0.20.2, dcgm-exporter 4.9.0).
- [x] **K-M2** — vLLM/api CPU limits removed (CFS throttling in the
  measured path); vllmworker moved to the CPU pool on EKS.
- [x] **K-M3** — redis: Recreate, `--appendonly no --save ""`,
  maxmemory 1600mb noeviction, liveness probe, `redis:7.4-alpine` digest.
- [x] **K-M4** — securityContext (runAsNonRoot, seccomp, drop ALL,
  readOnlyRootFilesystem + tmp emptyDirs) on every workload; PSA labels
  (mastori/observability baseline, nvidia privileged);
  automountServiceAccountToken=false except prometheus/fakegpu/traffic(IRSA).
- [x] **K-M5** — Grafana anonymous Viewer; kind port mappings bind
  127.0.0.1 (needs a cluster recreate to take effect).
- [x] **Lows/nits** — prometheus emptyDir + retention.size + Recreate;
  liveness probes everywhere; otel health_check + debug exporter removed;
  tempo sizeLimit; traffic Job resources + activeDeadlineSeconds + node
  securityContext; mirror jobs nodeSelector + pinned apk versions + pinned
  revisions/checksums; kind NodePort patches → shared component;
  decisions 10/11 (NetworkPolicy-by-design, PDB-only-on-api) documented.
- [x] **C-M1** — promcapture CI workflow added; pull_request triggers on
  all test workflows; terraform CI covers infra/aws-ecr + `fmt -recursive`
  + terraform 1.14.8.
- [x] **C-M2** — docker-publish gated behind vet+test (`needs:`), digest
  output exposed, provenance+sbom attestations.
- [x] **C-M3** — `.dockerignore` (git/worktrees/benchmark/infra/state).
- [x] **C lows/nits** — Dockerfile single cached `-trimpath` build, digest-
  pinned bases; ECR token piped (no temp file); `CONFIRM_DESTROY=1` guard;
  `AWS_REGION ?=`; `make test -race`; `make fmt` fails on unformatted;
  single `-l` selector; metrics capture port 7091; QEMU dropped; pages
  permissions job-scoped; paths-ignore infra/deploy; Dependabot
  (actions+docker).

Still open (deliberate deferrals, need coordination or tooling):

- [ ] **State backend activation** (T-H2): create the versioned bucket,
  uncomment backend blocks, `terraform init -migrate-state` in both roots —
  when no other session is running terraform.
- [ ] **Live-cluster applies** (access entries before the API flip; addon
  adoption restarts aws-node/coredns pods; LT edits roll node groups).
- [ ] **OIDC thumbprint → `tls_certificate` data source** (needs the TLS
  provider installed: one `terraform init`).
- [ ] **KMS CMK for k8s Secrets** (T-L7), **CNI policy split off the node
  role** (T-L5), **enhanced ECR scanning** — each is an apply-time cost
  change; decide per cost guardrail.
- [ ] **Digest pinning everywhere** (workload images, remaining third-party
  images; GHCR digests now surfaced via the publish workflow output).
- [ ] **Actions pinned to SHA** (Dependabot added as the first step);
  cosign signing + Trivy in CI.
- [ ] **kubeconform + reject-mutable-tags check** in kustomize CI
  (Milestone 0 item).
- [ ] **Account ID → kustomize replacements** (tracked in the older entry
  above); **inference-adapter fully dropped from the cloud path** (kept at
  replicas 0 — dropping it requires restructuring components/inference).

## Milestone 3 — Azure, concrete

- [ ] Port the same base + `azure` overlay + Terraform for AKS (on-demand
  CPU node group, workload-identity service accounts, ACR). No shared
  abstraction yet.

## Later

- [ ] Extract the provider abstraction from three concrete implementations
  (AWS, Azure, third), then Nebius (GPU-heavy), OVH, and Verda — re-checking
  Verda's pilot status at that point.
- [ ] Cross-provider experiment matrix. The experiment-config format in
  `benchmark/experiments/` and the site/stories pipeline are the
  reproducibility backbone — keep pinning image SHAs, dataset revisions, and
  cluster state per run.
