package scheduler

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"github.com/dbaltas/mastori/internal/queue"
	"github.com/dbaltas/mastori/internal/registry"
)

type harness struct {
	t      *testing.T
	mr     *miniredis.Miniredis
	client *redis.Client
	reg    *registry.Registry
	q      *queue.RedisQueue
	m      *Metrics
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	q := queue.NewRedisQueue(mr.Addr(), "jobs", "jobs:chunks:", "jobs:abandon:", 16)
	t.Cleanup(func() { _ = q.Close() })
	return &harness{
		t: t, mr: mr, client: client, q: q, m: NewMetrics(),
		reg: registry.New(client, "", time.Minute),
	}
}

func (h *harness) worker(id string, models ...string) {
	h.t.Helper()
	if err := h.reg.Heartbeat(context.Background(), registry.Worker{ID: id, Models: models}); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) enqueue(id, model string) {
	h.t.Helper()
	err := h.q.Enqueue(context.Background(), queue.Job{ID: id, Model: model, Prompt: "p " + id, CreatedAt: time.Now().UTC()})
	if err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) start(policy Policy, cfg Config) *Scheduler {
	h.t.Helper()
	cfg.ReadBlock = 20 * time.Millisecond
	cfg.NoWorkerBackoff = 10 * time.Millisecond
	cfg.WorkerRefresh = time.Millisecond
	cfg.StatsInterval = 10 * time.Millisecond
	cfg.ReclaimInterval = 10 * time.Millisecond
	s := New(h.client, h.reg, policy, h.m, slog.New(slog.DiscardHandler), cfg)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Run(ctx) }()
	h.t.Cleanup(func() { cancel(); <-done })
	return s
}

func (h *harness) streamLen(key string) int64 {
	n, _ := h.client.XLen(context.Background(), key).Result()
	return n
}

func (h *harness) jobsOn(id string) []string {
	msgs, _ := h.client.XRange(context.Background(), "jobs:worker:"+id, "-", "+").Result()
	var ids []string
	for _, m := range msgs {
		ids = append(ids, m.Values["job_id"].(string))
	}
	return ids
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestDispatchRoundRobin(t *testing.T) {
	h := newHarness(t)
	h.worker("w1")
	h.worker("w2")
	for _, id := range []string{"j1", "j2", "j3", "j4"} {
		h.enqueue(id, "m")
	}

	h.start(&RoundRobin{}, Config{})

	eventually(t, "all jobs dispatched", func() bool {
		return h.streamLen("jobs:worker:w1")+h.streamLen("jobs:worker:w2") == 4
	})
	if got := h.streamLen("jobs:worker:w1"); got != 2 {
		t.Errorf("w1 has %d jobs, want 2", got)
	}
	if got := h.jobsOn("w1"); got[0] != "j1" || got[1] != "j3" {
		t.Errorf("w1 jobs = %v, want [j1 j3]", got)
	}
}

func TestDispatchRemovesFromJobsStream(t *testing.T) {
	h := newHarness(t)
	h.worker("w1")
	h.enqueue("j1", "m")

	h.start(&RoundRobin{}, Config{})

	eventually(t, "job dispatched", func() bool { return h.streamLen("jobs:worker:w1") == 1 })
	eventually(t, "jobs stream drained", func() bool { return h.streamLen("jobs") == 0 })

	pending, err := h.client.XPending(context.Background(), "jobs", "mastori-scheduler").Result()
	if err != nil {
		t.Fatal(err)
	}
	if pending.Count != 0 {
		t.Errorf("pending = %d, want 0 (dispatch must ack)", pending.Count)
	}
}

func TestDispatchPreservesJobFields(t *testing.T) {
	h := newHarness(t)
	h.worker("w1")
	created := time.Date(2026, 5, 6, 7, 8, 9, 10, time.UTC)
	err := h.q.Enqueue(context.Background(), queue.Job{ID: "j1", TraceID: "tr", Model: "m", Prompt: "hello", CreatedAt: created})
	if err != nil {
		t.Fatal(err)
	}

	h.start(&RoundRobin{}, Config{})
	eventually(t, "dispatched", func() bool { return h.streamLen("jobs:worker:w1") == 1 })

	msgs, _ := h.client.XRange(context.Background(), "jobs:worker:w1", "-", "+").Result()
	job, ok := queue.JobFromValues(msgs[0].Values)
	if !ok || job.ID != "j1" || job.TraceID != "tr" || job.Model != "m" || job.Prompt != "hello" || !job.CreatedAt.Equal(created) {
		t.Errorf("dispatched job = %+v ok=%v", job, ok)
	}
}

func TestLeastLoadedPrefersIdleWorker(t *testing.T) {
	h := newHarness(t)
	h.worker("w1")
	h.worker("w2")
	// w1 already has 3 unfinished jobs.
	for i := range 3 {
		h.client.XAdd(context.Background(), &redis.XAddArgs{Stream: "jobs:worker:w1", Values: queue.JobValues(queue.Job{ID: string(rune('a' + i)), Prompt: "p"})})
	}
	for _, id := range []string{"j1", "j2"} {
		h.enqueue(id, "m")
	}

	h.start(&LeastLoaded{}, Config{})

	eventually(t, "both jobs on w2", func() bool { return h.streamLen("jobs:worker:w2") == 2 })
	if got := h.streamLen("jobs:worker:w1"); got != 3 {
		t.Errorf("w1 length = %d, want 3 (untouched)", got)
	}
}

func TestDispatchRespectsModel(t *testing.T) {
	h := newHarness(t)
	h.worker("w1", "llama")
	h.worker("w2", "mistral")
	h.enqueue("j1", "mistral")
	h.enqueue("j2", "mistral")

	h.start(&RoundRobin{}, Config{})

	eventually(t, "jobs on w2", func() bool { return h.streamLen("jobs:worker:w2") == 2 })
	if h.streamLen("jobs:worker:w1") != 0 {
		t.Error("job routed to worker that does not serve the model")
	}
}

func TestWaitsForWorkerThenDispatches(t *testing.T) {
	h := newHarness(t)
	h.enqueue("j1", "m")

	h.start(&RoundRobin{}, Config{})

	eventually(t, "no_worker error recorded", func() bool {
		return testutil.ToFloat64(h.m.DispatchErrors.WithLabelValues("no_worker")) > 0
	})
	if h.streamLen("jobs") != 1 {
		t.Fatal("job must stay queued while there is no worker")
	}

	h.worker("w1")
	eventually(t, "job dispatched after worker appears", func() bool { return h.streamLen("jobs:worker:w1") == 1 })
}

func TestStopsRoutingToExpiredWorker(t *testing.T) {
	h := newHarness(t)
	h.reg = registry.New(h.client, "", time.Second)
	h.worker("dead")
	h.worker("alive")
	h.mr.FastForward(500 * time.Millisecond)
	h.worker("alive") // refresh
	h.mr.FastForward(700 * time.Millisecond)
	// "dead" is now past its TTL, "alive" is not.

	for _, id := range []string{"j1", "j2", "j3"} {
		h.enqueue(id, "m")
	}
	h.start(&RoundRobin{}, Config{})

	eventually(t, "all jobs on alive", func() bool { return h.streamLen("jobs:worker:alive") == 3 })
	if h.streamLen("jobs:worker:dead") != 0 {
		t.Error("job routed to expired worker")
	}
}

func TestDropsExpiredJobs(t *testing.T) {
	h := newHarness(t)
	h.worker("w1")
	old := time.Now().UTC().Add(-time.Minute)
	if err := h.q.Enqueue(context.Background(), queue.Job{ID: "old", Prompt: "p", CreatedAt: old}); err != nil {
		t.Fatal(err)
	}
	h.enqueue("fresh", "m")

	h.start(&RoundRobin{}, Config{JobTTL: 10 * time.Second})

	eventually(t, "fresh job dispatched", func() bool { return h.streamLen("jobs:worker:w1") == 1 })
	if got := h.jobsOn("w1"); got[0] != "fresh" {
		t.Errorf("dispatched %v, want only fresh", got)
	}
	if got := testutil.ToFloat64(h.m.JobsDropped.WithLabelValues("expired")); got != 1 {
		t.Errorf("expired drops = %v, want 1", got)
	}
}

func TestDropsMalformedEntries(t *testing.T) {
	h := newHarness(t)
	h.worker("w1")
	h.client.XAdd(context.Background(), &redis.XAddArgs{Stream: "jobs", Values: map[string]any{"junk": "x"}})
	h.enqueue("j1", "m")

	h.start(&RoundRobin{}, Config{})

	eventually(t, "valid job dispatched", func() bool { return h.streamLen("jobs:worker:w1") == 1 })
	if got := testutil.ToFloat64(h.m.JobsDropped.WithLabelValues("malformed")); got != 1 {
		t.Errorf("malformed drops = %v, want 1", got)
	}
}

func TestMetricsRecorded(t *testing.T) {
	h := newHarness(t)
	h.worker("w1")
	h.enqueue("j1", "m")
	h.enqueue("j2", "m")

	h.start(&RoundRobin{}, Config{})

	eventually(t, "dispatched", func() bool { return h.streamLen("jobs:worker:w1") == 2 })
	eventually(t, "worker gauges refreshed", func() bool {
		return testutil.ToFloat64(h.m.WorkersHealthy) == 1 &&
			testutil.ToFloat64(h.m.WorkerQueueDepth.WithLabelValues("w1")) == 2 &&
			testutil.ToFloat64(h.m.QueueDepth) == 0
	})
	if got := testutil.ToFloat64(h.m.Dispatched.WithLabelValues("w1")); got != 2 {
		t.Errorf("dispatched_total{w1} = %v, want 2", got)
	}
	if got := testutil.CollectAndCount(h.m.SchedulingSeconds); got == 0 {
		t.Error("scheduling_seconds histogram not collected")
	}
}

func TestRecreatesGroupAfterRedisFlush(t *testing.T) {
	h := newHarness(t)
	h.worker("w1")
	h.enqueue("j1", "m")

	h.start(&RoundRobin{}, Config{})
	eventually(t, "first job dispatched", func() bool { return h.streamLen("jobs:worker:w1") == 1 })

	// Simulate a Redis FLUSHDB: stream and consumer group are gone while
	// the scheduler keeps running.
	h.mr.FlushAll()
	h.worker("w1")
	h.enqueue("j2", "m")

	eventually(t, "group recreated and job dispatched after flush", func() bool {
		return h.streamLen("jobs:worker:w1") == 1
	})
	if got := h.jobsOn("w1"); len(got) != 1 || got[0] != "j2" {
		t.Errorf("dispatched after flush = %v, want [j2]", got)
	}
	if got := testutil.ToFloat64(h.m.DispatchErrors.WithLabelValues("nogroup")); got < 1 {
		t.Errorf("nogroup dispatch errors = %v, want >= 1", got)
	}
}

func TestRecreatesGroupAfterStreamDeleted(t *testing.T) {
	h := newHarness(t)
	h.worker("w1")
	h.enqueue("j1", "m")

	h.start(&RoundRobin{}, Config{})
	eventually(t, "first job dispatched", func() bool { return h.streamLen("jobs:worker:w1") == 1 })

	h.client.Del(context.Background(), "jobs")
	h.worker("w1")
	h.enqueue("j2", "m")

	eventually(t, "group recreated and job dispatched", func() bool { return h.streamLen("jobs:worker:w1") == 2 })
	if got := h.jobsOn("w1"); len(got) != 2 || got[0] != "j1" || got[1] != "j2" {
		t.Errorf("dispatched = %v, want [j1 j2]", got)
	}
}

func TestStartupWithExistingGroupTolerated(t *testing.T) {
	h := newHarness(t)
	err := h.client.XGroupCreateMkStream(context.Background(), "jobs", "mastori-scheduler", "0").Err()
	if err != nil {
		t.Fatal(err)
	}
	h.worker("w1")
	h.enqueue("j1", "m")

	h.start(&RoundRobin{}, Config{})

	eventually(t, "dispatched despite BUSYGROUP", func() bool { return h.streamLen("jobs:worker:w1") == 1 })
}

func TestResumesPendingEntriesNotLost(t *testing.T) {
	// A second scheduler instance in the same group must not lose or
	// duplicate jobs: every job lands on exactly one worker stream.
	h := newHarness(t)
	h.worker("w1")
	h.worker("w2")
	const n = 20
	for i := range n {
		h.enqueue("j"+string(rune('A'+i)), "m")
	}

	h.start(&RoundRobin{}, Config{ConsumerID: "s1"})
	h.start(&RoundRobin{}, Config{ConsumerID: "s2"})

	eventually(t, "all dispatched", func() bool {
		return h.streamLen("jobs:worker:w1")+h.streamLen("jobs:worker:w2") == n
	})
	seen := map[string]bool{}
	for _, id := range append(h.jobsOn("w1"), h.jobsOn("w2")...) {
		if seen[id] {
			t.Errorf("job %s dispatched twice", id)
		}
		seen[id] = true
	}
}

func TestWorkerQueueLimitHoldsJobsBack(t *testing.T) {
	h := newHarness(t)
	h.worker("w1")
	// w1 is already at the cap of 2 unfinished jobs.
	for _, id := range []string{"pre1", "pre2"} {
		h.client.XAdd(context.Background(), &redis.XAddArgs{
			Stream: "jobs:worker:w1",
			Values: queue.JobValues(queue.Job{ID: id, Model: "m", Prompt: "p"}),
		})
	}
	h.enqueue("j1", "m")
	h.enqueue("j2", "m")

	h.start(&RoundRobin{}, Config{WorkerQueueLimit: 2})

	// The scheduler keeps trying and rejecting: the jobs stay queued in the
	// jobs stream instead of being pushed to the worker.
	eventually(t, "workers_full error recorded", func() bool {
		return testutil.ToFloat64(h.m.DispatchErrors.WithLabelValues("workers_full")) > 0
	})
	if got := h.streamLen("jobs:worker:w1"); got != 2 {
		t.Errorf("full worker stream length = %d, want 2 (untouched)", got)
	}
	if got := h.streamLen("jobs"); got != 2 {
		t.Errorf("jobs stream length = %d, want 2 (backpressure)", got)
	}

	// A worker finishing a job (entry deleted) frees an admission slot.
	first := h.client.XRange(context.Background(), "jobs:worker:w1", "-", "+").Val()[0].ID
	h.client.XDel(context.Background(), "jobs:worker:w1", first)
	eventually(t, "j1 dispatched into the freed slot", func() bool {
		return h.streamLen("jobs:worker:w1") == 2 && h.streamLen("jobs") == 1
	})
	if got := h.jobsOn("w1"); got[len(got)-1] != "j1" {
		t.Errorf("w1 jobs = %v, want j1 last", got)
	}

	// The freed slot is taken: w1 is at the cap again, j2 waits.
	second := h.client.XRange(context.Background(), "jobs:worker:w1", "-", "+").Val()[0].ID
	h.client.XDel(context.Background(), "jobs:worker:w1", second)
	eventually(t, "j2 dispatched after the next slot frees", func() bool {
		return h.streamLen("jobs:worker:w1") == 2 && h.streamLen("jobs") == 0
	})
}

func TestWorkerQueueLimitSpreadsAcrossWorkers(t *testing.T) {
	h := newHarness(t)
	h.worker("w1")
	h.worker("w2")
	// w1 is at the cap of 1, so both jobs must go to w2 — and the second one
	// must stop there too instead of pushing w2 past the cap.
	h.client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: "jobs:worker:w1",
		Values: queue.JobValues(queue.Job{ID: "pre1", Model: "m", Prompt: "p"}),
	})
	h.enqueue("j1", "m")
	h.enqueue("j2", "m")

	h.start(&RoundRobin{}, Config{WorkerQueueLimit: 1})

	eventually(t, "j1 on w2", func() bool { return h.streamLen("jobs:worker:w2") == 1 })
	if got := h.jobsOn("w2"); got[0] != "j1" {
		t.Errorf("w2 jobs = %v, want [j1]", got)
	}
	if h.streamLen("jobs:worker:w1") != 1 {
		t.Error("job routed to a worker at the queue limit")
	}
	if got := h.streamLen("jobs"); got != 1 {
		t.Errorf("jobs stream length = %d, want 1 (j2 held back)", got)
	}
}

func TestReclaimsStrandedJobsFromDeadWorker(t *testing.T) {
	h := newHarness(t)
	h.worker("w1")
	h.enqueue("j1", "m")
	h.enqueue("j2", "m")

	h.start(&RoundRobin{}, Config{})
	eventually(t, "jobs dispatched to w1", func() bool { return h.streamLen("jobs:worker:w1") == 2 })

	// w1 crashes: heartbeat key gone, but its stream keeps the unfinished
	// entries. w2 comes up and must inherit the stranded work.
	if err := h.client.Del(context.Background(), "workers:w1").Err(); err != nil {
		t.Fatal(err)
	}
	h.worker("w2")

	eventually(t, "stranded jobs re-dispatched to w2", func() bool { return h.streamLen("jobs:worker:w2") == 2 })
	if got := h.jobsOn("w2"); got[0] != "j1" || got[1] != "j2" {
		t.Errorf("re-dispatched = %v, want [j1 j2]", got)
	}
	eventually(t, "dead worker stream deleted", func() bool {
		n, _ := h.client.Exists(context.Background(), "jobs:worker:w1").Result()
		return n == 0
	})

	if got := testutil.ToFloat64(h.m.Reclaims); got != 1 {
		t.Errorf("reclaims_total = %v, want 1", got)
	}
	val, err := h.client.Get(context.Background(), "run:interrupted").Result()
	if err != nil {
		t.Fatalf("interruption counter not incremented: %v", err)
	}
	if val != "1" {
		t.Errorf("interruption counter = %q, want 1", val)
	}
	// The counter is monotonic history, not a sticky flag: it must never
	// expire (03-scheduler-core #3).
	if ttl := h.mr.TTL("run:interrupted"); ttl != 0 {
		t.Errorf("interruption counter TTL = %v, want 0 (persistent)", ttl)
	}
}

func TestReclaimNeverTouchesLiveWorkerStream(t *testing.T) {
	h := newHarness(t)
	h.worker("w1")
	// A live worker's stream holds queued/running work: it must never be
	// reclaimed, even though entries exist.
	h.client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: "jobs:worker:w1",
		Values: queue.JobValues(queue.Job{ID: "j1", Prompt: "p"}),
	})

	h.start(&RoundRobin{}, Config{})
	time.Sleep(100 * time.Millisecond)

	if got := h.streamLen("jobs:worker:w1"); got != 1 {
		t.Errorf("live worker stream length = %d, want 1 (untouched)", got)
	}
	if got := testutil.ToFloat64(h.m.Reclaims); got != 0 {
		t.Errorf("reclaims_total = %v, want 0", got)
	}
	if _, err := h.client.Get(context.Background(), "run:interrupted").Result(); err == nil {
		t.Error("interruption flag must not be set without a reclaim")
	}
}

func TestReclaimRetainsJobsWhenNoLiveWorker(t *testing.T) {
	h := newHarness(t)
	for _, id := range []string{"j1", "j2"} {
		h.client.XAdd(context.Background(), &redis.XAddArgs{
			Stream: "jobs:worker:dead",
			Values: queue.JobValues(queue.Job{ID: id, Model: "m", Prompt: "p " + id}),
		})
	}

	h.start(&RoundRobin{}, Config{})
	time.Sleep(100 * time.Millisecond)

	// No live worker can take the jobs: keep them stranded for the next
	// pass instead of dropping them.
	if got := h.streamLen("jobs:worker:dead"); got != 2 {
		t.Fatalf("stranded jobs = %d, want 2 retained", got)
	}
	if got := testutil.ToFloat64(h.m.Reclaims); got != 0 {
		t.Errorf("reclaims_total = %v, want 0", got)
	}

	h.worker("w1")
	eventually(t, "stranded jobs re-dispatched once a worker appears", func() bool {
		return h.streamLen("jobs:worker:w1") == 2
	})
	n, _ := h.client.Exists(context.Background(), "jobs:worker:dead").Result()
	if n != 0 {
		t.Error("dead worker stream not deleted after reclaim")
	}
	if got := testutil.ToFloat64(h.m.Reclaims); got != 1 {
		t.Errorf("reclaims_total = %v, want 1", got)
	}
}

func TestReclaimDropsMalformedEntries(t *testing.T) {
	h := newHarness(t)
	h.worker("w1")
	h.client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: "jobs:worker:dead", Values: map[string]any{"junk": "x"},
	})
	h.client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: "jobs:worker:dead",
		Values: queue.JobValues(queue.Job{ID: "j1", Model: "m", Prompt: "p"}),
	})

	h.start(&RoundRobin{}, Config{})

	eventually(t, "valid entry re-dispatched", func() bool { return h.streamLen("jobs:worker:w1") == 1 })
	if got := h.jobsOn("w1"); len(got) != 1 || got[0] != "j1" {
		t.Errorf("dispatched = %v, want [j1]", got)
	}
	if got := testutil.ToFloat64(h.m.JobsDropped.WithLabelValues("malformed")); got != 1 {
		t.Errorf("malformed drops = %v, want 1", got)
	}
	eventually(t, "dead stream deleted after reclaim", func() bool {
		n, _ := h.client.Exists(context.Background(), "jobs:worker:dead").Result()
		return n == 0
	})
	if got := testutil.ToFloat64(h.m.Reclaims); got != 1 {
		t.Errorf("reclaims_total = %v, want 1", got)
	}
}
