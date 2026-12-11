package sluice_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"testing"

	"github.com/orivstelq/token-sluice"
)

func config() sluice.Config {
	return sluice.Config{PageTokens: 2, Pages: 4, StepTokens: 4, PrefillChunk: 2,
		MaxActive: 2, QueueCapacity: 6, AgingInterval: 1, TickLimit: 100, EventLimit: 4096}
}

func execute(t testing.TB, c sluice.Config, policy sluice.Policy, jobs []sluice.Request) sluice.Report {
	t.Helper()
	report, err := sluice.Run(context.Background(), sluice.Workload{Version: 1, Config: c, Requests: jobs}, policy)
	if err != nil {
		t.Fatal(err)
	}
	return report
}

func TestPreemptionKeepsDeliveredTokensAndRecomputesOnlyPrefix(t *testing.T) {
	jobs := []sluice.Request{
		{ID: "long", Prompt: 4, Decode: 4},
		{ID: "urgent", Priority: 7, Arrival: 2, Prompt: 4, Decode: 4},
	}
	run := execute(t, config(), sluice.Aging, jobs)
	verifyTrace(t, run, jobs)
	if run.Summary.Finished != 2 || run.Summary.Preemptions == 0 || run.Summary.RecomputeTokens == 0 {
		t.Fatalf("did not exercise resumption: %+v", run.Summary)
	}
	long := run.Requests[0]
	if long.Produced != 4 || long.Preemptions == 0 || len(long.Pages) != 0 {
		t.Fatalf("bad terminal state: %+v", long)
	}
	before, after := false, false
	for _, ev := range run.Events {
		if ev.Request == "long" && ev.Action == "decode" {
			before = before || ev.Tick <= 2
			after = after || ev.Tick > 3
		}
	}
	if !before || !after {
		t.Fatal("expected delivery on either side of the eviction")
	}
}

func TestQueueBackpressureCancellationAndAdmissionLimit(t *testing.T) {
	cfg := config()
	cfg.MaxActive, cfg.QueueCapacity = 1, 0
	cancel := 2
	jobs := []sluice.Request{
		{ID: "owner", Prompt: 4, Decode: 4, Cancel: &cancel},
		{ID: "full", Prompt: 1, Decode: 1},
		{ID: "too-big", Prompt: 8, Decode: 1},
		{ID: "next", Arrival: 2, Prompt: 1, Decode: 1},
	}
	report := execute(t, cfg, sluice.FIFO, jobs)
	verifyTrace(t, report, jobs)
	want := []string{"canceled_at_tick", "queue_full", "context_exceeds_pool", "decode_goal_met"}
	for i, reason := range want {
		if report.Requests[i].Reason != reason {
			t.Fatalf("%s: want %s, got %+v", jobs[i].ID, reason, report.Requests[i])
		}
	}
	if report.Summary.PeakQueue != 0 || report.TickLimitReached {
		t.Fatalf("incorrect end report: %+v", report.Summary)
	}
}

func TestAgingFirstTokenUnderRenewedUrgentLoad(t *testing.T) {
	cfg := config()
	cfg.MaxActive, cfg.TickLimit = 1, 12
	jobs := []sluice.Request{{ID: "early", Decode: 1}}
	for tick := 0; tick < cfg.TickLimit; tick++ {
		jobs = append(jobs, sluice.Request{ID: fmt.Sprintf("urgent-%02d", tick), Priority: 7, Arrival: tick, Decode: 1})
	}
	aged := execute(t, cfg, sluice.Aging, jobs)
	early := aged.Requests[0]
	if early.FirstToken == nil || *early.FirstToken != 8 {
		t.Fatalf("aging did not schedule the old request at the expected tick: %+v", early)
	}
	cfg.AgingInterval = 8192
	limited := execute(t, cfg, sluice.Aging, jobs)
	if limited.Requests[0].FirstToken != nil || !limited.TickLimitReached {
		t.Fatalf("expected the short observation window to miss the old request: %+v", limited.Requests[0])
	}
	fifo := execute(t, cfg, sluice.FIFO, jobs)
	if first := fifo.Requests[0].FirstToken; first == nil || *first != 1 {
		t.Fatalf("FIFO did not preserve initial ordering: %+v", fifo.Requests[0])
	}
}

func TestPolicyRanksSimultaneousArrivalsBeforeBackpressure(t *testing.T) {
	cfg := config()
	cfg.MaxActive, cfg.QueueCapacity = 1, 0
	jobs := []sluice.Request{
		{ID: "first", Decode: 1},
		{ID: "urgent", Priority: 7, Decode: 1},
	}
	fifo := execute(t, cfg, sluice.FIFO, jobs)
	aging := execute(t, cfg, sluice.Aging, jobs)
	if fifo.Requests[0].Phase != sluice.Finished || fifo.Requests[1].Reason != "queue_full" ||
		aging.Requests[0].Reason != "queue_full" || aging.Requests[1].Phase != sluice.Finished {
		t.Fatal("simultaneous arrival order did not follow the selected policy")
	}
}

func TestAgingDoesNotOscillateBetweenStaggeredArrivals(t *testing.T) {
	cfg := config()
	cfg.AgingInterval, cfg.Pages, cfg.PageTokens = 2, 3, 1
	cfg.StepTokens, cfg.PrefillChunk, cfg.MaxActive, cfg.QueueCapacity = 2, 2, 1, 1
	jobs := []sluice.Request{
		{ID: "first", Prompt: 2, Decode: 1},
		{ID: "second", Arrival: 1, Priority: 1, Prompt: 2, Decode: 1},
	}
	run := execute(t, cfg, sluice.Aging, jobs)
	verifyTrace(t, run, jobs)
	if run.Summary.Finished != 2 || run.Summary.Preemptions != 1 || run.Summary.ElapsedTicks != 5 {
		t.Fatalf("staggered arrivals failed to drain: %+v", run.Summary)
	}
}

func TestDeterministicResourceTraceAgainstIndependentLedger(t *testing.T) {
	random := rand.New(rand.NewSource(82042))
	for trial := 0; trial < 120; trial++ {
		cfg := config()
		cfg.PageTokens = 1 + random.Intn(8)
		cfg.Pages = 1 + random.Intn(8)
		cfg.MaxActive = 1 + random.Intn(6)
		cfg.QueueCapacity = random.Intn(7)
		cfg.EventLimit = 20_000
		var jobs []sluice.Request
		for i := 0; i < 12; i++ {
			spec := sluice.Request{ID: fmt.Sprint(i), Arrival: random.Intn(18), Priority: random.Intn(8),
				Prompt: random.Intn(12), Decode: 1 + random.Intn(8)}
			if random.Intn(3) == 0 {
				tick := spec.Arrival + random.Intn(16)
				spec.Cancel = &tick
			}
			jobs = append(jobs, spec)
		}
		for _, policy := range []sluice.Policy{sluice.FIFO, sluice.Aging} {
			report := execute(t, cfg, policy, jobs)
			verifyTrace(t, report, jobs)
			if trial%12 == 0 && !reflect.DeepEqual(report, execute(t, cfg, policy, jobs)) {
				t.Fatalf("trial %d: nondeterministic replay", trial)
			}
		}
	}
}

func verifyTrace(t *testing.T, report sluice.Report, jobs []sluice.Request) {
	t.Helper()
	type record struct {
		spec                              sluice.Request
		produced, cached, pages, memoHigh int
		resident, ended                   bool
	}
	records := make(map[string]*record)
	work, used, active, peak := make(map[int]int), 0, 0, 0
	for _, job := range jobs {
		records[job.ID] = &record{spec: job}
	}
	if report.EventsDropped != 0 {
		t.Fatal("oracle needs an untruncated event log")
	}
	for _, e := range report.Events {
		item := records[e.Request]
		if item == nil || item.ended || e.Tick < item.spec.Arrival {
			t.Fatalf("unexpected timeline event: %+v", e)
		}
		switch e.Action {
		case "admit", "resume":
			if item.resident {
				t.Fatalf("duplicate admission: %+v", e)
			}
			item.resident = true
			active++
		case "prefill", "recompute", "decode":
			if !item.resident || e.Tokens < 1 {
				t.Fatalf("work without a resident job: %+v", e)
			}
			prefix := item.spec.Prompt + item.produced
			if e.Action == "decode" {
				if e.Tokens != 1 || item.cached != prefix || item.produced >= item.spec.Decode {
					t.Fatalf("illegal decode: %+v after %+v", e, item)
				}
				item.produced++
			} else if item.cached+e.Tokens > prefix || e.Tokens > report.Config.PrefillChunk ||
				e.Action == "recompute" && item.cached+e.Tokens > item.memoHigh ||
				e.Action == "prefill" && item.cached < item.memoHigh {
				t.Fatalf("illegal context work: %+v after %+v", e, item)
			}
			item.cached += e.Tokens
			item.memoHigh = max(item.memoHigh, item.cached)
			item.pages += e.PagesAdded
			if item.cached > item.pages*report.Config.PageTokens ||
				item.cached <= (item.pages-1)*report.Config.PageTokens {
				t.Fatalf("cache page count disagrees with token residency: %+v", e)
			}
			work[e.Tick] += e.Tokens
		case "preempt", "finished", "canceled", "rejected":
			if item.pages != e.PagesFreed {
				t.Fatalf("incorrect page return: %+v", e)
			}
			item.pages, item.cached = 0, 0
			if item.resident {
				active--
			}
			item.resident = false
			item.ended = e.Action != "preempt"
			if e.Action == "finished" && item.produced != item.spec.Decode {
				t.Fatalf("early completion: %+v", e)
			}
		}
		used += e.PagesAdded - e.PagesFreed
		peak = max(peak, used)
		if used != e.PagesUsed || used < 0 || used > report.Config.Pages ||
			active < 0 || active > report.Config.MaxActive || work[e.Tick] > report.Config.StepTokens {
			t.Fatalf("resource invariant broken for event %+v", e)
		}
	}
	if peak != report.Summary.PeakPages {
		t.Fatal("reported peak did not match event-ledger peak")
	}
	seen := make(map[int]bool)
	for _, job := range report.Requests {
		it := records[job.ID]
		if it.produced != job.Produced || it.cached != job.Cached || it.pages != len(job.Pages) {
			t.Fatalf("final state contradicts independent ledger: %+v", job)
		}
		for _, page := range job.Pages {
			if page < 0 || page >= report.Config.Pages || seen[page] {
				t.Fatalf("invalid or duplicate physical page %d", page)
			}
			seen[page] = true
		}
	}
}

func TestReaderAndTraceLimit(t *testing.T) {
	cfg := config()
	cfg.EventLimit = 2
	work := sluice.Workload{Version: 1, Config: cfg, Requests: []sluice.Request{{ID: "example", Decode: 2}}}
	data, err := json.Marshal(work)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sluice.ReadWorkload(strings.NewReader(string(data))); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{string(data) + " {}", strings.Replace(string(data), "\"example\"", "\"bad id\"", 1)} {
		if _, err := sluice.ReadWorkload(strings.NewReader(bad)); err == nil {
			t.Fatalf("invalid input accepted: %s", bad)
		}
	}
	report := execute(t, cfg, sluice.FIFO, work.Requests)
	if len(report.Events) != 2 || report.EventsDropped == 0 || report.Summary.Finished != 1 {
		t.Fatalf("trace bound altered scheduling: %+v", report)
	}
}

func BenchmarkReplay(b *testing.B) {
	cfg := config()
	cfg.Pages, cfg.MaxActive, cfg.QueueCapacity = 32, 8, 64
	cfg.EventLimit, cfg.TickLimit = 4096, 200
	jobs := make([]sluice.Request, 64)
	for i := range jobs {
		jobs[i] = sluice.Request{ID: fmt.Sprintf("request-%02d", i), Arrival: i / 4,
			Priority: i % 8, Prompt: 6 + i%12, Decode: 2 + i%6}
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		report := execute(b, cfg, sluice.Aging, jobs)
		if report.Summary.Finished == 0 || report.Summary.PeakPages > cfg.Pages {
			b.Fatalf("invalid result: %+v", report.Summary)
		}
	}
}
