package sluice

import (
	"context"
	"errors"
	"sort"
)

type Phase string

const (
	Future    Phase = "future"
	Waiting   Phase = "waiting"
	Resident  Phase = "resident"
	Suspended Phase = "suspended"
	Finished  Phase = "finished"
	Canceled  Phase = "canceled"
	Rejected  Phase = "rejected"
)

type Event struct {
	Tick       int    `json:"tick"`
	Request    string `json:"request"`
	Action     string `json:"action"`
	Reason     string `json:"reason,omitempty"`
	Tokens     int    `json:"tokens,omitempty"`
	PagesAdded int    `json:"pages_added,omitempty"`
	PagesFreed int    `json:"pages_freed,omitempty"`
	PagesUsed  int    `json:"pages_used"`
}

type RequestResult struct {
	ID          string `json:"id"`
	Phase       Phase  `json:"phase"`
	Priority    int    `json:"priority"`
	Arrival     int    `json:"arrival"`
	Admitted    *int   `json:"admitted,omitempty"`
	FirstToken  *int   `json:"first_token,omitempty"`
	End         *int   `json:"end,omitempty"`
	Produced    int    `json:"produced"`
	Requested   int    `json:"requested"`
	Cached      int    `json:"cached"`
	Pages       []int  `json:"pages,omitempty"`
	Preemptions int    `json:"preemptions"`
	Reason      string `json:"reason,omitempty"`
}

type Distribution struct {
	Samples int `json:"samples"`
	Min     int `json:"min"`
	P50     int `json:"p50"`
	P95     int `json:"p95"`
	Max     int `json:"max"`
}

type Summary struct {
	ElapsedTicks    int           `json:"elapsed_ticks"`
	Finished        int           `json:"finished"`
	Canceled        int           `json:"canceled"`
	Rejected        int           `json:"rejected"`
	Unfinished      int           `json:"unfinished"`
	PeakPages       int           `json:"peak_pages"`
	PeakActive      int           `json:"peak_active"`
	PeakQueue       int           `json:"peak_queue"`
	PeakStepWork    int           `json:"peak_step_work"`
	PrefillTokens   int           `json:"prefill_tokens"`
	DecodeTokens    int           `json:"decode_tokens"`
	RecomputeTokens int           `json:"recompute_tokens"`
	Preemptions     int           `json:"preemptions"`
	FirstTokenTicks *Distribution `json:"first_token_ticks,omitempty"`
	CompletionTicks *Distribution `json:"completion_ticks,omitempty"`
	MaxAdmittedWait int           `json:"max_admitted_wait"`
}

type Report struct {
	Version          int             `json:"version"`
	Policy           Policy          `json:"policy"`
	Config           Config          `json:"config"`
	TickLimitReached bool            `json:"tick_limit_reached"`
	EventsDropped    int             `json:"events_dropped"`
	Summary          Summary         `json:"summary"`
	Requests         []RequestResult `json:"requests"`
	Events           []Event         `json:"events"`
}

type requestState struct {
	spec       Request
	result     RequestResult
	highCached int
}

type replay struct {
	report    Report
	pool      pagePool
	states    []requestState
	waiting   int
	active    int
	remaining int
	tick      int
	budget    int
}

func Run(ctx context.Context, input Workload, policy Policy) (Report, error) {
	if err := input.Validate(); err != nil {
		return Report{}, err
	}
	if policy != FIFO && policy != Aging {
		return Report{}, errors.New("policy must be fifo or aging")
	}
	run := replay{
		report:    Report{Version: 1, Policy: policy, Config: input.Config},
		pool:      newPool(input.Config.Pages),
		states:    make([]requestState, len(input.Requests)),
		remaining: len(input.Requests),
	}
	for i, spec := range input.Requests {
		run.states[i] = requestState{
			spec: spec,
			result: RequestResult{
				ID: spec.ID, Phase: Future, Priority: spec.Priority,
				Arrival: spec.Arrival, Requested: spec.Decode,
			},
		}
	}
	for run.tick < input.Config.TickLimit && run.remaining > 0 {
		if err := ctx.Err(); err != nil {
			return Report{}, err
		}
		run.step()
		run.tick++
	}
	return run.finish(), nil
}

func (r *replay) log(index int, action, reason string, tokens, added, freed int) {
	events := &r.report.Events
	if len(*events) >= r.report.Config.EventLimit {
		r.report.EventsDropped++
		return
	}
	*events = append(*events, Event{
		Tick: r.tick, Request: r.states[index].spec.ID, Action: action, Reason: reason,
		Tokens: tokens, PagesAdded: added, PagesFreed: freed, PagesUsed: r.pool.used,
	})
}

func (r *replay) step() {
	cfg := r.report.Config
	r.budget = cfg.StepTokens
	for i := range r.states {
		state := &r.states[i]
		if state.spec.Cancel != nil && *state.spec.Cancel == r.tick && !terminal(state.result.Phase) {
			r.end(i, Canceled, "canceled_at_tick", r.tick)
		}
	}
	var arrivals []int
	for i := range r.states {
		if r.states[i].spec.Arrival == r.tick && r.states[i].result.Phase == Future {
			arrivals = append(arrivals, i)
		}
	}
	sort.Slice(arrivals, func(i, j int) bool { return r.before(arrivals[i], arrivals[j]) })
	for _, i := range arrivals {
		state := &r.states[i]
		switch {
		case pageCount(state.spec.Prompt+state.spec.Decode, cfg.PageTokens) > cfg.Pages:
			r.end(i, Rejected, "context_exceeds_pool", r.tick)
		case r.waiting >= cfg.QueueCapacity+cfg.MaxActive-r.active:
			r.end(i, Rejected, "queue_full", r.tick)
		default:
			state.result.Phase = Waiting
			r.waiting++
			r.log(i, "arrival", "accepted", 0, 0, 0)
		}
	}
	anchor := r.best(false)
	if anchor == -1 {
		return
	}
	if r.states[anchor].result.Phase != Resident {
		if r.active == cfg.MaxActive {
			r.preempt(r.victim(-1, false), "higher_rank_needs_slot")
		}
		r.admit(anchor)
	}
	for r.active < cfg.MaxActive {
		next := r.best(true)
		if next == -1 {
			break
		}
		r.admit(next)
	}
	r.report.Summary.PeakQueue = max(r.report.Summary.PeakQueue, r.waiting)
	r.work(anchor, true)
	others := make([]int, 0, r.active)
	for i := range r.states {
		if i != anchor && r.states[i].result.Phase == Resident {
			others = append(others, i)
		}
	}
	sort.Slice(others, func(i, j int) bool {
		left, right := others[i], others[j]
		ld, rd := readyDecode(&r.states[left]), readyDecode(&r.states[right])
		if ld != rd {
			return ld
		}
		return r.before(left, right)
	})
	for _, index := range others {
		if r.budget == 0 {
			break
		}
		r.work(index, false)
	}
	r.report.Summary.PeakStepWork = max(r.report.Summary.PeakStepWork, cfg.StepTokens-r.budget)
}

func terminal(phase Phase) bool {
	return phase == Finished || phase == Canceled || phase == Rejected
}

func readyDecode(s *requestState) bool {
	return s.result.Cached == s.spec.Prompt+s.result.Produced
}

func (r *replay) before(a, b int) bool {
	left, right := r.states[a].spec, r.states[b].spec
	if r.report.Policy == Aging {
		interval := r.report.Config.AgingInterval
		// Compare continuous aging scores in integer units. Rounding age per
		// request would let rankings oscillate when their arrivals are staggered.
		scoreA := left.Priority*interval - left.Arrival
		scoreB := right.Priority*interval - right.Arrival
		if scoreA != scoreB {
			return scoreA > scoreB
		}
	}
	if left.Arrival != right.Arrival {
		return left.Arrival < right.Arrival
	}
	return a < b
}

func (r *replay) best(requireNonresident bool) int {
	best := -1
	for i := range r.states {
		phase := r.states[i].result.Phase
		if phase == Waiting || phase == Suspended || (!requireNonresident && phase == Resident) {
			if best == -1 || r.before(i, best) {
				best = i
			}
		}
	}
	return best
}

func (r *replay) victim(exclude int, needsPages bool) int {
	worst := -1
	for i := range r.states {
		state := &r.states[i].result
		if i == exclude || state.Phase != Resident || needsPages && len(state.Pages) == 0 {
			continue
		}
		if worst == -1 || r.before(worst, i) {
			worst = i
		}
	}
	return worst
}

func (r *replay) admit(index int) {
	job := &r.states[index].result
	action, reason := "resume", "slot_available"
	if job.Phase == Waiting {
		action, reason = "admit", "eligible_and_slot_available"
		tick := r.tick
		job.Admitted = &tick
		r.waiting--
	}
	job.Phase = Resident
	r.active++
	r.report.Summary.PeakActive = max(r.report.Summary.PeakActive, r.active)
	r.log(index, action, reason, 0, 0, 0)
}

func (r *replay) clear(index int) int {
	job := &r.states[index].result
	pages := len(job.Pages)
	r.pool.release(index, job.Pages)
	job.Pages = nil
	job.Cached = 0
	r.active--
	return pages
}

func (r *replay) preempt(index int, reason string) {
	pages := r.clear(index)
	job := &r.states[index].result
	job.Phase = Suspended
	job.Preemptions++
	r.report.Summary.Preemptions++
	r.log(index, "preempt", reason, 0, 0, pages)
}

func (r *replay) end(index int, phase Phase, reason string, at int) {
	job := &r.states[index].result
	var pages int
	switch job.Phase {
	case Waiting:
		r.waiting--
	case Resident:
		pages = r.clear(index)
	}
	job.Phase, job.Reason, job.End = phase, reason, &at
	r.remaining--
	r.log(index, string(phase), reason, 0, 0, pages)
}

func (r *replay) work(index int, protected bool) {
	state := &r.states[index]
	job := &state.result
	cfg := r.report.Config
	action := "decode"
	count := 1
	prefixRemaining := state.spec.Prompt + job.Produced - job.Cached
	if prefixRemaining > 0 {
		action = "prefill"
		count = min(prefixRemaining, cfg.PrefillChunk, r.budget)
		if job.Cached < state.highCached {
			action = "recompute"
			count = min(count, state.highCached-job.Cached)
		}
	}
	if !protected {
		room := (len(job.Pages)+r.pool.free())*cfg.PageTokens - job.Cached
		count = min(room, count)
		if count == 0 {
			r.log(index, "blocked", "insufficient_free_pages", 0, 0, 0)
			return
		}
	}
	needed := pageCount(job.Cached+count, cfg.PageTokens) - len(job.Pages)
	for needed > r.pool.free() {
		r.preempt(r.victim(index, true), "protected_request_needs_pages")
	}
	job.Pages = append(job.Pages, r.pool.acquire(index, needed)...)
	job.Cached += count
	state.highCached = max(state.highCached, job.Cached)
	r.budget -= count
	summary := &r.report.Summary
	summary.PeakPages = max(summary.PeakPages, r.pool.used)
	switch action {
	case "recompute":
		summary.RecomputeTokens += count
	case "prefill":
		summary.PrefillTokens += count
	case "decode":
		job.Produced++
		summary.DecodeTokens++
		if job.FirstToken == nil {
			tick := r.tick + 1
			job.FirstToken = &tick
		}
	}
	r.log(index, action, "", count, needed, 0)
	if job.Produced == state.spec.Decode {
		r.end(index, Finished, "decode_goal_met", r.tick+1)
	}
}

func (r *replay) finish() Report {
	var waits, total []int
	summary := &r.report.Summary
	summary.ElapsedTicks = r.tick
	for _, state := range r.states {
		job := state.result
		r.report.Requests = append(r.report.Requests, job)
		switch job.Phase {
		case Finished:
			summary.Finished++
			total = append(total, *job.End-job.Arrival)
		case Canceled:
			summary.Canceled++
		case Rejected:
			summary.Rejected++
		default:
			summary.Unfinished++
		}
		if job.FirstToken != nil {
			waits = append(waits, *job.FirstToken-job.Arrival)
		}
		if job.Admitted != nil {
			summary.MaxAdmittedWait = max(summary.MaxAdmittedWait, *job.Admitted-job.Arrival)
		}
	}
	r.report.TickLimitReached = summary.Unfinished != 0
	summary.FirstTokenTicks = distribution(waits)
	summary.CompletionTicks = distribution(total)
	return r.report
}

func distribution(values []int) *Distribution {
	if len(values) == 0 {
		return nil
	}
	sort.Ints(values)
	at := func(p int) int {
		return values[(len(values)*p+99)/100-1]
	}
	return &Distribution{
		Samples: len(values), Min: values[0], P50: at(50), P95: at(95), Max: values[len(values)-1],
	}
}
