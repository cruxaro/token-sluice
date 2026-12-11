# Scheduler model

Token Sluice replays inference requests against a deterministic token-work
backend. Intended users can inspect where queuing, prefill, decode, and
prefix recomputation consume capacity. Existing serving stacks pair these
mechanisms with model execution. The experiment fixes the backend and
workload so a policy change can be compared directly.
[Orca](https://www.usenix.org/conference/osdi22/presentation/yu),
[PagedAttention](https://arxiv.org/abs/2309.06180)

Each request has an arrival tick, priority, prompt length, desired decode
length, and optional cancellation tick. Prefill advances a cached prefix
by a bounded chunk. Decode emits one token per request per tick. An emitted
token becomes part of the context. Resumption recomputes evicted context up
to the largest previously computed prefix and preserves the number of tokens
already delivered. A physical page is allocated whenever the cached prefix
would cross a page boundary.

Each tick processes cancellations, then arrivals, then selects new residents.
A queued request is admitted only when its entire final context is individually
feasible. The policy ranks simultaneous arrivals before applying backpressure.
When queue capacity plus vacant resident slots is exhausted, arrival receives
a terminal backpressure response. With zero queue capacity, a fresh arrival
cannot displace a full resident set. One policy-selected request has
first access to the step budget and may evict lower-ranked residents to
grow its cache. Other residents use free pages, prioritizing decode over
prefill for the remaining budget. Tasks are suspended without discarding
delivered output. Completion and cancellation release the full page list.

FIFO ranks jobs by arrival tick with an input-order tie-break. Aging ranks
by base priority plus elapsed queue and execution age in units of the aging
interval. The engine multiplies both scores by the interval and cancels the
shared current tick, preserving continuous age without fractional arithmetic.
Two already eligible jobs cannot repeatedly cross in rank at arbitrary round
boundaries. When critical contention occurs, the selected job can reclaim
enough pages for its next step because each request fits alone. Bounded windows may
end before a low-priority request gets work. With indefinitely continuing
arrivals, offered load and contention determine latency. Compare wait and
termination events on supplied traces rather than inferring a production
starvation guarantee.

The modeled page stores token positions, and each token operation costs
one unit of the virtual budget. This model excludes attention compute costs,
GPU timing, prefix sharing, and speculative decoding. Raw latency is in
virtual ticks and simulation wall-clock time measures only the scheduler.
[Serving scheduler implementation](https://github.com/vllm-project/vllm/blob/main/vllm/v1/core/sched/scheduler.py)
