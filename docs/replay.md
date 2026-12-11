# Workloads and measures

A workload is one UTF-8 JSON object with version 1, a config, and requests.
Use unique IDs with letters, digits, periods, underscores or hyphens. Input
order breaks ties at the same arrival tick. The CLI accepts standard input
when the path is `-`.

| Field | Bound or interpretation |
| --- | --- |
| page_tokens, pages | 1–256 tokens per page and 1–2,048 physical pages |
| step_tokens, prefill_chunk | 1–4,096 work units per tick, with chunks at most that size |
| max_active, queue_capacity | 1–32 resident requests, 0–1,024 fresh pending requests |
| aging_interval, tick_limit | 1–8,192 ticks |
| event_limit | 1–65,536 retained events |
| requests[].arrival | From 0 to tick_limit minus 1 |
| requests[].priority | 0–7 |
| requests[].prompt, requests[].decode | Up to 524,288 each, with at least one requested output token |
| requests[].cancel | Optional tick at or after arrival and before tick_limit |

Each token computed costs one work unit. A request can do one action per tick.
Event timestamps refer to the tick's start; first token and completion times
refer to the end of the tick. Arrival and explicit cancellation are
instantaneous. A same-tick cancellation occurs before scheduling.

`pages_added` and `pages_freed` show allocation deltas, while `pages_used`
shows the entire pool after each event. Request details in the JSON summary
show unfinished residents' actual page indices. `events_dropped` is the
number of decision events omitted after reaching the event limit.
Suspended requests retain bounded metadata outside the fresh admission queue.

## Verification and reproducible benchmark

```sh
go test -p=1 -parallel=1 ./...
go vet -p=1 ./...
GOMAXPROCS=1 go test -p=1 -run '^$' -bench BenchmarkReplay -benchmem -benchtime 20x -count 5
```

Tests reconstruct resident page counts and delivered tokens from event logs
for 240 seeded replay scenarios using an independent checker. Fixed cases
exercise the scheduler's priority ceiling, saturation, reuse and recomputation.
Benchmark timings measure the Go simulator. They use bounded synthetic
traces, with separate allocation and CPU costs reported by Go's harness.
