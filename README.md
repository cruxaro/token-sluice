# Token Sluice

Token Sluice replays inference request traces against a deterministic token
scheduler and bounded key-value cache page pool. Compare FIFO and priority
aging, follow a single request through suspension and prefix recomputation, and
inspect how cancellation and queue capacity affect latency.

Build on macOS or Linux with Go 1.25 or later.

Download the [v0.1.0 source archive and SHA-256 manifest](https://github.com/cruxaro/token-sluice/releases/tag/v0.1.0)
with access to the private repository. Verify the archive with
`shasum -a 256 -c SHA256SUMS` before extracting it. Run the commands below
from the extracted directory or a source checkout.

```sh
GOPROXY=off go install ./cmd/token-sluice
token-sluice compare examples/contention.json
token-sluice inspect -policy aging -request draft examples/contention.json
token-sluice replay -policy aging -json examples/contention.json > replay.json
```

Each run accepts at most 1,024 requests. The workload specifies virtual arrival
and cancellation ticks, prompt and output lengths, priority, and the policy's
resource limits. Set queue capacity to zero to admit only when resident
capacity is available. Status `queue_full` records backpressure explicitly.
A request whose full context exceeds the page pool is rejected immediately.

The scheduler treats the oldest request as the leader under FIFO. Under aging
it ranks by base priority plus elapsed age. That request has first access to
step tokens and can reclaim pages. Other residents use remaining budget and
available pages, with decode ahead of prefill. A suspended request keeps its
delivered tokens and recomputes evicted context on resumption.

`compare` uses the same trace and bounds for both policies. Latency
distributions use virtual ticks over observed first tokens and completions.
The summary includes unfinished requests for runs that hit the tick limit.
The CLI returns 0 after a completed replay, 2 for invalid input or an error,
and 3 after writing a truncated-by-time report. A bounded event log can omit
later events without changing scheduler results.

Use the library without launching the CLI.

```go
workload, err := sluice.ReadWorkload(reader)
if err != nil {
    return err
}
report, err := sluice.Run(ctx, workload, sluice.Aging)
```

[Workload schema and measurements](docs/replay.md) ·
[Scheduling and page model](docs/model.md) · [Security](SECURITY.md)
