# Engineering discussion

- **Where does memory pressure come from?** Every cached prefix consumes
  rounded-up pages. Even if every request can fit individually, simultaneous
  growth can exhaust the pool.
- **Why protect one job?** The leader can reclaim pages from other residents.
  It can always make progress under the model because admission rejects a
  context larger than the entire available pool.
- **What is preserved across eviction?** The scheduler releases pages and its
  cached-prefix position while preserving the emitted token count. Restoring
  past context consumes compute, without producing those output tokens again.
- **How is fairness evaluated?** Compare a bounded priority stream under the
  same arrivals, capacity and step costs. The early low-priority request
  obtains service with fast aging and remains waiting during the same window
  with slow aging. That measures policy under the chosen replay.
- **What did independent review uncover?** Rounding age for each individual
  request could make two staggered arrivals switch rank every tick and
  endlessly evict one another during prefill. Integer-scaled continuous age
  keeps relative order stable, and a two-request regression verifies drainage.
- **How is the trace checked?** An independent observer feeds the event log
  into its own per-request and per-tick ledger. It checks page ownership,
  residency, decode prerequisites, and budget bounds.
- **What changes for production?** Real serving needs an inference backend
  and batching-cost model, cache reuse, asynchronous completions, resource
  cleanup on backend failures, and scale tests with representative workloads.
