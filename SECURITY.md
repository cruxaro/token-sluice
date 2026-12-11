# Scope and input handling

The engine consumes bounded JSON data and runs a deterministic simulation in
memory. The CLI has no listener, credential handling, model downloads, or
external inference. Request IDs have an ASCII allowlist and fixed length.
Arithmetic is bounded by config validation, so page counts and time limits
remain within the process's integer range.

Use workload descriptions that contain quantities and synthetic identifiers
when sharing reports. A report exposes the request IDs supplied in its
workload. Full traces use bounded memory but can still contain thousands of
events. Lower event_limit when the summary is sufficient.

Report suspected security defects privately to the repository owner and
include a synthetic reproduction that omits internal identifiers.
