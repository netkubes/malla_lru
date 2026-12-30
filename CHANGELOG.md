# Changelog

## 0.1.0 (2026-12-30)

Initial open-source release.

- In-memory cache over ETS, as a plugin of a Malla service (`MallaLru`) or alone under a supervisor (`MallaLru.Cache`). Reads and writes run in the calling process.
- Limits in bytes (`:memory`, which counts the large binaries that ETS leaves out), in entries (`:max_entries`) and per entry (`:max_entry_bytes`). Sweeps evict in the background, and writers that outrun them evict too.
- Exact LRU (`:lru`) or sampled (`:sampled_lru`), and an admission filter that ignores keys written only once (`admission: :two_hit`).
- Expiration per cache or per entry, sliding (`:sliding_ttl`), with jitter (`:ttl_jitter`), and stale values served while they are refreshed (`:stale_ttl`).
- Indexes to read or delete groups of entries without scanning the cache.
- `MallaLru.Cache.fetch/3` and `MallaLru.Cache.fetch_many/3` load what is missing; `coalesce: true` loads it once for all the callers of the node.
- Batches, atomic counters, `put_new`, `take`, streams, warming on start, and compression of large values.
- `MallaLru.Cluster`, a plugin that sends deletes to the other nodes.
- Telemetry events for every operation, which `telemetry: false` turns off, and metric definitions in `MallaLru.Telemetry`.
- Hooks to build other plugins on top, such as `c:MallaLru.lru_on_evict/4` and `c:MallaLru.lru_warm/1`.
