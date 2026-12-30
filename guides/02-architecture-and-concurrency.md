# Architecture and Concurrency

Every operation runs in the calling process, straight on ETS. Each cache also has one process, a
`MallaLru.Cache` server, that owns the tables, sweeps them, and coordinates loads.

## Tables

| Table | Type | Content |
|---|---|---|
| store | `:set` | One row per entry: key, value, time of last use, queue time, expiration, indexes, bytes of large binaries |
| queue | 16 × `:ordered_set` (`:time_shards`) | One `{time, key}` row per entry. Not with `:sampled_lru` |
| index | `:ordered_set` | One `{index, key}` row for each index of each entry |

The tables have no names: their references are in `:persistent_term`, so cache names create no
atoms, and `:cache` and `"cache"` are different caches.

## How the LRU order is kept

An ordered table that follows each use is what makes most LRU caches slow: every read becomes a
delete and an insert in a contended tree. Here the row of an entry enters the queue when the entry
is inserted and then **stays where it is**. A read or an overwrite only updates the time of last use
in the entry.

Eviction takes the oldest row of the queue. If the entry was not used since, it is the least
recently used one and it goes. If it was, its row moves to the time of last use, and the search
goes on. The order of eviction is the exact LRU order, and the cost of keeping it is paid once per
eviction round and not once per use.

Reads do not even record the time of every use. By default (`touch_interval: :auto`) the first read
of an entry after each sweep records it, which is enough to tell what was used between two sweeps.
The other reads write nothing but counters.

With `:sampled_lru` there is no queue. Eviction looks at a few entries (`:eviction_samples`, 5 for
each one to evict) and removes those that have gone unused for longest.

## How the limits hold

The sweep of each second evicts what is over the limits. That alone would let a burst of writes
add millions of entries between two sweeps, so writers take part:

1. The cache keeps a count of how much room is left up to a margin over the limits. Inserting takes
   from it; to avoid contention, one insert in 16 pays for the 16.
2. A writer that finds no room measures the cache. If it is really full, it evicts a few entries
   (64 at most) before going on.

Writers therefore cannot outrun evictions, and pay for them only when the sweeps are not enough. See
[the limits in numbers](03-eviction-and-ttl.md#limits).

## Concurrency

- **Reads** never wait for a process.
- **`put`** inserts with `:ets.insert_new/2` and overwrites atomically. Of two simultaneous writes
  of a key, one is the last and stays. Both may return the same previous value.
- **Expirations** remove an entry only if nobody replaced it meanwhile; **evictions** check the time of last use before taking the entry.
- **`incr` and `decr`** are atomic.
- **`del` and `take`** of the same key at once: only one gets the value.
- **Indexes**: rows are written before the entry and checked again after it, so an entry never
  misses its index row because of a concurrent `del_index/2`, `delete_all/1` or sweep.
- **Deletes during a load**: if a key, its index or the whole cache is deleted while `fetch/3`
  loads the value, the callers get the value but the cache does not keep it: it may be older than the
  change that caused the delete.

Any term can be a key or an index. Those that ETS would treat as patterns (`:_`, `:"$1"`), maps, and
very long or deep terms are stored encoded, because matching them would scan the table. The API
takes and returns the original terms.

## Failures

- Using a cache that does not exist raises `MallaLru.InstanceNotFound`: it is a typo, or the
  service is stopped.
- If the process of a cache crashes, its tables go with it and the supervisor starts an empty
  cache. Calls made meanwhile behave as misses.
- An exception in a loader of `fetch/3` reaches the caller, and all those waiting for it with
  `coalesce: true`.
