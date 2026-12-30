# Eviction and Expiration

## Limits

```elixir
malla_lru: [
  name: :articles,
  memory: 64 * 1024 * 1024,
  max_entries: 100_000
]
```

- **`:memory`** is the budget in bytes: the ETS tables plus, unless `track_binaries: false`, the
  large binaries they point to. Eviction starts at `memory * factor` (`0.8`).
- **`:max_entries`** limits the number of entries. Both limits can act at once.

They act at two moments:

| | When | Goes down to |
|---|---|---|
| Sweep | Every `:check_interval` (1 s) | `memory * factor` and `max_entries` |
| Writers | When there is no room left | A margin over it: `memory`, and `max_entries` plus 10 % (64 at least) |

So between two sweeps a cache of `max_entries: 10_000` may hold some 11,000 entries, however many
processes write. The margins are not to the byte: concurrent writers can go slightly over them.

> #### If you implement `lru_on_evict/4` {: .warning}
>
> The callback always runs in the process of the cache, never in a writer. Writers then only ask
> for a sweep, and a long enough burst can take the cache over its limits until it ends.

Empty tables take memory too: on a machine with 12 cores, some 95 KB with `:lru` and 70 KB with
`:sampled_lru`, and more with more cores. A cache whose budget is smaller than that logs a warning
and keeps nothing.

### Which policy

| | `:lru` (default) | `:sampled_lru` |
|---|---|---|
| Evicts | The least recently used entry | The least recently used of a sample |
| Memory per entry, besides key and value | About 90 bytes more | |
| Inserting new keys from many processes | Slower: one more table | Almost 3 times faster |
| Reads and overwrites | Same | Same |

Hit rates are practically the same. Choose `:sampled_lru` when new keys arrive all the time or
memory is tight, and `:lru` when you want to know which entry goes next.

### Recording reads

`:touch_interval` says how often a read records that the entry was used:

- `:auto` (default): the first read after each sweep.
- A number of milliseconds: at most once in that time.
- `0`: always. Use it for the strict order of reads, for example in a test that checks which entry
  was evicted. Default with `:sliding_ttl`.

## What gets in

- **`:max_entry_bytes`** rejects larger entries, measured after compression. If the key had an older
  value, it is deleted.
- **`admission: :two_hit`** stores a key the second time somebody writes it. Keys asked for only
  once, such as those of a crawler or a report, never push out the useful ones. In exchange, every new
  key misses twice. It is a filter of bits, so now and then it lets a new key through; by default its
  size follows that of the cache (`:admission_size`). Overwrites, counters, warming and writes with
  `admit: true` do not go through it.

Rejected writes emit `[:malla_lru, :cache_rejected]` with the reason.

## Large values

- **Binaries.** ETS keeps binaries of more than 64 bytes outside its tables and does not count them.
  `MallaLru` adds their size. A piece of a larger binary (a `binary_part/3`, or a field parsed from a
  payload) keeps the whole original in memory and counts as such: store `:binary.copy/1` of it to keep
  the piece alone. A binary shared by several entries counts in each one. If your values have no large
  binaries, `track_binaries: false` saves looking for them.
- **Compression.** `:compress_threshold` compresses values from that size, if they get smaller (at zlib level `:compress_level`, `1..9`, default `1`).
  Reads decompress them. `compress: true` or `false` in a write decides for that one.

## Expiration

```elixir
malla_lru: [
  name: :sessions,
  memory: 16 * 1024 * 1024,
  ttl: 300_000,
  sliding_ttl: true,
  ttl_jitter: 0.1
]
```

An expired entry is never returned. It is deleted when somebody asks for it, or by the next sweep.
Changes of the system clock do not matter.

- **`:ttl`**, in the cache or in a write; `:infinity` in a write opts out of that of the cache.
- **`:sliding_ttl`**: each read (`get`, `lookup`, `fetch`, `get_many`, `incr`) starts the time again.
  `peek`, `exists?` and `stream` do not. Every read then writes in the entry; a `:touch_interval`
  well under the TTL makes it cheaper.
- **`:ttl_jitter`** moves each TTL at random by up to that fraction, so that entries loaded together
  do not expire together.
- **`MallaLru.Cache.ttl/2`** tells how long an entry has left. With `soft: true`, how long until it
  is stale.

`MallaLru.Cache.touch/2` counts as a use, and can change the TTL:

```elixir
true = MyService.lru_touch(:token)
true = MyService.lru_touch(:token, ttl: 30_000)
true = MyService.lru_touch(:token, ttl: :infinity)
true = MyService.lru_touch(:token, ttl: :default)
```

### Serving stale values

With `ttl: 60_000, stale_ttl: 300_000`, an entry is fresh for one minute and can still be served for
the next five. In that time `fetch/3` and `fetch_many/3` return the old value at once and one process
in the background loads the new one. If it fails (it is logged) or returns `{:ignore, _}`, the old value
goes on until its time ends.

`:stale_ttl` needs a finite `:ttl`. A write with its own `:ttl` keeps the `:stale_ttl` of the cache;
`stale_ttl: false` removes it.
