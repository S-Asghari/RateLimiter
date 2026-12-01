# Thread-safe in-memory rate limiter (sliding window)

A per-client rate limiter: each `client_id` may make at most `max_requests` requests in any rolling window of `window_seconds`. Pure Python, standard library only.

```python
limiter = RateLimiter(max_requests=3, window_seconds=10)
limiter.allow("alice")  # True / False
limiter.cleanup()       # evict idle clients (single cleanup thread)
```

## Files

| File | Purpose |
|---|---|
| `RateLimiter.py` | The implementation |
| `test_rate_limiter.py` | Multi-threaded tests (`python -m unittest -v test_rate_limiter`) |

## Design

- **State per client:** a `deque` of timestamps of *allowed* requests. A bare counter can't tell which requests have expired, so timestamps are needed.
- **Rejected requests are not recorded.** This caps each deque at `max_requests`, so memory per client is bounded.
- **`allow()` steps:** if the deque is full, pop expired timestamps from the left; if there's room, append `now` and return `True`; otherwise return `False`.
- **Why `deque`:** O(1) pop from the left and append to the right. A `list` pays O(n) per front removal.
- **Early stop:** timestamps are appended in increasing order, so once the front is still live, everything behind it is too.
- **Lazy eviction:** if the deque isn't full the client is under quota, so the front isn't even checked.
- **Boundary choice:** a request exactly `window_seconds` old still counts (`>` in the eviction test). State this aloud in an interview.
- **Validation:** `max_requests = 0` is allowed (blocks everything); negative values and `window_seconds <= 0` raise `ValueError`. Validate before assigning any state.
- **Clock:** `time.monotonic()`, not `time.time()`. The wall clock can jump backward, which would break timestamp ordering.

## Complexity

- **Amortized O(1) per call.** Each timestamp is appended at most once and popped at most once, so total pops never exceed total appends. This holds for any traffic pattern.
- **Worst case for one call: O(`max_requests`)**, when a client returns after a long pause and every stored timestamp has expired.
- **Memory:** O(clients x `max_requests`).

## Concurrency

Races found and how each is fixed:

| Race | What goes wrong | Fix |
|---|---|---|
| Check-then-append | Two threads both see room and both append, exceeding the limit | Per-client lock around the whole decision |
| Creation | Two threads create a deque/lock for a new client; one overwrites the other (lost timestamp, two locks for one client) | `client_creation_lock` with double-checked locking |
| Concurrent eviction | Both threads pop the same expired timestamp (wrong pop or `IndexError`) | Eviction happens inside the per-client lock |

Key points:

- **The GIL does not make this safe.** Each `append`/`popleft` is atomic, but "check length, then append" is not.
- **Per-client locks** keep unrelated clients from blocking each other; a single global lock would be correct but slower.
- **Double-checked locking:** check without the creation lock (fast path for existing clients), then re-check after acquiring it, because the first observation may be stale.
- **One value per client:** `ClientDetails(queue, lock)` in a single dict means a client either fully exists or doesn't, with no half-created state to reason about.
- **`now` is read inside the client lock**, so timestamps in a deque stay sorted. Reading the clock before waiting for the lock could append an older timestamp behind a newer one.
- **Relies on CPython** dict operations being safe under concurrent access. Say so explicitly.

## Cleanup (bounding memory)

Without cleanup the dict grows forever. A client is safe to remove when its newest timestamp has expired, or its deque is empty, since the entry is then equivalent to a brand-new client.

- **Snapshot the keys** (`list(...)` under `client_creation_lock`) and loop over the copy. Deleting from a dict while iterating it raises `RuntimeError`.
- **Check and delete under the client's lock**, so a request can't append a live timestamp between the decision and the `del`.
- **Orphaned reference:** a request thread can look up an entry, block on its lock while `cleanup` deletes it, then append to a deque nothing else can reach. The result is an under-counted client, or two threads holding different locks for the same client.
- **Fix:** after acquiring the client lock, `allow()` checks `details is self.client_details.get(client_id)` and, on mismatch, **releases the lock and retries from the lookup** instead of repairing in place. Identity (`is`) is the right test, and the dataclass uses `eq=False` so `==` can't be misleading.
- **Lock order:** `cleanup` takes the client lock, then the creation lock. `allow()` never holds both at once, so there's no deadlock.
- **Assumption:** only one `cleanup` runs at a time. Scheduling it (timer or background thread) is left to the caller.

## Tests: what the code comments don't cover

- **`ThreadPoolExecutor(max_workers=n_threads)`** is deliberate. The barrier needs all workers alive at once, so a smaller pool would deadlock it.
- **Why exact counts:** with a huge window nothing can expire, so the number of `True` results per client must equal `max_requests` exactly. More means a race let extra requests through; fewer means a timestamp was lost.
- **Fresh limiter each round** (creation and cleanup tests): the races only occur on a client's first request, so every round has to start with unseen clients.
- **Cleanup test uses a huge window** so that cleanup may delete only still-empty entries. That isolates the orphaned-reference scenario from legitimate expiry, which the other tests cover.
- **Cleanup errors are collected in a list**, because an exception inside a bare `threading.Thread` would otherwise be lost.
- **Timing tests** use real `sleep` with generous margins (e.g. 0.6s sleep against a 0.5s window). They are the slowest and the most likely to be flaky on a heavily loaded machine.
- **`test_cleanup_removes_idle_clients`** reads `client_details` directly to check that eviction happened.
- **Limitation:** passing stress tests can't prove thread-safety, only fail to disprove it. To see the tests catch bugs, remove the identity check in `allow()` or the creation lock and rerun a few times; races are probabilistic, so any one run may pass.

## Possible extensions

- A background thread or timer that calls `cleanup()` periodically.
- Fixed-window or token-bucket algorithms, trading exactness for O(1) memory per client.
- A shared store such as Redis if the limiter must work across processes.
