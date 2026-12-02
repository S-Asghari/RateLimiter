# Thread-safe in-memory rate limiter (sliding window)

Implemented a per-client rate limiter in which each `client_id` may make at most `max_requests` requests in any rolling window of `window_seconds`. The implementation uses pure Python and the standard library only.

```python
limiter = RateLimiter(max_requests=3, window_seconds=10)
limiter.allow("alice")  # True / False
limiter.cleanup()       # Evicts idle clients (single cleanup thread)
```

## Files

| File | Purpose |
|---|---|
| `RateLimiter.py` | The implementation |
| `test_rate_limiter.py` | Multi-threaded tests (`python -m unittest -v test_rate_limiter`) |

## Design

- **State per client:** Stored a `deque` of timestamps for *allowed* requests. A bare counter cannot tell which requests have expired, so timestamps are required.
- **Rejected requests:** Not recorded, which caps each deque at `max_requests` and bounds memory per client.
- **`allow()` flow:** If the deque is full, expired timestamps are popped from the left. If room remains, `now` is appended and `True` is returned; otherwise `False` is returned.
- **Data structure:** Chose `deque` for O(1) pops from the left and appends to the right. A `list` costs O(n) per front removal.
- **Early stop:** Timestamps are appended in increasing order, so once the front is still live, everything behind it is live too.
- **Lazy eviction:** When the deque is not full, the client is under quota and the front is not checked at all.
- **Boundary:** A request exactly `window_seconds` old still counts (`>` in the eviction check).
- **Validation:** `max_requests = 0` is accepted (blocks everything); negative values and `window_seconds <= 0` raise `ValueError`. Arguments are validated before any state is assigned.
- **Clock:** Used `time.monotonic()` instead of `time.time()`, since the wall clock can jump backward and break timestamp ordering.

## Complexity

- **Amortized O(1) per call.** Each timestamp is appended at most once and popped at most once, so total pops never exceed total appends. This holds for any traffic pattern.
- **Worst case for one call: O(`max_requests`)**, when a client returns after a long pause and every stored timestamp has expired.
- **Memory:** O(clients x `max_requests`).

## Concurrency

Races found and how each was fixed:

| Race | What goes wrong | Fix |
|---|---|---|
| Check-then-append | Two threads both see room and both append, exceeding the limit | Added a per-client lock around the whole decision |
| Creation | Two threads create a deque/lock for a new client; one overwrites the other (lost timestamp, two locks for one client) | Added `client_creation_lock` with double-checked locking |
| Concurrent eviction | Both threads pop the same expired timestamp (wrong pop or `IndexError`) | Moved eviction inside the per-client lock |

Key points:

- **GIL:** The GIL does not make this safe. Each `append`/`popleft` is atomic, but "check length, then append" is not.
- **Per-client locks:** Used so unrelated clients do not block each other. A single global lock would be correct but slower.
- **Double-checked locking:** Checked without the creation lock first (fast path for existing clients), then re-checked after acquiring it, because the first observation may be stale.
- **One value per client:** Stored `ClientDetails(queue, lock)` in a single dict, so a client either fully exists or does not exist, with no half-created state.
- **Timestamps:** `now` is read inside the client lock so timestamps in a deque stay sorted. Reading the clock before waiting for the lock could append an older timestamp behind a newer one.
- **CPython dependency:** Relies on CPython dict operations being safe under concurrent access.

## Cleanup

Without cleanup, the dict grows forever. A client is safe to remove when its newest timestamp has expired or its deque is empty, since the entry is then equivalent to a brand-new client.

- **Snapshot:** Copied the keys (`list(...)` under `client_creation_lock`) and looped over the copy, because deleting from a dict while iterating it raises `RuntimeError`.
- **Check and delete:** Both happen under the client's lock, so a request cannot append a live timestamp between the decision and the `del`.
- **Orphaned reference:** A request thread could look up an entry, block on its lock while `cleanup` deleted it, then append to a deque nothing else can reach. The result was an under-counted client, or two threads holding different locks for the same client.
- **Fix:** After acquiring the client lock, `allow()` checks `details is self.client_details.get(client_id)` and, on a mismatch, releases the lock and retries from the lookup instead of repairing in place. Identity (`is`) is the right test, and the dataclass uses `eq=False` so `==` cannot mislead.
- **Lock order:** `cleanup` takes the client lock, then the creation lock. `allow()` never holds both at once, so deadlock is not possible.
- **Assumption:** Only one `cleanup` runs at a time. Scheduling it (timer or background thread) is left to the caller.

## Tests

- **Pool size:** `ThreadPoolExecutor(max_workers=n_threads)` is deliberate. The barrier needs all workers alive at once, so a smaller pool would deadlock.
- **Exact counts:** With a huge window nothing can expire, so the number of `True` results per client must equal `max_requests` exactly. More means a race let extra requests through; fewer means a timestamp was lost.
- **Fresh limiter per round** (creation and cleanup tests): Races only occur on a client's first request, so every round starts with unseen clients.
- **Huge window in the cleanup test:** Cleanup may then delete only still-empty entries, which isolates the orphaned-reference scenario from legitimate expiry (covered by the other tests).
- **Cleanup errors:** Collected in a list, because an exception inside a bare `threading.Thread` would otherwise be lost.
- **Timing tests:** Used real `sleep` with generous margins (e.g. 0.6s sleep against a 0.5s window). They are the slowest tests and the most likely to be flaky on a heavily loaded machine.
- **`test_cleanup_removes_idle_clients`:** Reads `client_details` directly to check that eviction happened.
- **Limitation:** Passing stress tests cannot prove thread-safety, only fail to disprove it. To see the tests catch bugs, remove the identity check in `allow()` or the creation lock and rerun a few times. Races are probabilistic, so any single run may pass.

## Possible extensions

- A background thread or timer that calls `cleanup()` periodically.
- Fixed-window or token-bucket algorithms, trading exactness for O(1) memory per client.
- A shared store such as Redis if the limiter must work across processes.
