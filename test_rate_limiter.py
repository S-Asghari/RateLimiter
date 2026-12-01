import sys
import threading
import time
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from RateLimiter import RateLimiter


def run_threads(n_threads, fn):
    """Run fn(thread_index) in n_threads threads released together by a barrier.

    Returns the list of return values. Any exception raised in a worker is
    re-raised here, so a crashing thread fails the test instead of vanishing.
    """
    barrier = threading.Barrier(n_threads)

    def worker(i):
        barrier.wait()  # maximize contention: everyone starts at the same moment
        return fn(i)

    with ThreadPoolExecutor(max_workers=n_threads) as pool:
        futures = [pool.submit(worker, i) for i in range(n_threads)]
        return [f.result() for f in futures]


class RateLimiterThreadTests(unittest.TestCase):
    def setUp(self):
        # Force very frequent thread switches so races show up reliably.
        self._old_interval = sys.getswitchinterval()
        sys.setswitchinterval(1e-6)

    def tearDown(self):
        sys.setswitchinterval(self._old_interval)

    # ---- constructor ----------------------------------------------------

    def test_constructor_validation(self):
        with self.assertRaises(ValueError):
            RateLimiter(-1, 10)
        with self.assertRaises(ValueError):
            RateLimiter(5, 0)
        with self.assertRaises(ValueError):
            RateLimiter(5, -1)
        self.assertFalse(RateLimiter(0, 10).allow("x"))  # 0 = block everything

    # ---- check-then-act race on one client -------------------------------

    def test_single_client_exact_limit(self):
        """Huge window, so nothing expires: exactly max_requests may succeed."""
        limiter = RateLimiter(max_requests=50, window_seconds=1000)
        results = run_threads(100, lambda i: [limiter.allow("c") for _ in range(5)])
        allowed = sum(ok for batch in results for ok in batch)
        self.assertEqual(allowed, 50)

    # ---- creation race ---------------------------------------------------

    def test_first_request_creation_race(self):
        """Many threads hit a brand-new client at once, over many fresh limiters."""
        for _ in range(50):
            limiter = RateLimiter(max_requests=3, window_seconds=1000)
            results = run_threads(16, lambda i: limiter.allow("new-client"))
            self.assertEqual(sum(results), 3)

    def test_many_clients_are_independent(self):
        clients = [f"client-{i}" for i in range(20)]
        limiter = RateLimiter(max_requests=10, window_seconds=1000)

        def work(i):
            return [(c, limiter.allow(c)) for _ in range(3) for c in clients]

        results = run_threads(30, work)  # 90 attempts per client
        allowed = Counter(c for batch in results for c, ok in batch if ok)
        for c in clients:
            self.assertEqual(allowed[c], 10, c)

    # ---- window behaviour ------------------------------------------------

    def test_window_expiry_sequential(self):
        limiter = RateLimiter(max_requests=2, window_seconds=0.3)
        self.assertTrue(limiter.allow("c"))
        self.assertTrue(limiter.allow("c"))
        self.assertFalse(limiter.allow("c"))
        time.sleep(0.4)
        self.assertTrue(limiter.allow("c"))  # old timestamps have expired

    def test_window_expiry_under_concurrency(self):
        limiter = RateLimiter(max_requests=5, window_seconds=0.5)
        first = run_threads(50, lambda i: limiter.allow("c"))
        self.assertEqual(sum(first), 5)
        time.sleep(0.6)
        second = run_threads(50, lambda i: limiter.allow("c"))
        self.assertEqual(sum(second), 5)

    # ---- cleanup ---------------------------------------------------------

    def test_cleanup_removes_idle_clients(self):
        limiter = RateLimiter(max_requests=3, window_seconds=0.1)
        for i in range(100):
            limiter.allow(f"c{i}")
        time.sleep(0.2)
        limiter.cleanup()
        self.assertEqual(len(limiter.client_details), 0)
        self.assertTrue(limiter.allow("c0"))  # a deleted client starts fresh

    def test_cleanup_racing_with_allow(self):
        """Cleanup runs flat out while requests arrive.

        The window is huge, so cleanup may only delete entries that are still
        empty (created but not yet appended to). If an orphaned entry were ever
        used, a client would be over-allowed (> max_requests) or a thread
        would crash.
        """
        clients = [f"client-{i}" for i in range(30)]

        for _ in range(20):
            limiter = RateLimiter(max_requests=5, window_seconds=1000)
            stop = threading.Event()
            cleaner_errors = []

            def cleaner():
                try:
                    while not stop.is_set():
                        limiter.cleanup()
                except Exception as exc:  # surface it in the main thread
                    cleaner_errors.append(exc)

            cleaner_thread = threading.Thread(target=cleaner)
            cleaner_thread.start()
            try:
                results = run_threads(
                    20,
                    lambda i: [(c, limiter.allow(c)) for _ in range(3) for c in clients],
                )
            finally:
                stop.set()
                cleaner_thread.join()

            self.assertEqual(cleaner_errors, [])
            allowed = Counter(c for batch in results for c, ok in batch if ok)
            for c in clients:  # 60 attempts per client
                self.assertEqual(allowed[c], 5, c)


if __name__ == "__main__":
    unittest.main(verbosity=2)