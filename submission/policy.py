"""Gateway reliability policy — THIS is the file you edit (Parts B and C).

The frozen gateway (vlab/gateway.py) imports this module and calls the hooks
below on every request. The starter version runs, but it is naive on purpose:
no retry, no circuit breaker, no per-tenant limit, no load shedding. Measure
it first (`make baseline`, `make chaos`), then improve one hook at a time and
measure again. Keep every change you can justify with a number.

Rules: standard library only; do not import from vlab/; keep hook signatures.
"""
from __future__ import annotations

import random
import threading
import time

# --------------------------------------------------------------------------
# Tunables. The lab reads these; justify each value in REPORT.md.
# --------------------------------------------------------------------------
CONFIG = {
    "primary_model": "main-large",
    "fallback_model": "fallback-small",  # degrade to the small model when main fails
    "max_attempts": 3,               # total tries per model (1 = no retry)
    "request_timeout_s": 10.0,       # per provider call
    "max_inflight": 16,              # gateway concurrency cap (C)
    "tenant_rate_per_s": 10.0,       # token-bucket refill per tenant, requests/s (C)
    "tenant_burst": 20,              # token-bucket capacity per tenant (C)
    "breaker_failure_threshold": 5,  # consecutive failures that open the breaker (B)
    "breaker_reset_s": 2.0,          # how long the breaker stays open (B)
}


RETRYABLE_STATUSES = frozenset({500, 502, 503, 504})
BACKOFF_BASE_S = 0.05
BACKOFF_CAP_S = 0.3

# --------------------------------------------------------------------------
# B1 · Retry with backoff
# --------------------------------------------------------------------------
def backoff_delay(attempt: int, retry_after_s: float | None, rng: random.Random) -> float:
    """Seconds to wait before retry number `attempt` (1 = first retry).

    `retry_after_s` is the provider's `retry-after` header when it sent a 429,
    else None. TODO: exponential backoff with full jitter, honour retry-after,
    and cap the delay so a retry never blows the TTFT SLO on its own.

    Full jitter: U(0, min(cap, base * 2^(attempt-1))). With base 50 ms and cap
    300 ms the worst case for two retries is 0.1 + 0.2 s on top of ~120 ms
    TTFT, still inside the 800 ms SLO. If the provider sent retry-after we
    wait exactly that long: retrying earlier is guaranteed to hit 429 again.
    """
    if retry_after_s is not None:
        return float(retry_after_s)
    ceiling = min(BACKOFF_CAP_S, BACKOFF_BASE_S * (2 ** (attempt - 1)))
    return rng.uniform(0.0, ceiling)


def is_retryable(status: int) -> bool:
    """Which provider statuses are worth retrying?

    Only transient, server-side failures: 500/502/503/504 (overloaded, bad
    gateway, timeout). 4xx are deterministic (400 bad request, 401/403 auth,
    404 unknown model, 413 too large): the same request fails the same way, so
    a retry only adds load and latency.

    429 is transient but NOT retried here: the provider's retry-after is
    always >= 1 s, so waiting for it alone breaks the 800 ms TTFT SLO, and an
    earlier retry is guaranteed to get 429 again. We fail fast and pass the
    429 back to the client (see REPORT B3 for the numbers)."""
    return status in RETRYABLE_STATUSES


# --------------------------------------------------------------------------
# B2 · Circuit breaker (one instance per model)
# --------------------------------------------------------------------------
class CircuitBreaker:
    """Three states, thread-safe (the gateway calls it from many threads).

    closed    -> every call allowed; `failure_threshold` consecutive failures
                 open the breaker.
    open      -> calls rejected immediately (gateway moves on to the fallback
                 model) until `reset_s` has passed.
    half_open -> exactly one probe is let through; success closes the breaker,
                 failure re-opens it for another `reset_s`. Other callers keep
                 being rejected while the probe is in flight.
    """

    def __init__(self, failure_threshold: int, reset_s: float):
        self.failure_threshold = failure_threshold
        self.reset_s = reset_s
        self.state = "closed"
        self.failures = 0
        self.opened_at = 0.0
        self.probe_in_flight = False
        self.lock = threading.Lock()

    def allow(self) -> bool:
        with self.lock:
            if self.state == "closed":
                return True
            if self.state == "open":
                if now() - self.opened_at < self.reset_s:
                    return False
                self.state = "half_open"
                self.probe_in_flight = False
            # half_open: one probe at a time
            if self.probe_in_flight:
                return False
            self.probe_in_flight = True
            return True

    def record(self, success: bool) -> None:
        with self.lock:
            if success:
                self.state = "closed"
                self.failures = 0
                self.probe_in_flight = False
                return
            self.failures += 1
            if self.state == "half_open" or self.failures >= self.failure_threshold:
                self.state = "open"
                self.opened_at = now()
                self.probe_in_flight = False


# --------------------------------------------------------------------------
# C1 · Per-tenant token bucket
# --------------------------------------------------------------------------
class TokenBucket:
    """Requests-per-second limit for one tenant (one instance per tenant).

    Refills `rate_per_s` tokens per second continuously, holds at most `burst`
    tokens, and every admitted request takes one. Starts full so a tenant can
    burst right away. Thread-safe: refill + take happen under one lock, the
    in-process equivalent of the atomic Redis Lua script production needs.
    """

    def __init__(self, rate_per_s: float, burst: int):
        self.rate_per_s = rate_per_s
        self.burst = burst
        self.lock = threading.Lock()
        self.tokens = float(burst)
        self.ts = now()

    def allow(self) -> bool:
        with self.lock:
            t = now()
            self.tokens = min(float(self.burst), self.tokens + (t - self.ts) * self.rate_per_s)
            self.ts = t
            if self.tokens >= 1.0:
                self.tokens -= 1.0
                return True
            return False


# --------------------------------------------------------------------------
# C2 · Admission control / load shedding
# --------------------------------------------------------------------------
def should_shed(inflight: int, recent_p95_ttft_ms: float | None) -> bool:
    """Called before a request is admitted. Return True to answer 503 now
    (fast failure) instead of queueing a request that will miss the SLO anyway.

    Little's law sizes the cap: main-large has 6 decode slots and a request
    holds one for ~0.37 s, so ~16 req/s go through. A request that finds
    `inflight` others ahead waits about (inflight - 6) / 16 s for a slot;
    keeping inflight under CONFIG["max_inflight"] keeps that wait plus the
    ~0.12 s base TTFT under the 800 ms SLO. `recent_p95_ttft_ms` is not used
    on purpose: it only updates on successes, so a latency trigger that sheds
    everything would never see a new sample and never recover.
    """
    return inflight >= CONFIG["max_inflight"]


def now() -> float:
    return time.monotonic()
