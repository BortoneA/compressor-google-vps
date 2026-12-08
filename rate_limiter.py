"""
rate_limiter.py - Controle de taxa compartilhado e retentativas com backoff exponencial + jitter
para a Google Drive API v3 (HTTP 429 e HTTP 403 userRateLimitExceeded / rateLimitExceeded).
"""

import json
import random
import threading
import time
from datetime import timezone
from email.utils import parsedate_to_datetime
from typing import Any, Callable, Dict, Optional

RATE_LIMIT_REASONS = frozenset({"userRateLimitExceeded", "rateLimitExceeded"})


class RetryAfterExceededError(RuntimeError):
    """Lançada quando Retry-After excede o limite operacional configurado."""


def parse_retry_after(header_value: Optional[str], now: Optional[float] = None) -> Optional[float]:
    if not header_value:
        return None
    raw = str(header_value).strip()
    if not raw:
        return None

    try:
        return max(0.0, float(raw))
    except ValueError:
        pass

    try:
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        ref_now = time.time() if now is None else now
        return max(0.0, dt.timestamp() - ref_now)
    except Exception:
        return None


def extract_drive_error_reasons(body: Any) -> set:
    reasons = set()
    if not body:
        return reasons

    data: Optional[Dict[str, Any]] = None
    if isinstance(body, dict):
        data = body
    else:
        if isinstance(body, (bytes, bytearray)):
            try:
                body = body.decode("utf-8", errors="ignore")
            except Exception:
                return reasons
        if isinstance(body, str):
            try:
                parsed = json.loads(body)
                if isinstance(parsed, dict):
                    data = parsed
            except Exception:
                return reasons

    if not data:
        return reasons

    err_obj = data.get("error")
    if isinstance(err_obj, dict):
        for item in err_obj.get("errors") or []:
            if isinstance(item, dict) and item.get("reason"):
                reasons.add(str(item["reason"]))
        for item in err_obj.get("details") or []:
            if isinstance(item, dict) and item.get("reason"):
                reasons.add(str(item["reason"]))
        if err_obj.get("reason"):
            reasons.add(str(err_obj["reason"]))

    if data.get("reason"):
        reasons.add(str(data["reason"]))
    return reasons


def is_rate_limit_error(status_code: int, body: Any = None) -> bool:
    if status_code == 429:
        return True
    if status_code == 403:
        return bool(extract_drive_error_reasons(body) & RATE_LIMIT_REASONS)
    return False


class SharedRateLimiter:
    """Coordenador thread-safe compartilhado entre listagem, download, upload e exclusão."""

    def __init__(
        self,
        max_retries: int = 5,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
        max_retry_after: Optional[float] = None,
        min_spacing: float = 0.02,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
        rand_fn: Callable[[float, float], float] = random.uniform,
    ):
        self.max_retries = max_retries
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.max_retry_after = max_retry_after
        self.min_spacing = min_spacing
        self._sleep = sleep_fn
        self._monotonic = monotonic_fn
        self._rand = rand_fn

        self._lock = threading.Lock()
        self._cooldown_until: float = 0.0
        self._next_dispatch_at: float = 0.0

    def compute_delay(self, attempt: int, retry_after_header: Optional[str] = None) -> float:
        exp = min(self.max_delay, self.base_delay * (2 ** max(0, attempt)))
        jittered = self._rand(0.5 * exp, 1.5 * exp)
        ra = parse_retry_after(retry_after_header)
        if ra is not None:
            if self.max_retry_after is not None and ra > self.max_retry_after:
                raise RetryAfterExceededError(
                    f"Retry-After de {ra:.1f}s excede o limite operacional de {self.max_retry_after:.1f}s."
                )
            return max(ra, jittered)
        return jittered

    def record_rate_limit(self, delay: float) -> float:
        with self._lock:
            now = self._monotonic()
            target = now + max(0.0, delay)
            if target > self._cooldown_until:
                self._cooldown_until = target
            return self._cooldown_until - now

    def wait_if_needed(self, cancel_check: Optional[Callable[[], bool]] = None) -> None:
        while True:
            if cancel_check and cancel_check():
                return
            with self._lock:
                now = self._monotonic()
                wait_for = max(self._cooldown_until - now, self._next_dispatch_at - now, 0.0)
                if wait_for <= 0.0:
                    self._next_dispatch_at = now + self.min_spacing
                    return
            self._sleep(min(wait_for, 0.25))

    def execute_with_retry(
        self,
        fn: Callable[[], Any],
        is_retryable_exc: Callable[[Exception], Optional[str]],
        cancel_check: Optional[Callable[[], bool]] = None,
        on_retry: Optional[Callable[[int, float, Exception], None]] = None,
    ) -> Any:
        attempt = 0
        while True:
            self.wait_if_needed(cancel_check=cancel_check)
            if cancel_check and cancel_check():
                raise InterruptedError("Operação cancelada.")
            try:
                return fn()
            except Exception as exc:
                retry_after = is_retryable_exc(exc)
                if retry_after is None or attempt >= self.max_retries:
                    raise
                delay = self.compute_delay(attempt, retry_after_header=retry_after)
                self.record_rate_limit(delay)
                if on_retry:
                    on_retry(attempt + 1, delay, exc)
                attempt += 1
