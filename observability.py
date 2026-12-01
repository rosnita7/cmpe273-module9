"""Shared observability utilities: structured JSON logging, metrics, and HTTP helpers."""

from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler
import json
import logging
from pathlib import Path
import sys
import threading
from typing import Any


class ServiceMetrics:
    """Thread-safe in-memory metrics for request counts, error rates, and latencies."""

    def __init__(self, recent_window: int = 5) -> None:
        self._lock = threading.Lock()
        self.total_requests = 0
        self.success_count = 0
        self.failure_count = 0
        self.timeout_count = 0
        self.total_latency_ms = 0.0
        self.min_latency_ms: float | None = None
        self.max_latency_ms: float | None = None
        self.last_latency_ms: float | None = None
        self._recent: deque[tuple[bool, float]] = deque(maxlen=recent_window)
        self._recent_window = recent_window

    def record(self, success: bool, latency_ms: float, is_timeout: bool = False) -> None:
        """Record a completed request outcome and latency in milliseconds."""
        with self._lock:
            self.total_requests += 1
            if success:
                self.success_count += 1
            else:
                self.failure_count += 1
                if is_timeout:
                    self.timeout_count += 1

            self.total_latency_ms += latency_ms
            self.last_latency_ms = latency_ms
            if self.min_latency_ms is None or latency_ms < self.min_latency_ms:
                self.min_latency_ms = latency_ms
            if self.max_latency_ms is None or latency_ms > self.max_latency_ms:
                self.max_latency_ms = latency_ms
            self._recent.append((success, latency_ms))

    def snapshot(self) -> dict[str, Any]:
        """Return a thread-safe copy of cumulative and recent-window metrics."""
        with self._lock:
            avg_latency = (
                round(self.total_latency_ms / self.total_requests, 2)
                if self.total_requests > 0
                else 0.0
            )
            error_rate = (
                round(self.failure_count / self.total_requests, 4)
                if self.total_requests > 0
                else 0.0
            )
            recent_count = len(self._recent)
            recent_failures = sum(1 for ok, _ in self._recent if not ok)
            recent_error_rate = (
                round(recent_failures / recent_count, 4) if recent_count > 0 else 0.0
            )
            recent_avg_latency = (
                round(sum(lat for _, lat in self._recent) / recent_count, 2)
                if recent_count > 0
                else 0.0
            )

            return {
                "total_requests": self.total_requests,
                "success_count": self.success_count,
                "failure_count": self.failure_count,
                "timeout_count": self.timeout_count,
                "error_rate": error_rate,
                "avg_latency_ms": avg_latency,
                "min_latency_ms": round(self.min_latency_ms, 2)
                if self.min_latency_ms is not None
                else None,
                "max_latency_ms": round(self.max_latency_ms, 2)
                if self.max_latency_ms is not None
                else None,
                "last_latency_ms": round(self.last_latency_ms, 2)
                if self.last_latency_ms is not None
                else None,
                "recent_window_size": self._recent_window,
                "recent_samples": recent_count,
                "recent_error_rate": recent_error_rate,
                "recent_avg_latency_ms": recent_avg_latency,
            }


def create_logger(service_name: str, log_file: str | Path | None = None) -> logging.Logger:
    """Create a logger that emits structured JSON lines to stdout and an optional file."""
    logger = logging.getLogger(service_name)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.handlers.clear()

    formatter = logging.Formatter("%(message)s")

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)
    logger.addHandler(stream_handler)

    if log_file is not None:
        path = Path(log_file)
        path.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(path, encoding="utf-8")
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    return logger


def log_event(
    logger: logging.Logger,
    level: str,
    service: str,
    event: str,
    trace_id: str,
    **fields: Any,
) -> None:
    """Emit a single-line JSON log record with consistent trace and service fields."""
    payload: dict[str, Any] = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": level.upper(),
        "service": service,
        "event": event,
        "trace_id": trace_id,
    }
    payload.update(fields)
    line = json.dumps(payload, sort_keys=False)
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    logger.log(numeric_level, line)
    for handler in logger.handlers:
        handler.flush()


class BaseJSONHandler(BaseHTTPRequestHandler):
    """Base HTTP handler providing JSON request parsing and response serialization."""

    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        """Suppress default stderr HTTP request logs in favor of structured JSON logs."""
        return

    def read_json_body(self) -> tuple[dict[str, Any] | None, str | None]:
        """Parse the HTTP request body as a JSON object."""
        content_length = int(self.headers.get("Content-Length", "0"))
        if content_length == 0:
            return {}, None
        raw = self.rfile.read(content_length)
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return None, f"Invalid JSON body: {exc}"
        if not isinstance(parsed, dict):
            return None, "JSON body must be an object"
        return parsed, None

    def send_json(
        self,
        status_code: int,
        payload: dict[str, Any],
        trace_id: str | None = None,
        latency_ms: float | None = None,
    ) -> bool:
        """Write a JSON response with optional observability headers. Returns False on broken pipe."""
        body = json.dumps(payload, indent=2).encode("utf-8") + b"\n"
        try:
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            if trace_id:
                self.send_header("X-Trace-Id", trace_id)
            if latency_ms is not None:
                self.send_header("X-Latency-Ms", f"{latency_ms:.2f}")
            self.end_headers()
            self.wfile.write(body)
            self.wfile.flush()
            return True
        except (BrokenPipeError, ConnectionResetError):
            return False

