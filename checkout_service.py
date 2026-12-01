"""Checkout Service: orchestrates order checkout by calling Payment Service with tracing."""

from __future__ import annotations

from http.server import ThreadingHTTPServer
import json
import logging
import os
from pathlib import Path
import socket
import time
import urllib.error
import urllib.request
import uuid

from observability import BaseJSONHandler, ServiceMetrics, create_logger, log_event

SERVICE_NAME = "checkout-service"


class CheckoutState:
    """Holds configuration, metrics, and logger for Checkout Service."""

    def __init__(
        self,
        payment_url: str,
        payment_timeout_seconds: float,
        logger: logging.Logger,
    ) -> None:
        self.payment_url = payment_url
        self.payment_timeout_seconds = max(0.05, float(payment_timeout_seconds))
        self.metrics = ServiceMetrics()
        self.logger = logger


def _is_timeout_error(exc: BaseException) -> bool:
    """Return True if an exception from urllib/socket represents a request timeout."""
    if isinstance(exc, (TimeoutError, socket.timeout)):
        return True
    if isinstance(exc, urllib.error.URLError) and isinstance(
        exc.reason, (TimeoutError, socket.timeout)
    ):
        return True
    return "timed out" in str(exc).lower()


def make_handler(state: CheckoutState) -> type[BaseJSONHandler]:
    """Create a request handler class bound to the given CheckoutState."""

    class CheckoutHandler(BaseJSONHandler):
        def do_GET(self) -> None:
            trace_id = self.headers.get("X-Trace-Id") or str(uuid.uuid4())
            if self.path == "/health":
                self.send_json(
                    200,
                    {
                        "status": "ok",
                        "service": SERVICE_NAME,
                        "payment_url": state.payment_url,
                        "payment_timeout_seconds": state.payment_timeout_seconds,
                    },
                    trace_id=trace_id,
                )
                return

            if self.path == "/metrics":
                snapshot = state.metrics.snapshot()
                snapshot["service"] = SERVICE_NAME
                snapshot["payment_timeout_seconds"] = state.payment_timeout_seconds
                self.send_json(200, snapshot, trace_id=trace_id)
                return

            self.send_json(404, {"error": "Not found"}, trace_id=trace_id)

        def do_POST(self) -> None:
            trace_id = self.headers.get("X-Trace-Id") or str(uuid.uuid4())
            start = time.perf_counter()

            if self.path != "/checkout":
                self.send_json(404, {"error": "Not found"}, trace_id=trace_id)
                return

            body, err = self.read_json_body()
            if err is not None or body is None:
                latency_ms = (time.perf_counter() - start) * 1000.0
                state.metrics.record(success=False, latency_ms=latency_ms)
                log_event(
                    state.logger,
                    "ERROR",
                    SERVICE_NAME,
                    "checkout_invalid_request",
                    trace_id,
                    method="POST",
                    path=self.path,
                    status_code=400,
                    latency_ms=round(latency_ms, 2),
                    error=err,
                )
                self.send_json(
                    400,
                    {"status": "failed", "error": err, "trace_id": trace_id},
                    trace_id=trace_id,
                    latency_ms=latency_ms,
                )
                return

            order_id = str(body.get("order_id") or f"ord-{uuid.uuid4().hex[:8]}")
            item = str(body.get("item") or "standard-item")
            amount = body.get("amount")
            if not isinstance(amount, (int, float)) or amount <= 0:
                latency_ms = (time.perf_counter() - start) * 1000.0
                state.metrics.record(success=False, latency_ms=latency_ms)
                error_msg = "amount must be a positive number"
                log_event(
                    state.logger,
                    "ERROR",
                    SERVICE_NAME,
                    "checkout_validation_failed",
                    trace_id,
                    method="POST",
                    path=self.path,
                    order_id=order_id,
                    status_code=400,
                    latency_ms=round(latency_ms, 2),
                    error=error_msg,
                )
                self.send_json(
                    400,
                    {
                        "status": "failed",
                        "order_id": order_id,
                        "error": error_msg,
                        "trace_id": trace_id,
                    },
                    trace_id=trace_id,
                    latency_ms=latency_ms,
                )
                return

            log_event(
                state.logger,
                "INFO",
                SERVICE_NAME,
                "checkout_started",
                trace_id,
                method="POST",
                path=self.path,
                order_id=order_id,
                item=item,
                amount=amount,
                payment_url=state.payment_url,
                timeout_seconds=state.payment_timeout_seconds,
            )

            payment_payload = json.dumps(
                {"order_id": order_id, "amount": amount}
            ).encode("utf-8")
            req = urllib.request.Request(
                state.payment_url,
                data=payment_payload,
                method="POST",
                headers={
                    "Content-Type": "application/json",
                    "X-Trace-Id": trace_id,
                },
            )

            try:
                with urllib.request.urlopen(
                    req, timeout=state.payment_timeout_seconds
                ) as resp:
                    payment_body = json.loads(resp.read().decode("utf-8"))
                    payment_status = resp.status
            except urllib.error.HTTPError as exc:
                latency_ms = (time.perf_counter() - start) * 1000.0
                err_detail = exc.read().decode("utf-8", errors="replace")
                state.metrics.record(success=False, latency_ms=latency_ms)
                log_event(
                    state.logger,
                    "ERROR",
                    SERVICE_NAME,
                    "checkout_payment_rejected",
                    trace_id,
                    method="POST",
                    path=self.path,
                    order_id=order_id,
                    amount=amount,
                    upstream_status=exc.code,
                    status_code=502,
                    latency_ms=round(latency_ms, 2),
                    outcome="failure",
                    error=err_detail,
                )
                self.send_json(
                    502,
                    {
                        "status": "failed",
                        "service": SERVICE_NAME,
                        "trace_id": trace_id,
                        "order_id": order_id,
                        "error": f"Payment service returned HTTP {exc.code}",
                        "latency_ms": round(latency_ms, 2),
                    },
                    trace_id=trace_id,
                    latency_ms=latency_ms,
                )
                return
            except Exception as exc:  # noqa: BLE001
                latency_ms = (time.perf_counter() - start) * 1000.0
                is_timeout = _is_timeout_error(exc)
                state.metrics.record(
                    success=False, latency_ms=latency_ms, is_timeout=is_timeout
                )
                if is_timeout:
                    status_code = 504
                    event_name = "checkout_payment_timeout"
                    error_msg = (
                        f"Payment service timed out after "
                        f"{state.payment_timeout_seconds}s"
                    )
                else:
                    status_code = 502
                    event_name = "checkout_payment_unreachable"
                    error_msg = f"Payment service call failed: {exc}"

                log_event(
                    state.logger,
                    "ERROR",
                    SERVICE_NAME,
                    event_name,
                    trace_id,
                    method="POST",
                    path=self.path,
                    order_id=order_id,
                    amount=amount,
                    status_code=status_code,
                    latency_ms=round(latency_ms, 2),
                    timeout_seconds=state.payment_timeout_seconds,
                    outcome="failure",
                    error=error_msg,
                )
                self.send_json(
                    status_code,
                    {
                        "status": "failed",
                        "service": SERVICE_NAME,
                        "trace_id": trace_id,
                        "order_id": order_id,
                        "error": error_msg,
                        "latency_ms": round(latency_ms, 2),
                    },
                    trace_id=trace_id,
                    latency_ms=latency_ms,
                )
                return

            latency_ms = (time.perf_counter() - start) * 1000.0
            state.metrics.record(success=True, latency_ms=latency_ms)
            log_event(
                state.logger,
                "INFO",
                SERVICE_NAME,
                "checkout_completed",
                trace_id,
                method="POST",
                path=self.path,
                order_id=order_id,
                item=item,
                amount=amount,
                payment_status=payment_status,
                transaction_id=payment_body.get("transaction_id"),
                status_code=200,
                latency_ms=round(latency_ms, 2),
                outcome="success",
            )
            self.send_json(
                200,
                {
                    "status": "completed",
                    "service": SERVICE_NAME,
                    "trace_id": trace_id,
                    "order_id": order_id,
                    "item": item,
                    "amount": amount,
                    "payment": payment_body,
                    "latency_ms": round(latency_ms, 2),
                },
                trace_id=trace_id,
                latency_ms=latency_ms,
            )

    return CheckoutHandler


def create_server(
    host: str = "127.0.0.1",
    port: int = 8001,
    payment_url: str = "http://127.0.0.1:8002/pay",
    payment_timeout_seconds: float = 1.0,
    log_file: str | Path | None = None,
) -> tuple[ThreadingHTTPServer, CheckoutState]:
    """Instantiate the Checkout Service HTTP server and its shared state."""
    logger = create_logger(SERVICE_NAME, log_file=log_file)
    state = CheckoutState(
        payment_url=payment_url,
        payment_timeout_seconds=payment_timeout_seconds,
        logger=logger,
    )
    server = ThreadingHTTPServer((host, port), make_handler(state))
    return server, state


def main() -> None:
    host = os.environ.get("CHECKOUT_HOST", "127.0.0.1")
    port = int(os.environ.get("CHECKOUT_PORT", "8001"))
    payment_url = os.environ.get("PAYMENT_URL", "http://127.0.0.1:8002/pay")
    payment_timeout_seconds = float(os.environ.get("PAYMENT_TIMEOUT_SEC", "1.0"))
    log_dir = os.environ.get("LOG_DIR", "logs")
    log_file = Path(log_dir) / "checkout.log" if log_dir else None

    server, state = create_server(
        host=host,
        port=port,
        payment_url=payment_url,
        payment_timeout_seconds=payment_timeout_seconds,
        log_file=log_file,
    )
    log_event(
        state.logger,
        "INFO",
        SERVICE_NAME,
        "service_started",
        "startup",
        host=host,
        port=server.server_port,
        payment_url=state.payment_url,
        payment_timeout_seconds=state.payment_timeout_seconds,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()

