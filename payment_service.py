"""Payment Service: processes payments with configurable latency delay and observability."""

from __future__ import annotations

from http.server import ThreadingHTTPServer
import logging
import os
from pathlib import Path
import threading
import time
import uuid

from observability import BaseJSONHandler, ServiceMetrics, create_logger, log_event

SERVICE_NAME = "payment-service"


class PaymentState:
    """Holds mutable runtime configuration, metrics, and logger for Payment Service."""

    def __init__(self, delay_seconds: float, logger: logging.Logger) -> None:
        self._lock = threading.Lock()
        self._delay_seconds = max(0.0, float(delay_seconds))
        self.metrics = ServiceMetrics()
        self.logger = logger

    def get_delay(self) -> float:
        with self._lock:
            return self._delay_seconds

    def set_delay(self, delay_seconds: float) -> float:
        with self._lock:
            self._delay_seconds = max(0.0, float(delay_seconds))
            return self._delay_seconds


def make_handler(state: PaymentState) -> type[BaseJSONHandler]:
    """Create a request handler class bound to the given PaymentState."""

    class PaymentHandler(BaseJSONHandler):
        def do_GET(self) -> None:
            trace_id = self.headers.get("X-Trace-Id") or str(uuid.uuid4())
            if self.path == "/health":
                self.send_json(
                    200,
                    {
                        "status": "ok",
                        "service": SERVICE_NAME,
                        "delay_seconds": state.get_delay(),
                    },
                    trace_id=trace_id,
                )
                return

            if self.path == "/metrics":
                snapshot = state.metrics.snapshot()
                snapshot["service"] = SERVICE_NAME
                snapshot["configured_delay_seconds"] = state.get_delay()
                self.send_json(200, snapshot, trace_id=trace_id)
                return

            if self.path == "/admin/delay":
                self.send_json(
                    200,
                    {"delay_seconds": state.get_delay()},
                    trace_id=trace_id,
                )
                return

            self.send_json(404, {"error": "Not found"}, trace_id=trace_id)

        def do_POST(self) -> None:
            trace_id = self.headers.get("X-Trace-Id") or str(uuid.uuid4())
            start = time.perf_counter()

            if self.path == "/admin/delay":
                body, err = self.read_json_body()
                if err is not None or body is None:
                    self.send_json(400, {"error": err or "Invalid body"}, trace_id=trace_id)
                    return
                raw_delay = body.get("delay_seconds")
                if not isinstance(raw_delay, (int, float)) or raw_delay < 0:
                    self.send_json(
                        400,
                        {"error": "delay_seconds must be a non-negative number"},
                        trace_id=trace_id,
                    )
                    return
                new_delay = state.set_delay(float(raw_delay))
                log_event(
                    state.logger,
                    "INFO",
                    SERVICE_NAME,
                    "delay_updated",
                    trace_id,
                    delay_seconds=new_delay,
                )
                self.send_json(
                    200,
                    {"status": "updated", "delay_seconds": new_delay},
                    trace_id=trace_id,
                )
                return

            if self.path != "/pay":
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
                    "payment_invalid_request",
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
            amount = body.get("amount")
            if not isinstance(amount, (int, float)) or amount <= 0:
                latency_ms = (time.perf_counter() - start) * 1000.0
                state.metrics.record(success=False, latency_ms=latency_ms)
                error_msg = "amount must be a positive number"
                log_event(
                    state.logger,
                    "ERROR",
                    SERVICE_NAME,
                    "payment_validation_failed",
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

            delay_seconds = state.get_delay()
            log_event(
                state.logger,
                "INFO",
                SERVICE_NAME,
                "payment_request_received",
                trace_id,
                method="POST",
                path=self.path,
                order_id=order_id,
                amount=amount,
                delay_seconds=delay_seconds,
            )

            if delay_seconds > 0:
                time.sleep(delay_seconds)

            transaction_id = f"txn-{uuid.uuid4().hex[:10]}"
            latency_ms = (time.perf_counter() - start) * 1000.0
            payload = {
                "status": "approved",
                "service": SERVICE_NAME,
                "trace_id": trace_id,
                "order_id": order_id,
                "amount": amount,
                "transaction_id": transaction_id,
                "latency_ms": round(latency_ms, 2),
            }

            delivered = self.send_json(200, payload, trace_id=trace_id, latency_ms=latency_ms)
            if not delivered:
                state.metrics.record(success=False, latency_ms=latency_ms)
                log_event(
                    state.logger,
                    "ERROR",
                    SERVICE_NAME,
                    "payment_client_disconnected",
                    trace_id,
                    method="POST",
                    path=self.path,
                    order_id=order_id,
                    amount=amount,
                    transaction_id=transaction_id,
                    status_code=499,
                    latency_ms=round(latency_ms, 2),
                    error="Upstream client closed connection before response (likely timeout)",
                )
                return

            state.metrics.record(success=True, latency_ms=latency_ms)
            log_event(
                state.logger,
                "INFO",
                SERVICE_NAME,
                "payment_processed",
                trace_id,
                method="POST",
                path=self.path,
                order_id=order_id,
                amount=amount,
                transaction_id=transaction_id,
                status_code=200,
                latency_ms=round(latency_ms, 2),
                outcome="success",
            )

    return PaymentHandler


def create_server(
    host: str = "127.0.0.1",
    port: int = 8002,
    delay_seconds: float = 0.0,
    log_file: str | Path | None = None,
) -> tuple[ThreadingHTTPServer, PaymentState]:
    """Instantiate the Payment Service HTTP server and its shared state."""
    logger = create_logger(SERVICE_NAME, log_file=log_file)
    state = PaymentState(delay_seconds=delay_seconds, logger=logger)
    server = ThreadingHTTPServer((host, port), make_handler(state))
    return server, state


def main() -> None:
    host = os.environ.get("PAYMENT_HOST", "127.0.0.1")
    port = int(os.environ.get("PAYMENT_PORT", "8002"))
    delay_seconds = float(os.environ.get("PAYMENT_DELAY_SEC", "0.0"))
    log_dir = os.environ.get("LOG_DIR", "logs")
    log_file = Path(log_dir) / "payment.log" if log_dir else None

    server, state = create_server(
        host=host,
        port=port,
        delay_seconds=delay_seconds,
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
        delay_seconds=state.get_delay(),
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()

