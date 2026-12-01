"""Automated tests for Checkout -> Payment observability, timeout failure, and recovery."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request

import checkout_service
import payment_service


def http_json(
    method: str,
    url: str,
    payload: dict | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 5.0,
) -> tuple[int, dict[str, str], dict]:
    """Perform an HTTP request and return (status_code, lower_headers, parsed_json)."""
    req_headers = dict(headers or {})
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        req_headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=data, method=method, headers=req_headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            return resp.status, resp_headers, json.loads(raw)
    except urllib.error.HTTPError as exc:
        with exc:
            raw = exc.read().decode("utf-8")
            resp_headers = {k.lower(): v for k, v in exc.headers.items()}
            return exc.code, resp_headers, json.loads(raw)


def read_log_entries(path: Path) -> list[dict]:
    """Read newline-delimited JSON log entries from a log file."""
    if not path.exists():
        return []
    entries = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line:
            entries.append(json.loads(line))
    return entries


class DistributedObservabilityTest(unittest.TestCase):
    """End-to-end verification of logging, metrics, tracing, failure, and recovery."""

    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        log_dir = Path(self.temp_dir.name)
        self.payment_log = log_dir / "payment.log"
        self.checkout_log = log_dir / "checkout.log"

        self.payment_server, _ = payment_service.create_server(
            host="127.0.0.1",
            port=0,
            delay_seconds=0.0,
            log_file=self.payment_log,
        )
        self.payment_thread = threading.Thread(
            target=self.payment_server.serve_forever, daemon=True
        )
        self.payment_thread.start()

        payment_port = self.payment_server.server_port
        self.payment_base = f"http://127.0.0.1:{payment_port}"

        self.checkout_server, _ = checkout_service.create_server(
            host="127.0.0.1",
            port=0,
            payment_url=f"{self.payment_base}/pay",
            payment_timeout_seconds=0.2,
            log_file=self.checkout_log,
        )
        self.checkout_thread = threading.Thread(
            target=self.checkout_server.serve_forever, daemon=True
        )
        self.checkout_thread.start()
        self.checkout_base = f"http://127.0.0.1:{self.checkout_server.server_port}"

    def tearDown(self) -> None:
        self.checkout_server.shutdown()
        self.checkout_server.server_close()
        self.payment_server.shutdown()
        self.payment_server.server_close()
        self.temp_dir.cleanup()

    def test_baseline_failure_and_recovery_lifecycle(self) -> None:
        # 1. Baseline successful request with shared trace ID
        custom_trace = "trace-baseline-001"
        status, headers, body = http_json(
            "POST",
            f"{self.checkout_base}/checkout",
            payload={"order_id": "ord-101", "item": "keyboard", "amount": 99.5},
            headers={"X-Trace-Id": custom_trace},
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["status"], "completed")
        self.assertEqual(body["trace_id"], custom_trace)
        self.assertEqual(headers.get("x-trace-id"), custom_trace)
        self.assertEqual(body["payment"]["trace_id"], custom_trace)

        _, _, c_metrics = http_json("GET", f"{self.checkout_base}/metrics")
        _, _, p_metrics = http_json("GET", f"{self.payment_base}/metrics")
        self.assertEqual(c_metrics["total_requests"], 1)
        self.assertEqual(c_metrics["success_count"], 1)
        self.assertEqual(c_metrics["failure_count"], 0)
        self.assertEqual(c_metrics["error_rate"], 0.0)
        self.assertEqual(p_metrics["success_count"], 1)

        checkout_traces = {
            e["trace_id"]: e
            for e in read_log_entries(self.checkout_log)
            if e["trace_id"] == custom_trace
        }
        payment_traces = {
            e["trace_id"]: e
            for e in read_log_entries(self.payment_log)
            if e["trace_id"] == custom_trace
        }
        self.assertIn(custom_trace, checkout_traces)
        self.assertIn(custom_trace, payment_traces)

        # 2. Failure test: inject Payment delay (0.5s) > Checkout timeout (0.2s)
        status, _, delay_resp = http_json(
            "POST",
            f"{self.payment_base}/admin/delay",
            payload={"delay_seconds": 0.5},
        )
        self.assertEqual(status, 200)
        self.assertEqual(delay_resp["delay_seconds"], 0.5)

        fail_trace = "trace-timeout-002"
        status, fail_headers, fail_body = http_json(
            "POST",
            f"{self.checkout_base}/checkout",
            payload={"order_id": "ord-102", "item": "monitor", "amount": 250.0},
            headers={"X-Trace-Id": fail_trace},
        )
        self.assertEqual(status, 504)
        self.assertEqual(fail_body["status"], "failed")
        self.assertEqual(fail_body["trace_id"], fail_trace)
        self.assertEqual(fail_headers.get("x-trace-id"), fail_trace)
        self.assertIn("timed out", fail_body["error"].lower())

        # Checkout service remains running
        health_status, _, health_body = http_json("GET", f"{self.checkout_base}/health")
        self.assertEqual(health_status, 200)
        self.assertEqual(health_body["status"], "ok")

        _, _, fail_metrics = http_json("GET", f"{self.checkout_base}/metrics")
        self.assertEqual(fail_metrics["total_requests"], 2)
        self.assertEqual(fail_metrics["failure_count"], 1)
        self.assertEqual(fail_metrics["timeout_count"], 1)
        self.assertEqual(fail_metrics["error_rate"], 0.5)
        failure_error_rate = fail_metrics["error_rate"]

        # Wait for Payment's 0.5s delayed worker to finish and emit its disconnected log
        time.sleep(0.45)
        checkout_fail_events = [
            e["event"]
            for e in read_log_entries(self.checkout_log)
            if e["trace_id"] == fail_trace
        ]
        payment_fail_entries = [
            e
            for e in read_log_entries(self.payment_log)
            if e["trace_id"] == fail_trace
        ]
        payment_fail_events = [e["event"] for e in payment_fail_entries]
        self.assertEqual(
            checkout_fail_events, ["checkout_started", "checkout_payment_timeout"]
        )
        self.assertEqual(payment_fail_events[0], "payment_request_received")
        self.assertIn(
            payment_fail_events[1],
            ("payment_processed", "payment_client_disconnected"),
        )
        self.assertGreaterEqual(payment_fail_entries[1]["latency_ms"], 450.0)

        # 3. Recovery: remove Payment delay
        status, _, _ = http_json(
            "POST",
            f"{self.payment_base}/admin/delay",
            payload={"delay_seconds": 0.0},
        )
        self.assertEqual(status, 200)

        for idx in range(5):
            ok_status, _, ok_body = http_json(
                "POST",
                f"{self.checkout_base}/checkout",
                payload={"order_id": f"ord-20{idx}", "item": "mouse", "amount": 25.0},
            )
            self.assertEqual(ok_status, 200)
            self.assertEqual(ok_body["status"], "completed")

        _, _, rec_metrics = http_json("GET", f"{self.checkout_base}/metrics")
        self.assertEqual(rec_metrics["total_requests"], 7)
        self.assertEqual(rec_metrics["success_count"], 6)
        self.assertEqual(rec_metrics["failure_count"], 1)
        self.assertLess(rec_metrics["error_rate"], failure_error_rate)
        self.assertEqual(rec_metrics["recent_error_rate"], 0.0)
        self.assertLess(rec_metrics["recent_avg_latency_ms"], 100.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
