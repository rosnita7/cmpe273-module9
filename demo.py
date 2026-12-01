"""End-to-end demonstration script for Checkout -> Payment observability, failure, and recovery."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request

CHECKOUT_URL = "http://127.0.0.1:8001"
PAYMENT_URL = "http://127.0.0.1:8002"
LOG_DIR = Path("logs")


def http_json(
    method: str,
    url: str,
    payload: dict | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 5.0,
) -> tuple[int, dict]:
    req_headers = dict(headers or {})
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        req_headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=data, method=method, headers=req_headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        with exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))


def wait_for_health(url: str, attempts: int = 30) -> None:
    for _ in range(attempts):
        try:
            status, _ = http_json("GET", f"{url}/health", timeout=0.5)
            if status == 200:
                return
        except Exception:
            time.sleep(0.1)
    raise RuntimeError(f"Service did not become healthy at {url}")


def print_header(title: str) -> None:
    print(f"\n{'=' * 72}")
    print(title)
    print("=" * 72)


def show_trace_logs(trace_id: str) -> None:
    print(f"\n--- Correlated Logs for trace_id={trace_id} ---")
    for label, log_path in [
        ("checkout-service", LOG_DIR / "checkout.log"),
        ("payment-service", LOG_DIR / "payment.log"),
    ]:
        print(f"[{label}]")
        if not log_path.exists():
            print("  (log file missing)")
            continue
        for line in log_path.read_text(encoding="utf-8").splitlines():
            if trace_id in line:
                print(f"  {line}")


def main() -> None:
    if LOG_DIR.exists():
        shutil.rmtree(LOG_DIR)
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    env["LOG_DIR"] = str(LOG_DIR)
    env["PAYMENT_TIMEOUT_SEC"] = "1.0"
    env["PAYMENT_DELAY_SEC"] = "0.0"

    payment_proc = subprocess.Popen(
        [sys.executable, "payment_service.py"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    checkout_proc = subprocess.Popen(
        [sys.executable, "checkout_service.py"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    try:
        wait_for_health(PAYMENT_URL)
        wait_for_health(CHECKOUT_URL)

        # Phase 1: Normal / Baseline
        print_header("PHASE 1: BASELINE (Payment delay=0.0s, Checkout timeout=1.0s)")
        baseline_trace = "trace-ok-1001"
        for i in range(1, 3):
            trace_id = baseline_trace if i == 1 else f"trace-ok-100{i}"
            status, body = http_json(
                "POST",
                f"{CHECKOUT_URL}/checkout",
                payload={"order_id": f"ord-10{i}", "item": "usb-c-hub", "amount": 49.99},
                headers={"X-Trace-Id": trace_id},
            )
            print(f"POST /checkout #{i} -> HTTP {status}")
            print(json.dumps(body, indent=2))

        _, baseline_metrics = http_json("GET", f"{CHECKOUT_URL}/metrics")
        print("\nCheckout /metrics after Phase 1:")
        print(json.dumps(baseline_metrics, indent=2))
        show_trace_logs(baseline_trace)

        # Phase 2: Failure Test
        print_header("PHASE 2: FAILURE TEST (Inject Payment delay=3.0s > Checkout timeout=1.0s)")
        status, delay_body = http_json(
            "POST",
            f"{PAYMENT_URL}/admin/delay",
            payload={"delay_seconds": 3.0},
        )
        print(f"POST /admin/delay -> HTTP {status}: {json.dumps(delay_body)}")

        fail_trace = "trace-fail-2001"
        for idx, tid in enumerate([fail_trace, "trace-fail-2002"], start=1):
            status, fail_body = http_json(
                "POST",
                f"{CHECKOUT_URL}/checkout",
                payload={"order_id": f"ord-20{idx}", "item": "ssd-1tb", "amount": 129.0},
                headers={"X-Trace-Id": tid},
                timeout=5.0,
            )
            print(f"POST /checkout failure #{idx} -> HTTP {status}")
            print(json.dumps(fail_body, indent=2))

        health_status, health_body = http_json("GET", f"{CHECKOUT_URL}/health")
        print(f"\nCheckout /health (service still running) -> HTTP {health_status}: {json.dumps(health_body)}")

        _, failure_metrics = http_json("GET", f"{CHECKOUT_URL}/metrics")
        print("\nCheckout /metrics during failure:")
        print(json.dumps(failure_metrics, indent=2))

        # Wait so Payment Service's 3.0s delayed handler finishes and writes its trace log
        time.sleep(2.2)
        show_trace_logs(fail_trace)

        # Phase 3: Recovery
        print_header("PHASE 3: RECOVERY (Remove Payment delay -> 0.0s)")
        status, delay_reset = http_json(
            "POST",
            f"{PAYMENT_URL}/admin/delay",
            payload={"delay_seconds": 0.0},
        )
        print(f"POST /admin/delay -> HTTP {status}: {json.dumps(delay_reset)}")

        for i in range(1, 6):
            trace_id = f"trace-rec-300{i}"
            status, rec_body = http_json(
                "POST",
                f"{CHECKOUT_URL}/checkout",
                payload={"order_id": f"ord-30{i}", "item": "webcam", "amount": 79.0},
                headers={"X-Trace-Id": trace_id},
            )
            print(
                f"POST /checkout recovery #{i} -> HTTP {status}, "
                f"status={rec_body['status']}, latency_ms={rec_body['latency_ms']}, "
                f"trace_id={rec_body['trace_id']}"
            )

        _, recovery_metrics = http_json("GET", f"{CHECKOUT_URL}/metrics")
        print("\nCheckout /metrics after Recovery:")
        print(json.dumps(recovery_metrics, indent=2))

        _, payment_metrics = http_json("GET", f"{PAYMENT_URL}/metrics")
        print("\nPayment /metrics after Recovery:")
        print(json.dumps(payment_metrics, indent=2))
    finally:
        checkout_proc.terminate()
        payment_proc.terminate()
        checkout_proc.wait(timeout=5)
        payment_proc.wait(timeout=5)


if __name__ == "__main__":
    main()
