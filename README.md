# Distributed Checkout & Payment Observability Lab

A lightweight two-service Python application (`checkout-service` and `payment-service`) built with the Python standard library to demonstrate **structured request logs**, **latency and success/failure metrics**, and **cross-service trace ID propagation** across normal operation, timeout failure, and recovery.

---

## Architecture

```mermaid
flowchart LR
    Client["Client (curl / demo.py)"] -->|"POST /checkout\nX-Trace-Id"| Checkout["Checkout Service\n127.0.0.1:8001\n(timeout: 1.0s)"]
    Checkout -->|"POST /pay\nX-Trace-Id"| Payment["Payment Service\n127.0.0.1:8002\n(configurable delay)"]
    Checkout -->|"writes"| CLog["logs/checkout.log\n+ /metrics, /health"]
    Payment -->|"writes"| PLog["logs/payment.log\n+ /metrics, /health, /admin/delay"]
```

### Project Files
- [checkout_service.py](checkout_service.py) — Receives `POST /checkout`, propagates/generates `X-Trace-Id`, calls Payment Service with `PAYMENT_TIMEOUT_SEC` (default `1.0s`), records metrics, and logs JSON events.
- [payment_service.py](payment_service.py) — Receives `POST /pay`, reads `X-Trace-Id`, supports configurable latency via `PAYMENT_DELAY_SEC` or `POST /admin/delay`, records metrics, and logs JSON events.
- [observability.py](observability.py) — Shared thread-safe `ServiceMetrics`, structured JSON logger, and base HTTP/JSON handler.
- [demo.py](demo.py) — Runs the full Baseline → Failure → Recovery lifecycle end-to-end and prints responses, metrics, and correlated logs.
- [test_app.py](test_app.py) — Automated `unittest` suite verifying tracing, timeout handling, service survival, and recovery.

---

## Running Both Services

Requires **Python 3.10+** (tested on Python 3.14.0; no external dependencies required).

### Option A: Run Manually in Two Terminals

**Terminal 1 — Start Payment Service (port 8002):**
```bash
python3 payment_service.py
```

**Terminal 2 — Start Checkout Service (port 8001, 1.0s timeout):**
```bash
PAYMENT_TIMEOUT_SEC=1.0 python3 checkout_service.py
```

### Option B: Run the Automated Demo or Tests

```bash
# Run automated end-to-end demonstration (Baseline -> Failure -> Recovery)
python3 demo.py

# Run automated unit tests
python3 -m unittest -v test_app.py
```

---

## 1. Example of a Successful Request (Baseline)

Send a `POST /checkout` request with a shared `X-Trace-Id` header:

```bash
curl -i -X POST http://127.0.0.1:8001/checkout \
  -H "Content-Type: application/json" \
  -H "X-Trace-Id: trace-ok-1001" \
  -d '{"order_id": "ord-101", "item": "usb-c-hub", "amount": 49.99}'
```

**Response (`HTTP 200`):**
```json
{
  "status": "completed",
  "service": "checkout-service",
  "trace_id": "trace-ok-1001",
  "order_id": "ord-101",
  "item": "usb-c-hub",
  "amount": 49.99,
  "payment": {
    "status": "approved",
    "service": "payment-service",
    "trace_id": "trace-ok-1001",
    "order_id": "ord-101",
    "amount": 49.99,
    "transaction_id": "txn-21dcf62a71",
    "latency_ms": 0.14
  },
  "latency_ms": 12.75
}
```

**Checkout Metrics after Baseline (`GET /metrics`):**
```json
{
  "total_requests": 2,
  "success_count": 2,
  "failure_count": 0,
  "timeout_count": 0,
  "error_rate": 0.0,
  "avg_latency_ms": 7.21,
  "min_latency_ms": 1.67,
  "max_latency_ms": 12.75,
  "last_latency_ms": 1.67,
  "recent_window_size": 5,
  "recent_samples": 2,
  "recent_error_rate": 0.0,
  "recent_avg_latency_ms": 7.21,
  "service": "checkout-service",
  "payment_timeout_seconds": 1.0
}
```

**Correlated Logs (`trace-ok-1001` across both services):**
```json
[checkout-service]
  {"timestamp": "2026-12-01T05:33:59.332199+00:00", "level": "INFO", "service": "checkout-service", "event": "checkout_started", "trace_id": "trace-ok-1001", "method": "POST", "path": "/checkout", "order_id": "ord-101", "item": "usb-c-hub", "amount": 49.99, "payment_url": "http://127.0.0.1:8002/pay", "timeout_seconds": 1.0}
  {"timestamp": "2026-12-01T05:33:59.344945+00:00", "level": "INFO", "service": "checkout-service", "event": "checkout_completed", "trace_id": "trace-ok-1001", "method": "POST", "path": "/checkout", "order_id": "ord-101", "item": "usb-c-hub", "amount": 49.99, "payment_status": 200, "transaction_id": "txn-21dcf62a71", "status_code": 200, "latency_ms": 12.75, "outcome": "success"}
[payment-service]
  {"timestamp": "2026-12-01T05:33:59.344559+00:00", "level": "INFO", "service": "payment-service", "event": "payment_request_received", "trace_id": "trace-ok-1001", "method": "POST", "path": "/pay", "order_id": "ord-101", "amount": 49.99, "delay_seconds": 0.0}
  {"timestamp": "2026-12-01T05:33:59.344741+00:00", "level": "INFO", "service": "payment-service", "event": "payment_processed", "trace_id": "trace-ok-1001", "method": "POST", "path": "/pay", "order_id": "ord-101", "amount": 49.99, "transaction_id": "txn-21dcf62a71", "status_code": 200, "latency_ms": 0.14, "outcome": "success"}
```

---

## 2. Failure Test Evidence (Payment Delay > Checkout Timeout)

Inject a `3.0s` delay into Payment Service (longer than Checkout Service's `1.0s` timeout) using `/admin/delay` (or by starting Payment Service with `PAYMENT_DELAY_SEC=3.0`):

```bash
curl -X POST http://127.0.0.1:8002/admin/delay \
  -H "Content-Type: application/json" \
  -d '{"delay_seconds": 3.0}'

curl -i -X POST http://127.0.0.1:8001/checkout \
  -H "Content-Type: application/json" \
  -H "X-Trace-Id: trace-fail-2001" \
  -d '{"order_id": "ord-201", "item": "ssd-1tb", "amount": 129.0}'
```

**Timeout Response (`HTTP 504 Gateway Timeout`):**
```json
{
  "status": "failed",
  "service": "checkout-service",
  "trace_id": "trace-fail-2001",
  "order_id": "ord-201",
  "error": "Payment service timed out after 1.0s",
  "latency_ms": 1002.4
}
```

**Service Health Check (`GET /health` confirms Checkout remains running):**
```json
HTTP 200: {"status": "ok", "service": "checkout-service", "payment_url": "http://127.0.0.1:8002/pay", "payment_timeout_seconds": 1.0}
```

### Failure Metrics (`GET /metrics` on Checkout Service)
After two failed checkout calls during the 3.0s delay:
```json
{
  "total_requests": 4,
  "success_count": 2,
  "failure_count": 2,
  "timeout_count": 2,
  "error_rate": 0.5,
  "avg_latency_ms": 505.39,
  "min_latency_ms": 1.67,
  "max_latency_ms": 1004.75,
  "last_latency_ms": 1004.75,
  "recent_window_size": 5,
  "recent_samples": 4,
  "recent_error_rate": 0.5,
  "recent_avg_latency_ms": 505.39,
  "service": "checkout-service",
  "payment_timeout_seconds": 1.0
}
```

### Cross-Service Trace Logs (`trace_id=trace-fail-2001`)
Following `trace-fail-2001` across both `logs/checkout.log` and `logs/payment.log` shows Checkout timing out at `1002.4 ms` while Payment had `delay_seconds: 3.0` and completed at `3002.41 ms`:

```json
[checkout-service]
  {"timestamp": "2026-12-01T05:33:59.354164+00:00", "level": "INFO", "service": "checkout-service", "event": "checkout_started", "trace_id": "trace-fail-2001", "method": "POST", "path": "/checkout", "order_id": "ord-201", "item": "ssd-1tb", "amount": 129.0, "payment_url": "http://127.0.0.1:8002/pay", "timeout_seconds": 1.0}
  {"timestamp": "2026-12-01T05:34:00.356559+00:00", "level": "ERROR", "service": "checkout-service", "event": "checkout_payment_timeout", "trace_id": "trace-fail-2001", "method": "POST", "path": "/checkout", "order_id": "ord-201", "amount": 129.0, "status_code": 504, "latency_ms": 1002.4, "timeout_seconds": 1.0, "outcome": "failure", "error": "Payment service timed out after 1.0s"}
[payment-service]
  {"timestamp": "2026-12-01T05:33:59.355493+00:00", "level": "INFO", "service": "payment-service", "event": "payment_request_received", "trace_id": "trace-fail-2001", "method": "POST", "path": "/pay", "order_id": "ord-201", "amount": 129.0, "delay_seconds": 3.0}
  {"timestamp": "2026-12-01T05:34:02.357980+00:00", "level": "INFO", "service": "payment-service", "event": "payment_processed", "trace_id": "trace-fail-2001", "method": "POST", "path": "/pay", "order_id": "ord-201", "amount": 129.0, "transaction_id": "txn-d847274d52", "status_code": 200, "latency_ms": 3002.41, "outcome": "success"}
```

---

## 3. Recovery Evidence

Remove the Payment Service delay:

```bash
curl -X POST http://127.0.0.1:8002/admin/delay \
  -H "Content-Type: application/json" \
  -d '{"delay_seconds": 0.0}'
```

Subsequent requests succeed immediately (`HTTP 200`, ~2–3 ms latency):

```text
POST /checkout recovery #1 -> HTTP 200, status=completed, latency_ms=2.38, trace_id=trace-rec-3001
POST /checkout recovery #2 -> HTTP 200, status=completed, latency_ms=2.92, trace_id=trace-rec-3002
POST /checkout recovery #3 -> HTTP 200, status=completed, latency_ms=2.28, trace_id=trace-rec-3003
POST /checkout recovery #4 -> HTTP 200, status=completed, latency_ms=2.3, trace_id=trace-rec-3004
POST /checkout recovery #5 -> HTTP 200, status=completed, latency_ms=2.59, trace_id=trace-rec-3005
```

**Checkout Metrics after Recovery (`GET /metrics`):**
```json
{
  "total_requests": 9,
  "success_count": 7,
  "failure_count": 2,
  "timeout_count": 2,
  "error_rate": 0.2222,
  "avg_latency_ms": 226.01,
  "min_latency_ms": 1.67,
  "max_latency_ms": 1004.75,
  "last_latency_ms": 2.59,
  "recent_window_size": 5,
  "recent_samples": 5,
  "recent_error_rate": 0.0,
  "recent_avg_latency_ms": 2.5,
  "service": "checkout-service",
  "payment_timeout_seconds": 1.0
}
```

| Phase | Total Requests | Success / Failure | Cumulative Error Rate | Recent Error Rate (last 5) | Recent Avg Latency |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1. Baseline | 2 | 2 / 0 | 0.0000 | 0.0000 | 7.21 ms |
| 2. Failure (3.0s delay) | 4 | 2 / 2 | 0.5000 | 0.5000 | 505.39 ms (1002–1005 ms per failed call) |
| 3. Recovery (0.0s delay) | 9 | 7 / 2 | 0.2222 | 0.0000 | 2.50 ms |

---

## Automated Test Output

```text
$ python3 -m unittest -v test_app.py
test_baseline_failure_and_recovery_lifecycle (test_app.DistributedObservabilityTest.test_baseline_failure_and_recovery_lifecycle) ... ok

----------------------------------------------------------------------
Ran 1 test in 1.727s

OK
```

---

## Reflection

Metrics act as the first-line health signal by immediately revealing spikes in error rate (`0.0` to `0.5`), timeout counts, and request latency (`~7 ms` to `~1004 ms`) when a downstream dependency degrades, as well as confirming recovery once latency and error rates return to normal. Distributed trace IDs connect an individual failing request across process boundaries so engineers can follow a single transaction from the Checkout Service timeout (`504`) directly to the corresponding request inside the Payment Service. Structured logs then supply the granular context for that trace—such as exact timestamps, `timeout_seconds`, and `delay_seconds`—making it clear that Checkout aborted at 1.0s because Payment was artificially delayed for 3.0s rather than crashing or rejecting the request. Together, metrics tell you *that* and *when* something is wrong, traces show *where* along the call path the problem occurred, and logs explain *why* it happened.

