#!/usr/bin/env python3
"""End-to-end check of the blocked-send behaviour against a live harness API.

Run the API through ``scripts/blocked_send_demo_api.py`` (locally or via the
compose profile ``blocked-send``), with a single-port pool so that a
quarantine would be visible unambiguously, e.g.::

    docker compose --profile blocked-send up --build blocked-api
    python3 scripts/blocked_send_check.py --base http://127.0.0.1:8001

or, directly on the host::

    PORT_POOL=5001 QUERY_TIMEOUT_SECONDS=1.0 QUARANTINE_SECONDS=30.0 \
    BLOCK_DEVICE=thermostat-1 BLOCK_PORT=5001 BLOCK_AFTER=1.0 BLOCK_FOR=8.0 \
    DEVICES='{"thermostat-1":"127.0.0.1:9101","thermostat-2":"127.0.0.1:9102"}' \
    python3 scripts/blocked_send_demo_api.py

Checks, all through the existing HTTP API only:
  1. while the send is blocked, /sample returns 504 saying nothing was sent;
  2. that query does NOT quarantine the (port, device) pair (/pool);
  3. another device can still be served from the very same port meanwhile;
  4. once the socket is writable again the blocked device is served at once
     from the same pair -- no quarantine period to wait out.

Env: API_BASE, DEVICE1, DEVICE2, BLOCK_AFTER / BLOCK_FOR / BLOCK_PORT must
match the harness.  ``--base`` overrides API_BASE.
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request

ARGS = sys.argv[1:]
if "--base" in ARGS:
    os.environ["API_BASE"] = ARGS[ARGS.index("--base") + 1]

API_BASE = os.environ.get("API_BASE", "http://127.0.0.1:8000").rstrip("/")
DEVICE1 = os.environ.get("DEVICE1", "thermostat-1")
DEVICE2 = os.environ.get("DEVICE2", "thermostat-2")
BLOCK_AFTER = float(os.environ.get("BLOCK_AFTER", "1.0"))
BLOCK_FOR = float(os.environ.get("BLOCK_FOR", "8.0"))
EXPECTED_PORT = int(os.environ.get("BLOCK_PORT", "5001"))

failures: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail else ""))
    if not ok:
        failures.append(name)


def http_get(path: str) -> tuple[int, dict]:
    try:
        with urllib.request.urlopen(API_BASE + path, timeout=15) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def quarantined(device: str) -> set[int]:
    _, body = http_get("/pool")
    return {
        p["port"] for p in body["ports"] for q in p["quarantined"] if q["device"] == device
    }


def port_state(number: int) -> dict:
    _, body = http_get("/pool")
    for p in body["ports"]:
        if p["port"] == number:
            return p
    return {}


def main() -> int:
    # Wait until the harness is up.  Blocking there is timed from process
    # start, so anchor our clock to the first successful health check.
    reached = None
    for _ in range(60):
        try:
            if http_get("/healthz")[0] == 200:
                reached = time.monotonic()
                break
        except OSError:
            pass
        time.sleep(0.2)
    if reached is None:
        print("API did not become healthy")
        return 1

    # 1. inside the blocked window: 504, nothing sent, no quarantine
    active_at = reached + BLOCK_AFTER
    if (remaining := active_at - time.monotonic()) > 0:
        time.sleep(remaining)
    time.sleep(0.2)
    state = port_state(EXPECTED_PORT)
    blocked_before = state.get("blocked_send_attempts", 0)

    started = time.monotonic()
    status, body = http_get(f"/sample?device={DEVICE1}")
    elapsed = time.monotonic() - started
    detail = body.get("detail", "") if isinstance(body, dict) else str(body)
    check(
        "blocked send -> 504 within the query timeout",
        status == 504 and elapsed < 1.5,
        f"{status} in {elapsed*1000:.0f} ms: {detail}",
    )
    check(
        "504 says the query could not be sent",
        status == 504 and "could not be sent" in detail,
        detail,
    )
    check(
        "blocked send was retried until the deadline",
        port_state(EXPECTED_PORT).get("blocked_send_attempts", 0) > blocked_before,
        f"blocked_send_attempts={port_state(EXPECTED_PORT).get('blocked_send_attempts')}",
    )
    check(
        "not-sent query is not quarantined (pair released at once)",
        quarantined(DEVICE1) == set(),
        f"quarantined={quarantined(DEVICE1)}",
    )

    # 2. the same port serves another device while DEVICE1's send is blocked
    status, body = http_get(f"/sample?device={DEVICE2}")
    check(
        "other device served from the same port while sending is blocked",
        status == 200 and body.get("port") == EXPECTED_PORT,
        f"{status} {body}",
    )

    # 3. after the block window the same pair is used immediately
    unblock_at = reached + BLOCK_AFTER + BLOCK_FOR
    if (remaining := unblock_at - time.monotonic()) > 0:
        time.sleep(remaining + 0.1)
    started = time.monotonic()
    status, body = http_get(f"/sample?device={DEVICE1}")
    elapsed = time.monotonic() - started
    check(
        "sampling recovers right after the socket is writable again",
        status == 200 and elapsed < 1.0 and body.get("port") == EXPECTED_PORT,
        f"{status} in {elapsed*1000:.0f} ms {body}",
    )
    check(
        "still no quarantine for the recovered pair",
        quarantined(DEVICE1) == set(),
        f"quarantined={quarantined(DEVICE1)}",
    )

    print()
    if failures:
        print(f"{len(failures)} check(s) FAILED")
        return 1
    print("all checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
