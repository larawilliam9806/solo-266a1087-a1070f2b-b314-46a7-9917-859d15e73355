"""Fault-injection harness: run the real API with one pool socket's kernel
send forced to report "not writable" for a window of time.

Only ``PoolPort._socket_sendto`` -- the single call at the kernel boundary --
is replaced.  The production code under test (retry pacing, the shared
deadline, marking a query sent, quarantine vs. release, /pool) runs unchanged.

Environment:
  BLOCK_DEVICE  device whose sends are blocked   (e.g. thermostat-1)
  BLOCK_PORT    pool port whose sends are blocked (e.g. 5001)
  BLOCK_AFTER   seconds after startup before blocking begins
  BLOCK_FOR     seconds the send stays blocked

Usage (host, with simulators on 127.0.0.1:9101/9102):
  DEVICES='{"thermostat-1":"127.0.0.1:9101","thermostat-2":"127.0.0.1:9102"}' \
  BLOCK_DEVICE=thermostat-1 BLOCK_PORT=5001 BLOCK_AFTER=1 BLOCK_FOR=4 \
  python3 scripts/blocked_send_demo_api.py
"""
import asyncio
import errno
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import app.pool as poolmod  # noqa: E402

BLOCK_DEVICE = os.environ.get("BLOCK_DEVICE", "thermostat-1")
BLOCK_PORT = int(os.environ.get("BLOCK_PORT", "5001"))
BLOCK_AFTER = float(os.environ.get("BLOCK_AFTER", "1.0"))
BLOCK_FOR = float(os.environ.get("BLOCK_FOR", "4.0"))

_started = time.monotonic()
_deadline = _started + BLOCK_AFTER + BLOCK_FOR
_no_before = _started + BLOCK_AFTER

_orig_sendto = poolmod.PoolPort._socket_sendto


def _blocked_sendto(self, payload, addr):  # noqa: ANN001
    name = _name_by_addr.get(addr)
    now = time.monotonic()
    if (
        name == BLOCK_DEVICE
        and self.number == BLOCK_PORT
        and _no_before <= now < _deadline
    ):
        raise BlockingIOError(errno.EAGAIN, "injected: send buffer full")
    return _orig_sendto(self, payload, addr)


poolmod.PoolPort._socket_sendto = _blocked_sendto

import app.main as mainmod  # noqa: E402

_name_by_addr = mainmod.name_by_addr


def main() -> None:
    import uvicorn

    uvicorn.run(
        mainmod.app,
        host=os.environ.get("BIND_HOST", "127.0.0.1"),
        port=int(os.environ.get("BIND_PORT", "8000")),
        loop="asyncio",
        log_level="warning",
    )


if __name__ == "__main__":
    main()
