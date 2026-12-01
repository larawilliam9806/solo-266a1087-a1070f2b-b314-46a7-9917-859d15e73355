"""Unit/integration tests for the UDP port pool.

These run in-process against real loopback UDP sockets.  The one condition a
test environment cannot create reliably -- a local send buffer that is full --
is injected by replacing ``PoolPort._socket_sendto``; everything else (the
kernel send call, the reply path, the quarantine bookkeeping) is real.

Run with:  python3 -m unittest discover -s tests -v
"""
from __future__ import annotations

import asyncio
import errno
import socket
import sys
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.pool import (  # noqa: E402
    BusyError,
    DeviceQueryPool,
    PoolPort,
    QueryTimeoutError,
)


def free_ports(n: int) -> list[int]:
    socks = []
    try:
        for _ in range(n):
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.bind(("127.0.0.1", 0))
            socks.append(s)
        return [s.getsockname()[1] for s in socks]
    finally:
        for s in socks:
            s.close()


class FakeDevice:
    """A UDP responder that counts received queries and answers after a delay."""

    def __init__(self, delay: float = 0.01) -> None:
        self.delay = delay
        self.query_count = 0
        self.queries: list[bytes] = []
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.setblocking(False)
        self._sock.bind(("127.0.0.1", 0))
        self.addr = self._sock.getsockname()
        self._loop = asyncio.get_running_loop()
        self._loop.add_reader(self._sock.fileno(), self._read_ready)

    def _read_ready(self) -> None:
        while True:
            try:
                data, addr = self._sock.recvfrom(4096)
            except (BlockingIOError, InterruptedError):
                return
            self.query_count += 1
            self.queries.append(data)
            payload = b"-18.00"
            if self.delay <= 0:
                self._sock.sendto(payload, addr)
            else:
                self._loop.call_later(self.delay, self._reply, payload, addr)

    def _reply(self, payload: bytes, addr) -> None:
        try:
            self._sock.sendto(payload, addr)
        except OSError:
            pass

    def close(self) -> None:
        self._loop.remove_reader(self._sock.fileno())
        self._sock.close()


class BlockablePort(PoolPort):
    """A PoolPort whose kernel send call can be forced to report EAGAIN.

    ``block_until`` is a monotonic timestamp: before it, every send attempt
    fails with ``BlockingIOError`` exactly as a full socket buffer would.
    """

    def __init__(self, number: int) -> None:
        super().__init__(number)
        self.block_until = 0.0
        self.send_attempts = 0

    def _socket_sendto(self, payload: bytes, addr) -> None:  # noqa: ANN001
        self.send_attempts += 1
        if time.monotonic() < self.block_until:
            raise BlockingIOError(errno.EAGAIN, "forced send buffer full")
        super()._socket_sendto(payload, addr)


class PoolTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.dev = FakeDevice(delay=0.02)
        self.other = FakeDevice(delay=0.02)
        self.pools: list[DeviceQueryPool] = []

    async def asyncTearDown(self) -> None:
        for p in self.pools:
            await p.close()
        self.dev.close()
        self.other.close()

    def make_pool(self, n_ports: int = 1, timeout: float = 0.5,
                  quarantine: float = 5.0, retry: float = 0.01) -> DeviceQueryPool:
        ports = free_ports(n_ports)
        pool = DeviceQueryPool(
            ports,
            query_timeout=timeout,
            quarantine_seconds=quarantine,
            send_retry_interval=retry,
        )
        # Use ports whose kernel send call can be forced to report EAGAIN.
        pool._ports = [BlockablePort(p) for p in ports]
        self.pools.append(pool)
        return pool

    async def start_pool(self, pool: DeviceQueryPool) -> None:
        await pool.start()

    async def block_port(self, pool: DeviceQueryPool, seconds: float) -> BlockablePort:
        port: BlockablePort = pool._ports[0]  # type: ignore[assignment]
        port.block_until = time.monotonic() + seconds
        return port

    async def test_normal_query(self) -> None:
        pool = self.make_pool()
        await pool.start()
        data, port, latency = await pool.query(self.dev.addr, b"TEMP?")
        self.assertEqual(data, b"-18.00")
        self.assertIn(port, pool.port_numbers)
        self.assertGreaterEqual(latency, 0.02)
        self.assertEqual(self.dev.query_count, 1)
        self.assertEqual(pool.snapshot(lambda a: "dev")[0]["matched_datagrams"], 1)

    async def test_blocked_send_recovers_within_deadline(self) -> None:
        """A blocked send is retried and sampling continues once writable;
        the one timeout budget covers the wait."""
        pool = self.make_pool(timeout=1.0)
        await pool.start()
        port = await self.block_port(pool, seconds=0.15)
        started = time.monotonic()
        data, used_port, latency = await pool.query(self.dev.addr, b"TEMP?")
        elapsed = time.monotonic() - started
        self.assertEqual(data, b"-18.00")
        self.assertEqual(used_port, port.number)
        self.assertGreaterEqual(elapsed, 0.15)          # waited for writability
        self.assertLess(elapsed, 1.0)                   # but within the budget
        self.assertEqual(self.dev.query_count, 1)       # exactly one datagram sent
        self.assertGreater(port.blocked_send_attempts, 1)
        snap = pool.snapshot(lambda a: "dev")[0]
        self.assertEqual(snap["quarantined"], [])
        self.assertEqual(snap["in_flight"], [])

    async def test_blocked_send_past_deadline_is_not_sent_and_not_quarantined(self) -> None:
        """If the deadline expires before the datagram reaches the kernel,
        the pair is released at once and no query is ever sent."""
        pool = self.make_pool(timeout=0.2)
        await pool.start()
        port = await self.block_port(pool, seconds=5.0)
        started = time.monotonic()
        with self.assertRaises(QueryTimeoutError) as ctx:
            await pool.query(self.dev.addr, b"TEMP?")
        elapsed = time.monotonic() - started
        self.assertFalse(ctx.exception.sent)
        self.assertLess(elapsed, 0.4)
        self.assertGreater(port.blocked_send_attempts, 1)
        # Released immediately: no in-flight entry, no quarantine.
        self.assertEqual(port.in_flight, {})
        self.assertEqual(port.quarantine_until, {})
        self.assertEqual(pool.snapshot(lambda a: "dev")[0]["quarantined"], [])
        # Nothing was buffered: after unblocking, the device never sees it.
        port.block_until = 0.0
        await asyncio.sleep(0.2)
        self.assertEqual(self.dev.query_count, 0)
        # The very same (port, device) pair is usable again right away.
        data, used_port, _ = await pool.query(self.dev.addr, b"TEMP?")
        self.assertEqual(data, b"-18.00")
        self.assertEqual(used_port, port.number)
        self.assertEqual(self.dev.query_count, 1)

    async def test_shared_deadline_between_send_and_reply(self) -> None:
        """Send wait and reply wait share one budget, not one each."""
        pool = self.make_pool(timeout=0.4)
        self.dev.delay = 0.3
        await pool.start()
        await self.block_port(pool, seconds=0.3)
        started = time.monotonic()
        with self.assertRaises(QueryTimeoutError) as ctx:
            await pool.query(self.dev.addr, b"TEMP?")
        elapsed = time.monotonic() - started
        # Waited out the whole shared budget, not 0.3s send + 0.4s reply.
        self.assertGreaterEqual(elapsed, 0.4)
        self.assertLess(elapsed, 0.55)
        self.assertTrue(ctx.exception.sent)

    async def test_sent_timeout_quarantines_and_drops_late_reply(self) -> None:
        pool = self.make_pool(timeout=0.1, quarantine=5.0)
        self.dev.delay = 0.25   # reply arrives after the deadline
        await pool.start()
        with self.assertRaises(QueryTimeoutError) as ctx:
            await pool.query(self.dev.addr, b"TEMP?")
        self.assertTrue(ctx.exception.sent)
        snap = pool.snapshot(lambda a: "dev")[0]
        self.assertEqual([q["device"] for q in snap["quarantined"]], ["dev"])
        # Late reply arrives during quarantine: it must be dropped, not matched.
        await asyncio.sleep(0.3)
        snap = pool.snapshot(lambda a: "dev")[0]
        self.assertEqual(snap["matched_datagrams"], 0)
        self.assertGreaterEqual(snap["dropped_datagrams"], 1)
        self.assertEqual(snap["in_flight"], [])

    async def test_other_device_receives_on_same_port_during_quarantine(self) -> None:
        """Same local port, another device: its own in-flight query still gets
        its reply while the first device's late reply is discarded."""
        pool = self.make_pool(timeout=0.1, quarantine=5.0)
        self.dev.delay = 0.25
        await pool.start()
        port = pool._ports[0]
        with self.assertRaises(QueryTimeoutError):
            await pool.query(self.dev.addr, b"TEMP?")
        snap = pool.snapshot(lambda a: "dev")[0]
        self.assertEqual([q["device"] for q in snap["quarantined"]], ["dev"])
        self.other.delay = 0.05
        # Same pool port is the only one available; a different device may use it.
        data, used_port, _ = await pool.query(self.other.addr, b"TEMP?")
        self.assertEqual(data, b"-18.00")
        self.assertEqual(used_port, port.number)
        self.assertEqual(self.other.query_count, 1)
        # The first device's late reply (0.25s after its query) lands on the
        # same local port while the other device is being served: the other
        # device's reading must not be disturbed and the late reply dropped.
        await asyncio.sleep(0.2)
        snap = pool.snapshot(lambda a: "dev")[0]
        self.assertEqual(snap["matched_datagrams"], 1)
        self.assertGreaterEqual(snap["dropped_datagrams"], 1)

    async def test_datagram_before_send_is_not_matched(self) -> None:
        """A datagram arriving while the send is still blocked cannot be the
        reply to this query and must be discarded."""
        pool = self.make_pool(timeout=0.5)
        await pool.start()
        port = pool._ports[0]
        fut: asyncio.Future[bytes] = asyncio.get_running_loop().create_future()
        from app.pool import _InFlight
        port.in_flight[self.dev.addr] = _InFlight(fut, time.monotonic(), sent=False)
        port.on_datagram(b"-99.99", self.dev.addr)
        self.assertFalse(fut.done())
        self.assertEqual(port.dropped_datagrams, 1)
        port.on_datagram(b"-18.00", self.dev.addr)  # after the flag, accepted
        # still not sent -> still dropped
        self.assertFalse(fut.done())
        port.in_flight[self.dev.addr].sent = True
        port.on_datagram(b"-18.00", self.dev.addr)
        self.assertTrue(fut.done())
        self.assertEqual(fut.result(), b"-18.00")
        port.in_flight.clear()

    async def test_busy_when_all_ports_hold_same_device(self) -> None:
        pool = self.make_pool(n_ports=1, timeout=0.5)
        self.dev.delay = 0.3
        await pool.start()
        first = asyncio.create_task(pool.query(self.dev.addr, b"TEMP?"))
        await asyncio.sleep(0.05)
        started = time.monotonic()
        with self.assertRaises(BusyError):
            await pool.query(self.dev.addr, b"TEMP?")
        self.assertLess(time.monotonic() - started, 0.1)  # immediate, no queueing
        await first

    async def test_send_error_releases_pair(self) -> None:
        pool = self.make_pool(timeout=0.5)
        await pool.start()
        port: BlockablePort = pool._ports[0]  # type: ignore[assignment]

        def boom(payload, addr):  # noqa: ANN001
            raise OSError(errno.EIO, "simulated I/O error")

        port._socket_sendto = boom  # type: ignore[method-assign]
        with self.assertRaises(OSError):
            await pool.query(self.dev.addr, b"TEMP?")
        self.assertEqual(port.in_flight, {})
        self.assertEqual(port.quarantine_until, {})

    async def test_cancelled_after_send_quarantines(self) -> None:
        """If the caller goes away after the datagram was sent, the coming
        reply must not be matched to a later query on the pair."""
        pool = self.make_pool(timeout=5.0, quarantine=5.0)
        self.dev.delay = 0.3
        await pool.start()
        task = asyncio.create_task(pool.query(self.dev.addr, b"TEMP?"))
        await asyncio.sleep(0.05)          # datagram is out, reply not yet
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        snap = pool.snapshot(lambda a: "dev")[0]
        self.assertEqual([q["device"] for q in snap["quarantined"]], ["dev"])
        self.assertEqual(snap["in_flight"], [])
        await asyncio.sleep(0.35)          # the orphaned reply lands
        snap = pool.snapshot(lambda a: "dev")[0]
        self.assertEqual(snap["matched_datagrams"], 0)
        self.assertEqual(snap["dropped_datagrams"], 1)

    async def test_cancelled_before_send_leaves_nothing(self) -> None:
        pool = self.make_pool(timeout=5.0, quarantine=5.0)
        await pool.start()
        port = await self.block_port(pool, seconds=5.0)
        task = asyncio.create_task(pool.query(self.dev.addr, b"TEMP?"))
        await asyncio.sleep(0.05)          # still blocked in send
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(port.in_flight, {})
        self.assertEqual(port.quarantine_until, {})
        self.assertEqual(self.dev.query_count, 0)

    async def test_start_releases_sockets_on_partial_bind_failure(self) -> None:
        pool = self.make_pool(n_ports=2)
        blocker = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        blocker.bind(("0.0.0.0", pool.port_numbers[1]))
        try:
            with self.assertRaises(OSError):
                await pool.start()
        finally:
            blocker.close()
        self.assertTrue(all(p.sock is None for p in pool._ports))
        # The first port was released too: it can be bound again.
        probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            probe.bind(("0.0.0.0", pool.port_numbers[0]))
        finally:
            probe.close()


if __name__ == "__main__":
    unittest.main()
