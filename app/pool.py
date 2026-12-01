"""UDP port pool for querying legacy cold-store thermostats.

The legacy controllers answer a UDP query with a single datagram that carries
only a temperature -- there is no request id in the reply.  A response can
therefore only be matched to a request by the (local port, remote address)
pair it arrives on.  That constraint drives the rules enforced here:

1. One local port may talk to several *different* devices at the same time
   (their replies are distinguished by source address).
2. Concurrent in-flight queries to the *same* device must use *different*
   ports (two replies from the same device on one port would be
   indistinguishable).
3. After a query has actually been sent and then times out, the device's reply
   may still arrive late.  For a configurable quarantine period the
   (port, device) pair is frozen: late datagrams from that device on that port
   are discarded and the port is not used again for that device.  Other
   devices keep using the port normally.
4. If the query could not even be handed to the kernel before the deadline
   expired, nothing can produce a late reply: the pair is released
   immediately, without quarantine, and the caller gets a timeout.

Send semantics
--------------
The pool does *not* use ``asyncio.DatagramTransport.sendto``: that method
silently buffers a datagram in user space when the socket is not writable and
reports success anyway.  A buffered datagram may be flushed long after the
query has already timed out -- the "old query sent after the timeout" bug.
Instead every pool port owns a non-blocking ``socket`` and sends with
``socket.sendto`` directly.  That call returns only once the datagram has been
handed to the kernel; ``BlockingIOError`` means nothing was queued, so the
query is retried until the (single, shared) deadline.  Once the deadline has
passed nothing can be sent any more: there is no user-space buffer to flush.

All mutable state is only touched from the event-loop thread, and no ``await``
happens between checking a port and reserving it, so the check-and-reserve
sequence is atomic without locks.
"""
from __future__ import annotations

import asyncio
import errno
import socket
import time
from dataclasses import dataclass
from typing import Callable

Address = tuple[str, int]  # (ip, port)

_RECV_SIZE = 65535
# Errors that mean "the datagram was not queued, try again later" for an
# unconnected, non-blocking UDP socket.
_RETRYABLE_SEND_ERRNOS = frozenset(
    {errno.EAGAIN, errno.EWOULDBLOCK, errno.ENOBUFS, errno.EINTR}
)


class BusyError(Exception):
    """No pool port is currently usable for the requested device."""


class QueryTimeoutError(Exception):
    """The query did not produce a reply within the configured timeout.

    ``sent`` tells whether the datagram was handed to the kernel before the
    deadline.  Only a sent query can still produce a reply, so only a sent
    query leads to quarantine.
    """

    def __init__(self, port: int, quarantine_seconds: float, *, sent: bool = True) -> None:
        message = (
            f"no reply on port {port} within timeout"
            if sent
            else f"query could not be sent on port {port} within timeout"
        )
        super().__init__(message)
        self.port = port
        self.quarantine_seconds = quarantine_seconds
        self.sent = sent


@dataclass
class _InFlight:
    future: "asyncio.Future[bytes]"
    started_at: float
    # False while the datagram has not been handed to the kernel yet.  A
    # datagram that arrives before that cannot be the reply to this query
    # (it is a leftover / unsolicited datagram) and must not be matched.
    sent: bool = False


class PoolPort:
    """One local UDP socket plus the bookkeeping for the (port, device) pairs using it."""

    def __init__(self, number: int) -> None:
        self.number = number
        self.sock: socket.socket | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self.in_flight: dict[Address, _InFlight] = {}
        self.quarantine_until: dict[Address, float] = {}  # monotonic expiry per device
        self.matched_datagrams = 0
        self.dropped_datagrams = 0  # late (quarantined), pre-send or unsolicited datagrams
        self.blocked_send_attempts = 0  # sendto() calls that hit a full send buffer

    def open(self, loop: asyncio.AbstractEventLoop) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.setblocking(False)
            sock.bind(("0.0.0.0", self.number))
            loop.add_reader(sock.fileno(), self._read_ready)
        except BaseException:
            sock.close()
            raise
        self.sock = sock
        self._loop = loop

    def close(self) -> None:
        # Unblock any waiter still parked on this port so it can unwind its
        # bookkeeping instead of waiting for a reply that will never come.
        for entry in self.in_flight.values():
            if not entry.future.done():
                entry.future.cancel()
        if self._loop is not None and self.sock is not None:
            self._loop.remove_reader(self.sock.fileno())
        if self.sock is not None:
            self.sock.close()
        self.sock = None
        self._loop = None

    def _read_ready(self) -> None:
        """Drain every datagram currently queued on the socket."""
        sock = self.sock
        if sock is None:
            return
        while True:
            try:
                data, addr = sock.recvfrom(_RECV_SIZE)
            except (BlockingIOError, InterruptedError):
                return
            except OSError:
                # Unconnected UDP sockets do not normally carry errors; if one
                # shows up there is nothing useful to do with it here.
                return
            self.on_datagram(data, (addr[0], addr[1]))

    def on_datagram(self, data: bytes, addr: Address) -> None:
        entry = self.in_flight.get(addr)
        if entry is None or entry.future.done() or not entry.sent:
            # No *sent* query is waiting for this (port, device): it is either
            # a late reply inside the quarantine window, a datagram that
            # arrives while our own send is still blocked, or unsolicited
            # junk.  Drop it; it must never be reported as a fresh reading.
            self.dropped_datagrams += 1
            return
        self.matched_datagrams += 1
        entry.future.set_result(data)

    def _socket_sendto(self, payload: bytes, addr: Address) -> None:
        """The raw send.  Kept as a separate method so tests can force the
        kernel-side backpressure (``BlockingIOError``) deterministically."""
        sock = self.sock
        if sock is None:
            raise OSError(errno.EBADF, "pool port is not open")
        sock.sendto(payload, addr)

    def send_datagram(self, payload: bytes, addr: Address) -> bool:
        """Hand *payload* to the kernel.

        Returns True when the datagram was queued by the kernel (i.e. it has
        really been sent as far as this process is concerned).  Returns False
        when the socket is not writable right now, in which case nothing was
        queued and the caller may retry.  Other ``OSError``s propagate.
        """
        try:
            self._socket_sendto(payload, addr)
        except OSError as exc:
            if isinstance(exc, (BlockingIOError, InterruptedError)) or exc.errno in _RETRYABLE_SEND_ERRNOS:
                self.blocked_send_attempts += 1
                return False
            raise
        return True

    def quarantined(self, addr: Address, now: float) -> bool:
        expiry = self.quarantine_until.get(addr)
        if expiry is None:
            return False
        if expiry > now:
            return True
        del self.quarantine_until[addr]  # expired: pair is usable again
        return False


class DeviceQueryPool:
    def __init__(
        self,
        ports,
        query_timeout: float,
        quarantine_seconds: float,
        *,
        send_retry_interval: float = 0.01,
    ) -> None:
        self._ports = [PoolPort(p) for p in ports]
        self._timeout = query_timeout
        self._quarantine = quarantine_seconds
        # How long to wait between attempts when a send is blocked.  The
        # attempts are bounded by the same deadline as the reply wait.
        self._send_retry_interval = send_retry_interval

    @property
    def port_numbers(self) -> list[int]:
        return [p.number for p in self._ports]

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        started: list[PoolPort] = []
        try:
            for port in self._ports:
                port.open(loop)
                started.append(port)
        except BaseException:
            for p in started:
                p.close()
            raise

    async def close(self) -> None:
        for p in self._ports:
            p.close()

    def _acquire(self, addr: Address) -> PoolPort:
        """Reserve (port, addr) on the first usable port. Runs synchronously in
        the event loop, so the scan-and-reserve sequence cannot race."""
        now = time.monotonic()
        for port in self._ports:
            if addr in port.in_flight:
                continue  # rule 2: same device already in flight on this port
            if port.quarantined(addr, now):
                continue  # rule 3: pair frozen after an earlier timeout
            fut: "asyncio.Future[bytes]" = asyncio.get_running_loop().create_future()
            port.in_flight[addr] = _InFlight(fut, now)
            return port
        raise BusyError(f"no pool port available for {addr[0]}:{addr[1]}")

    async def _send_until(
        self,
        port: PoolPort,
        addr: Address,
        payload: bytes,
        entry: _InFlight,
        deadline: float,
    ) -> None:
        """Hand *payload* to the kernel before *deadline*.

        A datagram is retried while the kernel-side send is blocked:
        ``send_datagram`` returning False means nothing was queued.  Retries
        are paced by ``send_retry_interval`` and bounded by the shared
        deadline.  The datagram is sent at most once -- a send the kernel
        accepted is never repeated.

        Raises asyncio.TimeoutError if the deadline passes before the kernel
        accepted the datagram; nothing is queued in that case.
        """
        while True:
            if port.send_datagram(payload, addr):
                # Mark synchronously: a reply may only be accepted once the
                # datagram has really left for the kernel.
                entry.sent = True
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError
            await asyncio.sleep(min(self._send_retry_interval, remaining))

    async def query(self, addr: Address, payload: bytes) -> tuple[bytes, int, float]:
        """Send *payload* to *addr* from a pooled port and await the reply.

        The configured timeout is a single budget shared by the send wait and
        the reply wait.  Returns (response_bytes, local_port, latency_seconds),
        where latency covers both waits.

        Raises BusyError immediately if no port is usable for this device.
        Raises QueryTimeoutError when the deadline passes: if the datagram was
        never handed to the kernel the pair is released at once, otherwise it
        is quarantined for the configured period.  The same freeze applies if
        the caller is cancelled (e.g. the HTTP client went away) after the
        datagram was sent: the reply is still coming and must not be matched
        to some later query on this pair.
        """
        port = self._acquire(addr)
        entry = port.in_flight[addr]
        deadline = entry.started_at + self._timeout
        try:
            await self._send_until(port, addr, payload, entry, deadline)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError
            data = await asyncio.wait_for(entry.future, timeout=remaining)
        except asyncio.TimeoutError:
            if entry.sent:
                # A reply may still be on its way: freeze the pair so the late
                # datagram is discarded instead of being mistaken for the
                # answer to a later query on the same pair.
                port.quarantine_until[addr] = time.monotonic() + self._quarantine
            # If it was never sent there is nothing in flight: the finally
            # block releases the pair and no quarantine is recorded.
            raise QueryTimeoutError(port.number, self._quarantine, sent=entry.sent)
        except asyncio.CancelledError:
            if entry.sent:
                port.quarantine_until[addr] = time.monotonic() + self._quarantine
            raise
        finally:
            if port.in_flight.get(addr) is entry:
                del port.in_flight[addr]
        return data, port.number, time.monotonic() - entry.started_at

    def snapshot(self, name_of: Callable[[Address], str]) -> list[dict]:
        now = time.monotonic()
        out = []
        for port in self._ports:
            out.append(
                {
                    "port": port.number,
                    "in_flight": [name_of(a) for a in port.in_flight],
                    "pending_send": [
                        name_of(a) for a, e in port.in_flight.items() if not e.sent
                    ],
                    "quarantined": [
                        {"device": name_of(a), "remaining_seconds": round(exp - now, 3)}
                        for a, exp in port.quarantine_until.items()
                        if exp > now
                    ],
                    "matched_datagrams": port.matched_datagrams,
                    "dropped_datagrams": port.dropped_datagrams,
                    "blocked_send_attempts": port.blocked_send_attempts,
                }
            )
        return out
