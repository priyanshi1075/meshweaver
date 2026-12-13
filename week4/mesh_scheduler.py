"""
MeshWeaver - Week 3
  1. TaskServer       : receives a cloudpickled function over TCP, runs it, returns the result
  2. PeerTable        : what we currently know about peers (CPU, RAM, last_seen, failed?)
  3. Scheduler        : sends each task to the alive peer with the LOWEST CPU load
  4. HeartbeatMonitor : marks silent peers as failed and re-routes their in-flight tasks

SECURITY NOTE: unpickling data from the network can run arbitrary code.
Only run this on a trusted network until Week 4 adds signing + TLS.
"""
import asyncio
import logging
import struct
import time
from dataclasses import dataclass, field

import cloudpickle

log = logging.getLogger("meshweaver")
HEADER = struct.Struct("!I")  # 4-byte length prefix, same framing as Week 1


# --------------------------------------------------------------------------
# Message framing (TCP is a stream, so every message carries its length)
# --------------------------------------------------------------------------
async def send_msg(writer, obj):
    data = cloudpickle.dumps(obj)
    writer.write(HEADER.pack(len(data)) + data)
    await writer.drain()


async def recv_msg(reader):
    (length,) = HEADER.unpack(await reader.readexactly(HEADER.size))
    return cloudpickle.loads(await reader.readexactly(length))


# --------------------------------------------------------------------------
# Peer table
# --------------------------------------------------------------------------
@dataclass
class Peer:
    addr: tuple                      # (host, port)
    cpu: float = 100.0               # percent, from gossip
    ram: float = 100.0               # percent, from gossip
    last_seen: float = field(default_factory=time.time)
    failed: bool = False
    pending: int = 0                 # tasks we have in flight on this peer


class PeerTable:
    """Call update() every time you receive a message / STATE gossip from a peer."""

    def __init__(self):
        self.peers = {}

    def update(self, addr, cpu=None, ram=None):
        p = self.peers.setdefault(addr, Peer(addr))
        p.last_seen = time.time()
        if cpu is not None:
            p.cpu = cpu
        if ram is not None:
            p.ram = ram
        if p.failed:
            log.info("peer %s is back, marking alive", addr)
            p.failed = False

    def mark_failed(self, addr):
        p = self.peers.get(addr)
        if p and not p.failed:
            p.failed = True
            log.warning("peer %s marked FAILED", addr)

    def alive(self):
        return [p for p in self.peers.values() if not p.failed]


# --------------------------------------------------------------------------
# Worker side: runs tasks that other nodes send us
# --------------------------------------------------------------------------
class TaskServer:
    def __init__(self, host, port, name=None):
        self.host, self.port = host, port
        self.name = name or f"{host}:{port}"
        self.hang = False  # test switch: simulate a frozen node
        self._server = None

    async def start(self):
        self._server = await asyncio.start_server(self._handle, self.host, self.port)
        log.info("task server %s listening", self.name)

    async def stop(self):
        self._server.close()
        await self._server.wait_closed()

    async def _handle(self, reader, writer):
        try:
            msg = await recv_msg(reader)
            if self.hang:
                await asyncio.sleep(3600)
            loop = asyncio.get_running_loop()
            # run in a thread so a heavy function doesn't block gossip / DHT
            result = await loop.run_in_executor(
                None, lambda: msg["func"](*msg["args"], **msg["kwargs"])
            )
            reply = {"ok": True, "result": result, "node": self.name}
        except Exception as e:  # the user's function raised
            reply = {"ok": False, "error": repr(e), "node": self.name}
        try:
            await send_msg(writer, reply)
        except Exception:
            pass
        finally:
            writer.close()


# --------------------------------------------------------------------------
# Client side: choose a peer and send the task
# --------------------------------------------------------------------------
class NoPeersAvailable(Exception):
    pass


class RemoteTaskError(Exception):
    """The function itself raised on the remote node (not retried)."""


class PeerFailed(Exception):
    """Heartbeat monitor declared the peer dead while our task was running."""


class Scheduler:
    def __init__(self, table, max_attempts=3, task_timeout=60.0):
        self.table = table
        self.max_attempts = max_attempts
        self.task_timeout = task_timeout
        self.inflight = {}  # addr -> set of asyncio tasks

    def pick_peer(self, exclude=()):
        candidates = [p for p in self.table.alive() if p.addr not in exclude]
        if not candidates:
            raise NoPeersAvailable("no alive peers to run the task")
        # lowest CPU wins; ties go to the peer with fewer tasks of ours in flight
        return min(candidates, key=lambda p: (p.cpu, p.pending))

    async def submit(self, func, *args, **kwargs):
        tried = set()
        last_error = None
        for attempt in range(1, self.max_attempts + 1):
            try:
                peer = self.pick_peer(exclude=tried)
            except NoPeersAvailable:
                if last_error:
                    raise NoPeersAvailable(f"all peers failed, last error: {last_error!r}")
                raise
            tried.add(peer.addr)
            log.info("attempt %d: %s -> %s (cpu %.0f%%)", attempt, func.__name__, peer.addr, peer.cpu)
            try:
                return await self._run_on(peer, func, args, kwargs)
            except (PeerFailed, asyncio.TimeoutError, OSError, asyncio.IncompleteReadError) as e:
                last_error = e
                self.table.mark_failed(peer.addr)
                log.warning("task failed on %s (%r), re-routing", peer.addr, e)
        raise NoPeersAvailable(f"gave up after {self.max_attempts} attempts: {last_error!r}")

    async def _run_on(self, peer, func, args, kwargs):
        inner = asyncio.ensure_future(self._call(peer.addr, func, args, kwargs))
        self.inflight.setdefault(peer.addr, set()).add(inner)
        peer.pending += 1
        try:
            reply = await asyncio.wait_for(inner, self.task_timeout)
        except asyncio.CancelledError:
            if getattr(inner, "killed_by_heartbeat", False):
                raise PeerFailed(peer.addr)
            raise  # genuine cancellation by the caller
        finally:
            peer.pending -= 1
            self.inflight[peer.addr].discard(inner)
        if not reply["ok"]:
            raise RemoteTaskError(f"{reply['node']}: {reply['error']}")
        return reply["result"]

    async def _call(self, addr, func, args, kwargs):
        reader, writer = await asyncio.open_connection(*addr)
        try:
            await send_msg(writer, {"func": func, "args": args, "kwargs": kwargs})
            return await recv_msg(reader)
        finally:
            writer.close()

    def cancel_inflight(self, addr):
        """Called by the heartbeat monitor: abort tasks stuck on a dead peer."""
        for t in list(self.inflight.get(addr, ())):
            t.killed_by_heartbeat = True
            t.cancel()


# --------------------------------------------------------------------------
# Heartbeat monitor
# --------------------------------------------------------------------------
class HeartbeatMonitor:
    def __init__(self, table, scheduler, interval=2.0, timeout=10.0):
        self.table, self.scheduler = table, scheduler
        self.interval, self.timeout = interval, timeout

    async def run(self):
        while True:
            await asyncio.sleep(self.interval)
            now = time.time()
            for p in self.table.alive():
                if now - p.last_seen > self.timeout:
                    self.table.mark_failed(p.addr)
                    self.scheduler.cancel_inflight(p.addr)