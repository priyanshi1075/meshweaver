"""
MeshWeaver - Week 4: secure versions of the Week 3 TaskServer and Scheduler.

  SecureTaskServer : mutual TLS + signature check + replay check + optional allow-list,
                     all BEFORE any received bytes are unpickled.
  SecureScheduler  : same lowest-CPU routing and re-routing as Week 3, but every
                     request goes out over mutual TLS, signed, and every task is
                     recorded for the dashboard.

Self-contained: uses mesh_scheduler.py (in this same folder) for the Week 3 pieces.
"""
import asyncio
import logging
import secrets
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from mesh_scheduler import (  # noqa: E402
    HeartbeatMonitor, NoPeersAvailable, PeerFailed, PeerTable, RemoteTaskError,
    Scheduler, TaskServer,
)
from dashboard import TaskTracker  # noqa: E402
from security import (  # noqa: E402
    BadSignature, NodeIdentity, ReplayError, ReplayGuard, SecurityError, SecurityStats,
    Unauthorized, peer_identity, recv_signed, send_signed,
)

log = logging.getLogger("meshweaver")

__all__ = [
    "HeartbeatMonitor", "NoPeersAvailable", "PeerFailed", "PeerTable", "RemoteTaskError",
    "NodeIdentity", "SecureScheduler", "SecureTaskServer", "SecurityStats", "TaskTracker",
]


class SecureTaskServer(TaskServer):
    def __init__(self, host, port, identity, allowed_submitters=None):
        super().__init__(host, port, name=identity.name)
        self.identity = identity
        self.allowed = set(allowed_submitters) if allowed_submitters else None
        self.replay = ReplayGuard()
        self.stats = SecurityStats()

    async def start(self):
        self._server = await asyncio.start_server(
            self._handle, self.host, self.port, ssl=self.identity.server_ssl()
        )
        log.info("secure task server %s listening (mutual TLS)", self.name)

    async def _handle(self, reader, writer):
        reply = None
        sender = "?"
        try:
            peer = peer_identity(writer)          # certificate already checked against our CA
            sender = peer.cn
            if self.allowed is not None and peer.cn not in self.allowed:
                raise Unauthorized(f"{peer.cn} is not allowed to submit tasks")
            req = await asyncio.wait_for(recv_signed(reader, peer), 10)  # verify, THEN unpickle
            self.replay.check(req.get("nonce"), req.get("ts"))
            if req.get("audience") != self.name:
                raise ReplayError("request was meant for a different node")
            self.stats.verified += 1
            if self.hang:                           # test switch: simulate a frozen node
                await asyncio.sleep(3600)
            loop = asyncio.get_running_loop()
            result = await loop.run_in_executor(
                None, lambda: req["func"](*req["args"], **req["kwargs"])
            )
            reply = {"ok": True, "result": result, "node": self.name}
        except BadSignature as e:
            self.stats.bad_signature += 1
            log.warning("REJECTED request from %s: %s", sender, e)
            reply = {"ok": False, "error": f"rejected: {e}", "node": self.name}
        except ReplayError as e:
            self.stats.replay += 1
            log.warning("REJECTED request from %s: %s", sender, e)
            reply = {"ok": False, "error": f"rejected: {e}", "node": self.name}
        except Unauthorized as e:
            self.stats.unauthorized += 1
            log.warning("REJECTED request from %s: %s", sender, e)
            reply = {"ok": False, "error": f"rejected: {e}", "node": self.name}
        except SecurityError as e:
            self.stats.bad_signature += 1
            log.warning("REJECTED request from %s: %s", sender, e)
            reply = {"ok": False, "error": f"rejected: {e}", "node": self.name}
        except Exception as e:                      # the user's function raised, or bad input
            reply = {"ok": False, "error": repr(e), "node": self.name}
        try:
            if reply is not None:
                await send_signed(writer, self.identity, reply)
        except Exception:
            pass
        finally:
            writer.close()


class SecureScheduler(Scheduler):
    def __init__(self, table, identity, tracker=None, **kwargs):
        super().__init__(table, **kwargs)
        self.identity = identity
        self.tracker = tracker or TaskTracker()
        self._ctx = identity.client_ssl()

    async def _call(self, addr, func, args, kwargs):
        reader, writer = await asyncio.open_connection(*addr, ssl=self._ctx)
        try:
            server = peer_identity(writer)
            request = {
                "func": func, "args": args, "kwargs": kwargs,
                "ts": time.time(), "nonce": secrets.token_hex(16),
                "audience": server.cn,              # this request is only valid for THIS node
            }
            await send_signed(writer, self.identity, request)
            return await recv_signed(reader, server)  # reply must be signed by the server too
        finally:
            writer.close()

    async def submit(self, func, *args, **kwargs):
        rec = self.tracker.new(getattr(func, "__name__", "task"))
        tried, last_error = [], None
        try:
            for attempt in range(1, self.max_attempts + 1):
                try:
                    peer = self.pick_peer(exclude=set(tried))
                except NoPeersAvailable:
                    if last_error is not None:
                        raise NoPeersAvailable(f"all peers failed, last error: {last_error!r}")
                    raise
                tried.append(peer.addr)
                rec.attempts, rec.state = attempt, "RUNNING"
                rec.node = f"{peer.addr[0]}:{peer.addr[1]}"
                log.info("task #%d %s -> %s (cpu %.0f%%, attempt %d)",
                         rec.id, rec.name, rec.node, peer.cpu, attempt)
                try:
                    result = await self._run_on(peer, func, args, kwargs)
                    rec.state, rec.finished = "DONE", time.time()
                    return result
                except (PeerFailed, asyncio.TimeoutError, OSError, asyncio.IncompleteReadError) as e:
                    last_error = e
                    self.table.mark_failed(peer.addr)
                    rec.state, rec.note = "RE-ROUTING", f"{peer.addr[1]} failed"
                    log.warning("task #%d failed on %s, re-routing", rec.id, rec.node)
            raise NoPeersAvailable(f"gave up after {self.max_attempts} attempts: {last_error!r}")
        except asyncio.CancelledError:
            rec.state, rec.finished = "CANCELLED", time.time()
            raise
        except Exception as e:
            rec.state, rec.finished, rec.note = "FAILED", time.time(), str(e)[:60]
            log.error("task #%d FAILED: %s", rec.id, str(e)[:80])
            raise