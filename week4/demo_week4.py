"""
Week 4 demo

    python demo_week4.py                    # security tests: legit task vs. attacks
    python demo_week4.py --live             # live rich dashboard (30 s)
    python demo_week4.py --live --seconds 60
"""
import argparse
import asyncio
import logging
import os
import random
import secrets
import shutil
import ssl
import struct
import tempfile
import time
from pathlib import Path

import cloudpickle

from secure_mesh import (
    HeartbeatMonitor, NodeIdentity, PeerTable, RemoteTaskError, SecureScheduler,
    SecureTaskServer, TaskTracker,
)
from dashboard import Dashboard, EventLog
from security import init_mesh_credentials, make_frame, peer_identity, recv_signed

HOST = "127.0.0.1"
CERTS = Path(__file__).resolve().parent / "certs"


def sum_of_squares(n):
    return sum(i * i for i in range(n))


def crunch(n, seconds):
    time.sleep(seconds)
    return sum(i * i for i in range(n))


# ======================================================================
# Part 1: security tests
# ======================================================================
def report(name, ok, detail=""):
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f"  ({detail})" if detail else ""))
    return ok


async def raw_exchange(ctx, port, frame):
    """Open a TLS connection with `ctx`, send one raw frame, return the (verified) reply."""
    reader, writer = await asyncio.open_connection(HOST, port, ssl=ctx)
    try:
        server = peer_identity(writer)
        writer.write(frame)
        await writer.drain()
        return await asyncio.wait_for(recv_signed(reader, server), 5)
    finally:
        writer.close()


def make_ctx(ca, cert=None, key=None):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.load_verify_locations(cafile=ca)
    if cert:
        ctx.load_cert_chain(cert, key)
    ctx.check_hostname = False
    return ctx


async def security_tests():
    workdir = Path(tempfile.mkdtemp(prefix="meshweaver_demo_"))
    good, rogue = workdir / "good", workdir / "rogue"
    init_mesh_credentials(good, ["submitter", "worker", "picky"])
    init_mesh_credentials(rogue, ["mallory"])  # a DIFFERENT CA: an outsider

    ids = {n: NodeIdentity(good, n) for n in ("submitter", "worker", "picky")}
    worker = SecureTaskServer(HOST, 9201, ids["worker"])
    picky = SecureTaskServer(HOST, 9202, ids["picky"], allowed_submitters={"someone-else"})
    await worker.start()
    await picky.start()

    table = PeerTable()
    table.update((HOST, 9201), cpu=10)
    sched = SecureScheduler(table, ids["submitter"])
    results = []

    print("\n=== Security tests ===")

    # 1. a normal task over mutual TLS with signed request and reply
    r = await sched.submit(sum_of_squares, 1000)
    results.append(report("legit signed task over mutual TLS", r == 332833500, f"result {r}"))

    # 2. attacker connects with a certificate from a rogue CA
    ctx = make_ctx(good / "ca.pem", rogue / "mallory.pem", rogue / "mallory.key")
    try:
        await raw_exchange(ctx, 9201, make_frame(ids["submitter"], {"x": 1}))
        results.append(report("client with rogue-CA certificate is refused", False, "got a reply"))
    except Exception as e:
        results.append(report("client with rogue-CA certificate is refused", True, type(e).__name__))

    # 3. attacker connects with no certificate at all
    ctx = make_ctx(good / "ca.pem")
    try:
        await raw_exchange(ctx, 9201, make_frame(ids["submitter"], {"x": 1}))
        results.append(report("client with no certificate is refused", False, "got a reply"))
    except Exception as e:
        results.append(report("client with no certificate is refused", True, type(e).__name__))

    # 4. plain TCP, no TLS
    try:
        reader, writer = await asyncio.open_connection(HOST, 9201)
        writer.write(b"\x00\x00\x00\x05hello")
        await writer.drain()
        data = await asyncio.wait_for(reader.read(100), 3)
        writer.close()
        results.append(report("plain-TCP (no TLS) connection gets nothing", data == b"", "connection closed"))
    except Exception as e:
        results.append(report("plain-TCP (no TLS) connection gets nothing", True, type(e).__name__))

    # 5. valid certificate but FORGED signature carrying a malicious function
    marker = workdir / "pwned.txt"

    def evil():
        Path(marker).write_text("attacker code ran")

    payload = cloudpickle.dumps({
        "func": evil, "args": (), "kwargs": {}, "ts": time.time(),
        "nonce": secrets.token_hex(16), "audience": "worker",
    })
    fake_sig = os.urandom(70)
    body = struct.pack("!H", len(fake_sig)) + fake_sig + payload
    frame = struct.pack("!I", len(body)) + body
    ctx = ids["submitter"].client_ssl()
    reply = await raw_exchange(ctx, 9201, frame)
    ok = (not reply["ok"]) and "signature" in reply["error"] and not marker.exists()
    results.append(report("forged signature rejected, malicious function NOT executed", ok, reply["error"]))

    # 6. replay: send the same valid signed request twice
    req = {"func": sum_of_squares, "args": (10,), "kwargs": {}, "ts": time.time(),
           "nonce": secrets.token_hex(16), "audience": "worker"}
    frame = make_frame(ids["submitter"], req)
    first = await raw_exchange(ids["submitter"].client_ssl(), 9201, frame)
    second = await raw_exchange(ids["submitter"].client_ssl(), 9201, frame)
    ok = first["ok"] and (not second["ok"]) and "replay" in second["error"]
    results.append(report("replayed request rejected", ok, second["error"]))

    # 7. request addressed to another node is refused (cannot be replayed elsewhere)
    req = {"func": sum_of_squares, "args": (10,), "kwargs": {}, "ts": time.time(),
           "nonce": secrets.token_hex(16), "audience": "some-other-node"}
    reply = await raw_exchange(ids["submitter"].client_ssl(), 9201, make_frame(ids["submitter"], req))
    results.append(report("request meant for another node refused", not reply["ok"], reply["error"]))

    # 8. node not on the server's allow-list
    table2 = PeerTable()
    table2.update((HOST, 9202), cpu=10)
    sched2 = SecureScheduler(table2, ids["submitter"])
    try:
        await sched2.submit(sum_of_squares, 10)
        results.append(report("submitter not on allow-list is refused", False, "task ran"))
    except RemoteTaskError as e:
        results.append(report("submitter not on allow-list is refused", "not allowed" in str(e), str(e)))

    s = worker.stats
    print(f"\n  worker counters: verified={s.verified} bad_signature={s.bad_signature} "
          f"replay={s.replay} unauthorized={s.unauthorized}")
    print(f"\n{sum(results)}/{len(results)} checks passed")

    await worker.stop()
    await picky.stop()
    shutil.rmtree(workdir, ignore_errors=True)


# ======================================================================
# Part 2: live dashboard
# ======================================================================
async def live_demo(seconds):
    names = ["submitter", "worker1", "worker2", "worker3"]
    init_mesh_credentials(CERTS, names)
    ids = {n: NodeIdentity(CERTS, n) for n in names}

    cpu = {9301: 55.0, 9302: 20.0, 9303: 40.0}  # simulated gossip values
    servers = {p: SecureTaskServer(HOST, p, ids[f"worker{i}"]) for i, p in enumerate(cpu, 1)}

    events = EventLog()
    mw = logging.getLogger("meshweaver")
    mw.setLevel(logging.INFO)
    mw.propagate = False
    mw.addHandler(events)
    logging.getLogger("asyncio").setLevel(logging.CRITICAL)  # keep the screen clean

    for s in servers.values():
        await s.start()

    table, tracker = PeerTable(), TaskTracker()
    sched = SecureScheduler(table, ids["submitter"], tracker=tracker, task_timeout=30)
    silent = set()

    async def fake_gossip():
        while True:
            for port in cpu:
                cpu[port] = min(95, max(5, cpu[port] + random.uniform(-6, 6)))
                if port not in silent:
                    table.update((HOST, port), cpu=cpu[port], ram=random.uniform(30, 60))
            await asyncio.sleep(1)

    async def workload():
        while True:
            asyncio.create_task(_submit())
            await asyncio.sleep(0.9)

    async def _submit():
        try:
            await sched.submit(crunch, random.randint(10_000, 400_000), random.uniform(1.0, 3.0))
        except Exception:
            pass

    async def chaos():
        await asyncio.sleep(seconds * 0.35)
        mw.warning("CHAOS: worker2 freezes (stops gossip, never answers)")
        servers[9302].hang = True
        silent.add(9302)
        await asyncio.sleep(seconds * 0.35)
        mw.info("CHAOS: worker2 recovers")
        servers[9302].hang = False
        silent.discard(9302)

    dash = Dashboard("submitter", table, tracker, events, [s.stats for s in servers.values()])
    stop = asyncio.Event()
    bg = [asyncio.create_task(c) for c in (
        fake_gossip(), HeartbeatMonitor(table, sched, interval=1, timeout=4).run(), workload(), chaos())]
    await asyncio.sleep(1.5)
    asyncio.get_running_loop().call_later(seconds, stop.set)
    await dash.run(stop)
    for t in bg:
        t.cancel()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true", help="show the live rich dashboard")
    ap.add_argument("--seconds", type=int, default=30)
    args = ap.parse_args()
    asyncio.run(live_demo(args.seconds) if args.live else security_tests())