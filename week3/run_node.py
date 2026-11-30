"""Run one Week 3 node.

python week3/run_node.py 9000
python week3/run_node.py 9001 --bootstrap 9000
python week3/run_node.py 9002 --bootstrap 9000 --submit-every 4

--submit-every N : this node sends a small math task into the mesh every N seconds
--fake-cpu X     : pretend this node's CPU load is X % (handy for testing routing)
"""
import argparse
import asyncio
import time

from node import start_node
from scheduler import submit


def count_primes(n):
    """The demo task: count prime numbers below n."""
    return sum(1 for k in range(2, n) if all(k % d for d in range(2, int(k ** 0.5) + 1)))


async def auto_submit(node, every):
    await asyncio.sleep(every)
    while True:
        try:
            t0 = time.time()
            result, port = await submit(node, count_primes, 100_000)
            print(f"[{node.port}] task done on node {port}: {result} primes "
                  f"({time.time() - t0:.2f}s)")
        except RuntimeError as exc:
            print(f"[{node.port}] could not run task: {exc}")
        await asyncio.sleep(every)


async def main(a):
    node, server, _ = await start_node(a.port, a.bootstrap, a.interval, fake_cpu=a.fake_cpu)
    print(f"[{a.port}] node started")
    if a.submit_every:
        asyncio.create_task(auto_submit(node, a.submit_every))
    while True:
        await asyncio.sleep(a.interval)
        alive = node.alive_peers()
        print(f"\n--- node {a.port}: {len(alive)} alive, {len(node.dead)} failed ---")
        for p in sorted(node.peers.values(), key=lambda p: p.port):
            state = "FAILED" if p.key in node.dead else "alive "
            print(f"   port {p.port}  cpu {p.cpu:5.1f}%  {state}  "
                  f"seen {time.time() - p.last_seen:.0f}s ago")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("port", type=int)
    ap.add_argument("--bootstrap", type=int)
    ap.add_argument("--interval", type=float, default=5)
    ap.add_argument("--fake-cpu", type=float)
    ap.add_argument("--submit-every", type=float, default=0)
    try:
        asyncio.run(main(ap.parse_args()))
    except KeyboardInterrupt:
        pass