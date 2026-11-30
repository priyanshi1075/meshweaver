"""WEEK 3 PROOF - lowest-CPU routing, heartbeat and re-routing.

Starts 5 worker nodes that pretend to have different CPU loads, joins a client
node to the mesh, then checks:
  1. tasks go to the node with the lowest CPU
  2. a burst of tasks spreads out across nodes
  3. a node that dies in the middle of a task -> the task is re-routed and finishes
  4. the heartbeat monitor marks a silent node as FAILED on its own
  5. new tasks skip the failed nodes

Run:  python week3/demo.py
"""
import asyncio
import os
import subprocess
import sys
import time

from node import start_node
from scheduler import submit

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = 9200
CPU = [60, 20, 80, 5, 40]          # pretend CPU % of workers 9200..9204


def quick_task(n):
    return sum(i * i for i in range(n))


def slow_task(seconds):
    import time
    time.sleep(seconds)
    return "finished"


async def main():
    procs = {}
    results = {}
    try:
        print("Starting 5 workers with CPU loads:",
              {BASE + i: f"{c}%" for i, c in enumerate(CPU)})
        for i, cpu in enumerate(CPU):
            cmd = [sys.executable, os.path.join(HERE, "run_node.py"), str(BASE + i),
                   "--interval", "1", "--fake-cpu", str(cpu)]
            if i > 0:
                cmd += ["--bootstrap", str(BASE)]
            procs[BASE + i] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                                               stderr=subprocess.DEVNULL)
            time.sleep(0.3)

        client, server, _ = await start_node(9299, BASE, interval=1, dead_after=6)
        print("Client joined knowing only the bootstrap. Waiting for discovery and gossip...")
        for _ in range(40):
            await asyncio.sleep(1)
            peers = client.alive_peers()
            if len(peers) == 5 and all(p.cpu > 0 for p in peers):
                break
        print("Client sees:", {p.port: f"{p.cpu:.0f}%" for p in sorted(client.peers.values(), key=lambda p: p.port)})

        print("\n== 1. Lowest-CPU routing (expect node 9203, CPU 5%) ==")
        ports = []
        for _ in range(3):
            _, port = await submit(client, quick_task, 20000)
            ports.append(port)
            print(f"   task ran on node {port}")
        results["1. tasks go to the lowest-CPU node"] = all(p == 9203 for p in ports)

        print("\n== 2. Burst of 6 tasks at once (busy nodes get fewer, but not all go to one) ==")
        out = await asyncio.gather(*[submit(client, slow_task, 0.5) for _ in range(6)])
        used = sorted(p for _, p in out)
        print("   nodes used:", used)
        results["2. a burst of tasks spreads across nodes"] = len(set(used)) >= 2

        print("\n== 3. Kill node 9203 while it is running a 4-second task ==")
        task = asyncio.create_task(submit(client, slow_task, 4))
        await asyncio.sleep(1)
        procs[9203].terminate()
        print("   node 9203 was killed")
        t0 = time.time()
        result, port = await task
        print(f"   task finished on node {port} after {time.time() - t0:.1f}s more: {result}")
        results["3. task re-routed after the node died"] = (result == "finished" and port != 9203)

        print("\n== 4. Heartbeat: kill node 9201 and send NO tasks, just wait ==")
        procs[9201].terminate()
        key = ("127.0.0.1", 9201)
        for _ in range(20):
            await asyncio.sleep(1)
            if key in client.dead:
                break
        results["4. heartbeat marked the silent node FAILED"] = key in client.dead

        print("\n== 5. New tasks should skip failed nodes 9203 and 9201 ==")
        ports = []
        for _ in range(3):
            _, port = await submit(client, quick_task, 20000)
            ports.append(port)
        print("   tasks ran on:", ports)
        results["5. new tasks skip failed nodes"] = all(p not in (9203, 9201) for p in ports)

        print("\nSUMMARY")
        for name, ok in results.items():
            print(f"   {'PASS' if ok else 'FAIL'}  {name}")
        print("\nRESULT:", "PASS - routing, heartbeat and re-routing all work"
              if all(results.values()) else "FAIL - see lines above (try running again)")
    finally:
        for p in procs.values():
            p.terminate()
        for p in procs.values():
            p.wait()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass