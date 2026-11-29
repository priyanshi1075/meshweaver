"""PROOF 1 - Network audit.
Starts 10 separate Python processes. Only the first one is the bootstrap;
every other node is told ONLY the bootstrap's port. Then we check that every
node found all the other 9 nodes by itself (no hardcoded peer IPs).
"""
import json
import os
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
N, BASE = 10, 9000


def read_known(tmp):
    known = {}
    for i in range(N):
        path = os.path.join(tmp, f"{BASE + i}.json")
        try:
            with open(path) as f:
                known[BASE + i] = json.load(f)["peers"]
        except (OSError, ValueError, KeyError):
            known[BASE + i] = []
    return known


def main():
    tmp = tempfile.mkdtemp()
    procs = []
    try:
        print(f"Starting {N} nodes on ports {BASE}-{BASE + N - 1}")
        print(f"Only the bootstrap port {BASE} is given to the others.\n")
        for i in range(N):
            port = BASE + i
            cmd = [sys.executable, os.path.join(HERE, "mesh_node.py"), str(port),
                   "--dump", os.path.join(tmp, f"{port}.json")]
            if i > 0:
                cmd += ["--bootstrap", str(BASE)]
            procs.append(subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                                          stderr=subprocess.DEVNULL))
            time.sleep(0.2)

        deadline = time.time() + 45
        known = read_known(tmp)
        while time.time() < deadline:
            time.sleep(2)
            known = read_known(tmp)
            done = sum(len(v) == N - 1 for v in known.values())
            print(f"  {done}/{N} nodes know all {N - 1} other nodes")
            if done == N:
                break

        print("\nNODE   PEERS FOUND   MISSING")
        for port, peers in known.items():
            missing = [p for p in range(BASE, BASE + N) if p != port and p not in peers]
            print(f"{port}   {len(peers):>2}/{N - 1}         {missing or '-'}")
        ok = all(len(v) == N - 1 for v in known.values())
        print("\nRESULT:", "PASS - all 10 nodes formed a full mesh with no hardcoded peer IPs"
              if ok else "FAIL - some nodes are missing peers (try running again)")
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait()


if __name__ == "__main__":
    main()