"""PROOF 2 - Serialization check.
A client node joins a small mesh, finds a peer through the DHT, ships a
machine-learning function to it, and we check the remote answer is correct.

The function below exists ONLY in this script. The peer processes have never
seen it, which is why cloudpickle is needed.

Run:  python midproject/serialization_check.py
"""
import asyncio
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "week2"))
sys.path.insert(0, HERE)

from dht import DHTNode                      # noqa: E402
from gossip import gossip_loop, read_load    # noqa: E402
from taskio import run_remote                # noqa: E402

BASE, PEERS, CLIENT_PORT = 9100, 4, 9199


def train_model(epochs=1500):
    """Pure-Python machine learning: fit y = w1*x1 + w2*x2 + b with gradient descent."""
    import os
    import random
    rnd = random.Random(42)
    xs = [[rnd.uniform(-1, 1), rnd.uniform(-1, 1)] for _ in range(200)]
    ys = [3 * x[0] - 2 * x[1] + 0.5 + rnd.gauss(0, 0.05) for x in xs]
    w, b, lr, n = [0.0, 0.0], 0.0, 0.1, len(xs)
    for _ in range(epochs):
        gw, gb = [0.0, 0.0], 0.0
        for x, y in zip(xs, ys):
            err = w[0] * x[0] + w[1] * x[1] + b - y
            gw[0] += err * x[0]
            gw[1] += err * x[1]
            gb += err
        w[0] -= lr * 2 * gw[0] / n
        w[1] -= lr * 2 * gw[1] / n
        b -= lr * 2 * gb / n
    mse = sum((w[0] * x[0] + w[1] * x[1] + b - y) ** 2 for x, y in zip(xs, ys)) / n
    return {"weights": [round(v, 4) for v in w], "bias": round(b, 4),
            "mse": round(mse, 5), "pid": os.getpid()}


async def main():
    procs = []
    try:
        print(f"Starting {PEERS} peer nodes (ports {BASE}-{BASE + PEERS - 1})...")
        for i in range(PEERS):
            cmd = [sys.executable, os.path.join(HERE, "mesh_node.py"), str(BASE + i)]
            if i > 0:
                cmd += ["--bootstrap", str(BASE)]
            procs.append(subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                                          stderr=subprocess.DEVNULL))
            time.sleep(0.2)

        # Our client is also a mesh node. It is told ONLY the bootstrap port.
        loop = asyncio.get_running_loop()
        client = DHTNode("127.0.0.1", CLIENT_PORT, ("127.0.0.1", BASE))
        await loop.create_datagram_endpoint(lambda: client, local_addr=("127.0.0.1", CLIENT_PORT))
        client.cpu, client.ram = read_load()
        client.join()
        asyncio.create_task(gossip_loop(client, 1))

        print("Client joined with only the bootstrap address. Waiting for discovery...")
        for _ in range(30):
            await asyncio.sleep(1)
            if len(client.peers) >= PEERS:
                break
        print(f"Client discovered peers: {sorted(p.port for p in client.peers.values())}")
        if not client.peers:
            print("RESULT: FAIL - no peers found")
            return

        peer = min(client.peers.values(), key=lambda p: p.cpu)   # least busy peer
        print(f"Sending train_model to the least busy peer: port {peer.port}")
        t0 = time.time()
        remote = await run_remote(peer.host, peer.port, train_model)
        t_remote = time.time() - t0
        local = train_model()

        print(f"\nRemote result (took {t_remote:.2f}s): {remote}")
        print(f"Local result  (for comparison): {local}")
        same = (remote["weights"] == local["weights"] and remote["bias"] == local["bias"])
        other_process = remote["pid"] != os.getpid()
        learned = abs(remote["weights"][0] - 3) < 0.1 and abs(remote["weights"][1] + 2) < 0.1
        print(f"\nRan in a different process (pid {remote['pid']} vs {os.getpid()}): {other_process}")
        print(f"Remote answer identical to local answer: {same}")
        print(f"Model learned the true weights (about 3, -2, 0.5): {learned}")
        print("\nRESULT:", "PASS - the mesh serialized, sent and ran a machine-learning function"
              if (same and other_process and learned) else "FAIL")
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass