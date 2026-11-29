"""One complete mesh node: DHT discovery + gossip + task server.
The proof scripts start several of these as separate OS processes.

"""
import argparse
import asyncio
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "week2"))   # reuse Week 2 code
sys.path.insert(0, HERE)

from dht import DHTNode              # noqa: E402
from gossip import gossip_loop, read_load   # noqa: E402
from taskio import serve             # noqa: E402


async def main(port, bootstrap_port, interval, dump):
    loop = asyncio.get_running_loop()
    bootstrap = ("127.0.0.1", bootstrap_port) if bootstrap_port else None
    node = DHTNode("127.0.0.1", port, bootstrap)
    await loop.create_datagram_endpoint(lambda: node, local_addr=("127.0.0.1", port))
    node.cpu, node.ram = read_load()
    if bootstrap:
        node.join()
    asyncio.create_task(gossip_loop(node, interval))
    server = await serve(port)       # keep a reference so it stays alive
    while True:
        await asyncio.sleep(0.5)
        if dump:                     # let the audit script see what we know
            try:
                tmp = dump + ".tmp"
                with open(tmp, "w") as f:
                    json.dump({"port": port, "peers": sorted(p.port for p in node.peers.values())}, f)
                os.replace(tmp, dump)
            except OSError:
                pass


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("port", type=int)
    ap.add_argument("--bootstrap", type=int)
    ap.add_argument("--interval", type=float, default=1)
    ap.add_argument("--dump", help="file where this node writes the peers it knows")
    a = ap.parse_args()
    try:
        asyncio.run(main(a.port, a.bootstrap, a.interval, a.dump))
    except KeyboardInterrupt:
        pass