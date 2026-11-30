"""Week 3 - a mesh node that also knows which peers are dead.

MeshNode = the Week 2 DHT node + a 'dead' list + a count of tasks in flight.
start_node() boots everything: discovery, gossip, heartbeat and the task server.
"""
import asyncio

import paths  # noqa: F401  (adds ../week2 and ../midproject to the path)
import gossip
from dht import DHTNode
from heartbeat import heartbeat_loop
from taskio import serve


class MeshNode(DHTNode):
    def __init__(self, host, port, bootstrap=None):
        super().__init__(host, port, bootstrap)
        self.dead = set()      # keys (host, port) of peers we believe are dead
        self.inflight = {}     # key -> how many of our tasks are running there

    def alive_peers(self):
        return [p for key, p in self.peers.items() if key not in self.dead]

    def mark_failed(self, key, reason):
        if key not in self.dead:
            self.dead.add(key)
            print(f"[{self.port}] peer {key[1]} FAILED ({reason})")

    def touch(self, host, port, cpu, ram):
        # Any message from a "dead" peer proves it is alive again.
        if (host, port) in self.dead:
            self.dead.discard((host, port))
            print(f"[{self.port}] peer {port} is back")
        return super().touch(host, port, cpu, ram)


async def start_node(port, bootstrap_port=None, interval=5, dead_after=None, fake_cpu=None):
    """Start one full node. Returns (node, server, background_tasks)."""
    loop = asyncio.get_running_loop()
    if fake_cpu is not None:                 # demo only: pretend to have this CPU load
        gossip.read_load = lambda: (float(fake_cpu), 40.0)
    bootstrap = ("127.0.0.1", bootstrap_port) if bootstrap_port else None
    node = MeshNode("127.0.0.1", port, bootstrap)
    await loop.create_datagram_endpoint(lambda: node, local_addr=("127.0.0.1", port))
    node.cpu, node.ram = gossip.read_load()
    if bootstrap:
        node.join()
    dead_after = dead_after or max(6, 3 * interval)
    tasks = [asyncio.create_task(gossip.gossip_loop(node, interval)),
             asyncio.create_task(heartbeat_loop(node, 1, dead_after))]
    server = await serve(port)
    return node, server, tasks