"""Week 3 - task routing and re-routing.

submit() picks the alive peer with the lowest CPU load and sends the task.
If that peer is dead, vanishes mid-task, or times out, the task is marked
FAILED on that peer and automatically re-routed to the next best peer.
"""
import asyncio

import paths  # noqa: F401
from taskio import run_remote

# Errors that mean "the node is gone", as opposed to a bug in the user's function
NODE_GONE = (OSError, asyncio.IncompleteReadError, asyncio.TimeoutError)


def pick_peer(node, exclude=()):
    """Lowest score wins. Score = CPU % + 10 for every task we already sent there,
    so a burst of tasks spreads out instead of piling onto one idle node."""
    candidates = [p for p in node.alive_peers() if p.key not in exclude]
    if not candidates:
        return None
    return min(candidates, key=lambda p: p.cpu + 10 * node.inflight.get(p.key, 0))


async def submit(node, func, *args, retries=5, timeout=30):
    """Run func(*args) somewhere in the mesh. Returns (result, port_it_ran_on)."""
    tried = set()
    for attempt in range(1, retries + 1):
        peer = pick_peer(node, tried)
        if peer is None:
            break
        tried.add(peer.key)
        # (pick + count happen with no 'await' in between, so concurrent tasks stay consistent)
        node.inflight[peer.key] = node.inflight.get(peer.key, 0) + 1
        try:
            result = await asyncio.wait_for(
                run_remote(peer.host, peer.port, func, *args, timeout=timeout), timeout)
            return result, peer.port
        except NODE_GONE as exc:
            print(f"[{node.port}] task FAILED on node {peer.port} "
                  f"({type(exc).__name__}) -> re-routing (attempt {attempt})")
            node.mark_failed(peer.key, "task could not complete")
        finally:
            node.inflight[peer.key] -= 1
    raise RuntimeError("no alive node could run the task")