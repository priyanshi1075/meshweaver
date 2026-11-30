"""Week 3 - heartbeat monitor (failure detector).

Every second we look at each peer:
  * quiet for a little while  -> send it a PING (it should answer with PONG)
  * quiet for 'dead_after' s  -> mark it FAILED so no task is sent to it
Any message from the peer later (even a PING) brings it back automatically.
"""
import asyncio
import time


async def heartbeat_loop(node, interval=1, dead_after=6):
    while True:
        await asyncio.sleep(interval)
        now = time.time()
        for peer in list(node.alive_peers()):
            quiet = now - peer.last_seen
            if quiet > dead_after:
                node.mark_failed(peer.key, f"no heartbeat for {quiet:.0f}s")
            elif quiet > 2 * interval:
                node.send({"type": "PING"}, peer.key)