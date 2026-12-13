"""
MeshWeaver - Week 4 live CLI dashboard (built with `rich`)

Shows, refreshed several times per second:
  * mesh topology (this node and the peers it knows)
  * peer table: status, CPU, RAM, last seen, tasks in flight, which peer gets the next task
  * task execution state: RUNNING / RE-ROUTING / DONE / FAILED
  * security counters (verified vs rejected requests)
  * a rolling event log (captured from the "meshweaver" logger)

Needs:  pip install rich
"""
import asyncio
import itertools
import logging
import time
from collections import deque
from dataclasses import dataclass, field

from rich import box
from rich.console import Group
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text
from rich.tree import Tree

STATE_STYLE = {
    "RUNNING": "bold cyan",
    "RE-ROUTING": "bold yellow",
    "DONE": "bold green",
    "FAILED": "bold red",
    "CANCELLED": "dim",
}


@dataclass
class TaskRecord:
    id: int
    name: str
    state: str = "RUNNING"
    node: str = "-"
    attempts: int = 0
    note: str = ""
    started: float = field(default_factory=time.time)
    finished: float = None


class TaskTracker:
    def __init__(self, keep=200):
        self._ids = itertools.count(1)
        self._records = deque(maxlen=keep)

    def new(self, name):
        rec = TaskRecord(next(self._ids), name)
        self._records.append(rec)
        return rec

    def recent(self, n=10):
        return list(self._records)[-n:][::-1]  # newest first

    def counts(self):
        out = {}
        for r in self._records:
            out[r.state] = out.get(r.state, 0) + 1
        return out


class EventLog(logging.Handler):
    """Attach to the 'meshweaver' logger to collect lines for the dashboard."""

    def __init__(self, maxlen=40):
        super().__init__()
        self.lines = deque(maxlen=maxlen)

    def emit(self, record):
        self.lines.append((time.strftime("%H:%M:%S"), record.levelno, record.getMessage()))


def _bar(value, width=8):
    filled = max(0, min(width, round(width * value / 100)))
    color = "green" if value < 50 else "yellow" if value < 80 else "red"
    return Text("█" * filled + "░" * (width - filled), style=color) + Text(f" {value:3.0f}%")


class Dashboard:
    def __init__(self, node_name, table, tracker, events, security_stats=()):
        self.node_name = node_name
        self.table = table
        self.tracker = tracker
        self.events = events
        self.security_stats = list(security_stats)
        self.started = time.time()

    # ---- panels -------------------------------------------------------
    def _topology(self):
        tree = Tree(Text(f"{self.node_name} (this node)", style="bold white"), guide_style="dim")
        for p in sorted(self.table.peers.values(), key=lambda p: p.addr):
            label = f"{p.addr[0]}:{p.addr[1]}"
            if p.failed:
                tree.add(Text(f"x {label}   FAILED", style="red"))
            else:
                tree.add(Text(f"o {label}   cpu {p.cpu:.0f}%  [mTLS]", style="green"))
        if not self.table.peers:
            tree.add(Text("no peers discovered yet", style="dim"))
        return Panel(tree, title="Mesh topology", border_style="blue")

    def _peers(self):
        t = Table(box=box.SIMPLE_HEAD, expand=True, pad_edge=False)
        for col in ("Peer", "Status", "CPU", "RAM", "Tasks", "Seen"):
            t.add_column(col, no_wrap=True)
        alive = self.table.alive()
        best = min(alive, key=lambda p: (p.cpu, p.pending)) if alive else None
        for p in sorted(self.table.peers.values(), key=lambda p: p.addr):
            status = Text("FAILED", style="bold red") if p.failed else Text("ALIVE", style="green")
            peer = ("> " if p is best else "  ") + f"{p.addr[0]}:{p.addr[1]}"
            t.add_row(peer, status, _bar(p.cpu), f"{p.ram:3.0f}%", str(p.pending),
                      f"{time.time() - p.last_seen:4.1f}s")
        return Panel(t, title="Peers (gossip data)", subtitle="> = receives the next task (lowest CPU)",
                     border_style="blue")

    def _tasks(self):
        t = Table(box=box.SIMPLE_HEAD, expand=True, pad_edge=False)
        for col in ("#", "Function", "State", "Node", "Try", "Time"):
            t.add_column(col)
        for r in self.tracker.recent(10):
            end = r.finished or time.time()
            state = Text(r.state, style=STATE_STYLE.get(r.state, ""))
            t.add_row(str(r.id), r.name, state, r.node, str(r.attempts), f"{end - r.started:4.1f}s")
        c = self.tracker.counts()
        sub = "  ".join(f"{k}:{v}" for k, v in sorted(c.items())) or "no tasks yet"
        return Panel(t, title="Task execution", subtitle=sub, border_style="magenta")

    def _security(self):
        ok = sum(s.verified for s in self.security_stats)
        bad = sum(s.bad_signature for s in self.security_stats)
        rep = sum(s.replay for s in self.security_stats)
        una = sum(s.unauthorized for s in self.security_stats)
        g = Table.grid(padding=(0, 2))
        g.add_row("Transport", Text("mutual TLS, private CA", style="green"))
        g.add_row("Requests", Text("ECDSA P-256 signed, replay-protected", style="green"))
        g.add_row("Verified", Text(str(ok), style="bold green"))
        g.add_row("Bad signature", Text(str(bad), style="bold red" if bad else "dim"))
        g.add_row("Replay blocked", Text(str(rep), style="bold red" if rep else "dim"))
        g.add_row("Unauthorized", Text(str(una), style="bold red" if una else "dim"))
        return Panel(g, title="Security", border_style="green")

    def _events(self):
        text = Text()
        for ts, level, msg in list(self.events.lines)[-9:]:
            style = "red" if level >= logging.ERROR else "yellow" if level >= logging.WARNING else "white"
            text.append(f"{ts}  ", style="dim")
            text.append(msg[:90] + "\n", style=style)
        return Panel(text, title="Event log", border_style="yellow")

    # ---- whole screen ---------------------------------------------------
    def render(self):
        up = int(time.time() - self.started)
        header = Panel(
            Text(f"MeshWeaver  |  node {self.node_name}  |  uptime {up}s  |  "
                 f"peers alive {len(self.table.alive())}/{len(self.table.peers)}",
                 style="bold", justify="center"),
            border_style="cyan",
        )
        top = Table.grid(expand=True)
        top.add_column(ratio=1)
        top.add_column(ratio=1)
        top.add_row(self._topology(), self._tasks())
        bottom = Table.grid(expand=True)
        bottom.add_column(ratio=1)
        bottom.add_column(ratio=2)
        bottom.add_row(self._security(), self._events())
        return Group(header, self._peers(), top, bottom)

    async def run(self, stop=None, refresh=4):
        """Show the live dashboard until `stop` (an asyncio.Event) is set, or forever."""
        with Live(get_renderable=self.render, refresh_per_second=refresh):
            while not (stop and stop.is_set()):
                await asyncio.sleep(0.25)