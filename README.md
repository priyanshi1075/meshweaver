# MeshWeaver: Zero-Dependency P2P Async Task Broker

MeshWeaver is a pure Python, decentralized task queue for distributed and edge computing. Nodes form a peer-to-peer mesh using `asyncio` and a Kademlia-style Distributed Hash Table (DHT). When a node submits a task, the mesh sends it to the peer with the lowest CPU load. If that peer dies, the task is re-routed automatically. There is no central broker (no Redis, no RabbitMQ), so there is no single point of failure.

## Problem

Distributed task queues like Celery need heavy central infrastructure. For edge setups (for example hundreds of Raspberry Pis in the field), a central message broker is a single point of failure and adds a lot of configuration overhead.

## Key modules

- **Asynchronous networking (`asyncio` and sockets):** non-blocking UDP and TCP communication between peer nodes.
- **Distributed Hash Table (Kademlia-style):** nodes discover each other and the network state without a central database.
- **Gossip protocol engine:** nodes broadcast their CPU/RAM load to their nearest neighbours.
- **Task serializer (`cloudpickle`):** Python functions and arguments are serialized, sent over the wire and executed remotely.
- **Fault tolerance:** heartbeat monitoring detects dead nodes and re-routes their tasks.
- **Security:** signed messages (HMAC) and optional TLS.
- **Live dashboard:** a `rich` CLI view of mesh topology and task execution.
  
## Progress

| Week | Distributed networking | Task execution and reliability | Status |
|---|---|---|---|
| 1 | Base asyncio UDP mesh: two instances ping each other | Task serialization with cloudpickle | Done |
| 2 | Kademlia-style DHT for joining and finding peers | Gossip protocol (CPU/RAM every 5 s) | Done |
| Mid-project | Network audit: 10 local nodes discover each other | Serialization check with a math function | Done |
| 3 | Route tasks to the lowest-CPU node | Heartbeat monitor and task re-routing | Done |
| 4 | Signed messages and TLS | Live `rich` CLI dashboard | Done |
| Final | Decentralized mesh that survives node dropouts | Lightweight deployable package | Planned |

## Project structure

```
meshweaver/
├── week1/
│   ├── ping.py                  # two nodes ping each other over UDP (asyncio)
│   └── task.py                  # send a function with cloudpickle and run it remotely
├── week2/
│   ├── dht.py                   # Kademlia-style peer discovery (XOR distance)
│   ├── gossip.py                # nodes share CPU/RAM load every 5 seconds
│   └── run_node.py              # starts one mesh node
├── midproject/
│   ├── mesh_node.py             # full node: discovery + gossip + task server
│   ├── taskio.py                # send a function to a peer and get the result back
│   ├── audit.py                 # proof 1: 10 nodes discover each other
│   └── serialization_check.py   # proof 2: run an ML function on another node
|──week3/
|  |──__init__.py
|  |──metrics.py     local CPU/RAM readings
|  |──router.py      lowest-load routing
|  |──node.py        mesh node: heartbeat, gossip, task transfer, fault handling
|  |──demo_week3.py    acceptance tests
|  |──run_node.py      run one node per terminal (live mesh)
|──week4/
|  |──certs/               # Generated CA and node TLS certificates/keys
|  |──make_certs.py        # Script to generate local CA and peer certificates
|  |──security.py          # mTLS context setup, request signing, verification, and nonce checks
|  ├── secure_mesh.py       # Secured P2P networking and request validation layer
|  ├── mesh_scheduler.py    # Load-aware task scheduler with heartbeat failover over mTLS
|  ├── dashboard.py         # Real-time CLI mesh & task monitor built with rich
|  └── demo_week4.py        # Automated end-to-end security & verification suite (8/8 checks)
├── requirements.txt
└── README.md

```

More modules ( `executor.py`, `security.py`, `dashboard.py`) are added as each week is completed.

Design overview
 
   Node A <---- UDP (heartbeat + gossip) ----> Node B
     |
     +---- TCP (length-prefixed JSON, cloudpickle payload) ----> Node B
     |
   _route() -> pick lowest score -> run remotely -> DONE
                    |
        node dies / heartbeat lost
                    |
                    v
           FAILED -> re-route
 
   Task states:
       PENDING -> RUNNING -> DONE
       RUNNING -> FAILED -> PENDING -> RUNNING ...

## Installation

```bash
git clone https://github.com/priyanshi1075/meshweaver.git
cd meshweaver
python -m venv venv
venv\Scripts\activate        # Windows
# source venv/bin/activate   # Mac / Linux
pip install -r requirements.txt
```

Requires Python 3.10 or newer. Dependencies: `cloudpickle`, `psutil`, `rich`.

## Usage (Week 1)

**1. UDP ping between two nodes** (two terminals)

```bash
python week1/ping.py 9000 9001
python week1/ping.py 9001 9000
```

The first number is the node's own port and the second is the other node's port. Each node prints the `PING` and `PONG` messages it receives.

**2. Run a function on another process** (two terminals)

```bash
python week1/task.py receiver 9100
python week1/task.py sender 9100
```

The sender packs a function with `cloudpickle` and sends it over TCP. The receiver rebuilds it, runs it and returns the result (`332833500` for the demo function).


## Usage (Week 2)

Start a mesh of nodes, one per terminal. Only the first node is started without a bootstrap. Every other node is given just one existing node's port.

```bash
python week2/run_node.py 9000
python week2/run_node.py 9001 --bootstrap 9000
python week2/run_node.py 9002 --bootstrap 9000
```

Add `--interval 2` to see gossip updates faster. After about 10 seconds, each node prints the peers it has discovered, along with their CPU and RAM usage:

```
--- node 9002: knows 2 peers (my cpu 12%, ram 82%) ---
   port 9000  cpu   13.0%  ram  82.4%  seen 3s ago
   port 9001  cpu   10.2%  ram  82.8%  seen 9s ago
```

### How it works

- **DHT discovery:** a new node contacts only its bootstrap node and sends `FIND_NODE`. The reply lists the peers closest to it by XOR distance. The node pings those peers and asks them the same question, until it knows most of the mesh. No peer list is hardcoded.
- **Gossip:** every 5 seconds each node measures its own CPU and RAM and sends them, plus a sample of known peers, to 3 random neighbours.

### Mid-project review: the two proofs

**Proof 1, network audit.** Starts 10 separate node processes. Only the bootstrap port is given to the others, and the script checks that every node found all 9 others.

```bash
python midproject/audit.py
```

Expected result: every node shows `9/9` peers found, then `PASS`.

**Proof 2, serialization check.** Starts 4 peer nodes and a client node. The client finds a peer through the DHT and sends it a pure-Python machine learning function (gradient descent) that only exists in the client's script. The result is compared with a local run.

```bash
python midproject/serialization_check.py
```

Expected result: the remote and local answers are identical, the function ran in a different process, and the output ends in `PASS`.

### Usage -week3
 
   import asyncio
   from meshweaver import Node
 
   def square(x):
       return x * x
 
   async def main():
       node = Node("127.0.0.1", 9101, seeds=[("127.0.0.1", 9102)])
       await node.start()
       await asyncio.sleep(3)              # let the mesh form
       print(await node.run(square, 7))    # 49, runs on the least-loaded node
       print(node.mesh_view())             # table of nodes, state, CPU, RAM
 
   asyncio.run(main())
 
   Run a live mesh in separate terminals:
 
   python run_node.py 9101
   python run_node.py 9102 9101      (port, then a seed node's port)
   python run_node.py 9103 9101
 
 
Configuration
 
   gossip_interval   5.0 s    How often load and peer lists are gossiped to 3 random neighbours
   hb_interval       1.0 s    Heartbeat period
   hb_timeout        3.5 s    Silence after which a peer is declared dead
   max_attempts      4        Re-route attempts per task
   exec_timeout      300 s    Maximum wait for a task result
   load_fn           psutil   Function returning (cpu, ram); override for testing
 
 
## Usage Week4
- **Mutual TLS (mTLS) Transport (security.py, secure_mesh.py):* Encrypted all peer-to-peer node communication using TLS/SSL with  certificate-based authentication. Plaintext TCP connections, missing client certificates, and certificates signed by untrusted/rogue CAs are automatically refused.
- **Cryptographic Task Signing & Replay Protection (security.py):* All task execution requests require valid cryptographic signatures from authorized senders before deserialization or execution. Includes nonce tracking to reject replayed packets, target-node validation, and sender allow-list enforcement.
- **Certificate Generation Utility (make_certs.py, certs/):* Automated local CA and per-node certificate/key generation for zero-dependency edge deployment and local testing.
- **Secured Task Scheduling & Failover (mesh_scheduler.py):* Integrated lowest-CPU task routing and heartbeat failure recovery over authenticated, encrypted peer channels.
- **Live Terminal Dashboard (dashboard.py):* Built a real-time CLI dashboard using rich displaying live mesh topology, node health/load metrics, and task execution states (queued, running, completed, failed/re-routed).

## Verification and Demo:
# 1. Generate local certificates (if not already present)
python week4/make_certs.py

# 2. Run the Week 4 security verification suite
python week4/demo_week4.py

# 3. Launch the live CLI dashboard / secured mesh scheduler
python week4/dashboard.py
  
## Security notes

- Deserializing task payloads runs code. Later weeks verify an HMAC signature before any payload is unpickled, so only nodes with the shared secret can send tasks. The Week 1 demo does not do this yet, so run it only on your own machine.

## License

MIT

## Known limitations (so far)

- The DHT uses a flat peer table with XOR-distance lookups instead of full k-buckets.
- UDP messages are not signed or encrypted yet, so run the mesh only on a trusted network. Signing and TLS are planned for Week 4.
- Dead nodes are not removed yet. They only show a growing "seen ... ago" time. Heartbeat detection and task re-routing are planned for Week 3.
