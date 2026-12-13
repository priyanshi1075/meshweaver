"""
Create a private CA and one certificate per node.

    python make_certs.py node1 node2 node3
    python make_certs.py --dir certs worker4        # add a node later (reuses the same CA)

Output (in ./certs by default):
    ca.pem / ca.key       the mesh CA. Keep ca.key OFF the worker nodes.
    <node>.pem / .key     that node's certificate and private key

Each node needs only: ca.pem + its own <node>.pem + <node>.key
NEVER commit these files to GitHub (see .gitignore lines in the notes).
"""
import argparse

from security import init_mesh_credentials

parser = argparse.ArgumentParser()
parser.add_argument("names", nargs="+", help="node names, e.g. node1 node2")
parser.add_argument("--dir", default="certs")
args = parser.parse_args()

init_mesh_credentials(args.dir, args.names)
print(f"Created certificates in ./{args.dir}/ for: {', '.join(args.names)}")