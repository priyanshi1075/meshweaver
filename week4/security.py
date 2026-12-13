"""
MeshWeaver - Week 4 security layer

  * A private Certificate Authority (CA) issues one certificate per node.
  * Every connection uses MUTUAL TLS: both sides must present a CA-signed certificate.
  * Every message (task request AND reply) is signed with the sender's private key.
    The receiver checks the signature BEFORE unpickling anything, because
    unpickling attacker-controlled bytes means running attacker-controlled code.
  * Requests carry a timestamp + random nonce + target name, so a captured
    request cannot be replayed, or replayed against a different node.

Needs:  pip install cryptography
"""
import datetime
import ipaddress
import os
import ssl
import struct
import time
from dataclasses import dataclass
from pathlib import Path

import cloudpickle
from cryptography import x509
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

DOMAIN = b"meshweaver-v1|"        # prefix mixed into every signature (domain separation)
MAX_FRAME = 16 * 1024 * 1024      # refuse frames bigger than 16 MB
MAX_SKEW = 30                     # seconds of allowed clock difference between nodes


class SecurityError(Exception):
    """Base class: the message was rejected for security reasons."""


class BadSignature(SecurityError):
    pass


class ReplayError(SecurityError):
    pass


class Unauthorized(SecurityError):
    pass


# --------------------------------------------------------------------------
# Certificate authority + node certificates
# --------------------------------------------------------------------------
def _name(cn):
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])


def _save_key(path, key):
    path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    try:
        os.chmod(path, 0o600)  # owner-only on Linux/Mac (ignored on Windows)
    except OSError:
        pass


def _save_cert(path, cert):
    path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))


def create_ca(directory, cn="MeshWeaver Root CA", days=365):
    d = Path(directory)
    d.mkdir(parents=True, exist_ok=True)
    key = ec.generate_private_key(ec.SECP256R1())
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(_name(cn))
        .issuer_name(_name(cn))
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=days))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True, key_cert_sign=True, crl_sign=True,
                content_commitment=False, key_encipherment=False, data_encipherment=False,
                key_agreement=False, encipher_only=False, decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        .sign(key, hashes.SHA256())
    )
    _save_cert(d / "ca.pem", cert)
    _save_key(d / "ca.key", key)
    return cert, key


def load_ca(directory):
    d = Path(directory)
    cert = x509.load_pem_x509_certificate((d / "ca.pem").read_bytes())
    key = serialization.load_pem_private_key((d / "ca.key").read_bytes(), None)
    return cert, key


def issue_node_cert(directory, name, ca_cert, ca_key, days=90):
    """Create <name>.pem and <name>.key, signed by the CA."""
    d = Path(directory)
    key = ec.generate_private_key(ec.SECP256R1())
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(_name(name))
        .issuer_name(ca_cert.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=days))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True, key_cert_sign=False, crl_sign=False,
                content_commitment=False, key_encipherment=False, data_encipherment=False,
                key_agreement=False, encipher_only=False, decipher_only=False,
            ),
            critical=True,
        )
        # every node is both a TLS server (runs tasks) and a TLS client (submits tasks)
        .add_extension(
            x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH, ExtendedKeyUsageOID.CLIENT_AUTH]),
            critical=False,
        )
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.DNSName(name), x509.DNSName("localhost"),
                 x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
            ),
            critical=False,
        )
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_cert.public_key()), critical=False
        )
        .sign(ca_key, hashes.SHA256())
    )
    _save_cert(d / f"{name}.pem", cert)
    _save_key(d / f"{name}.key", key)


def init_mesh_credentials(directory, node_names):
    """Create the CA (if missing) and a certificate for every name in node_names."""
    d = Path(directory)
    if not (d / "ca.pem").exists():
        create_ca(d)
    ca_cert, ca_key = load_ca(d)
    for name in node_names:
        issue_node_cert(d, name, ca_cert, ca_key)


# --------------------------------------------------------------------------
# A node's own identity: TLS contexts + signing
# --------------------------------------------------------------------------
class NodeIdentity:
    def __init__(self, directory, name):
        d = Path(directory)
        self.name = name
        self.ca_path = d / "ca.pem"
        self.cert_path = d / f"{name}.pem"
        self.key_path = d / f"{name}.key"
        self._key = serialization.load_pem_private_key(self.key_path.read_bytes(), None)

    def server_ssl(self):
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.load_cert_chain(self.cert_path, self.key_path)
        ctx.load_verify_locations(cafile=self.ca_path)  # trust ONLY our mesh CA
        ctx.verify_mode = ssl.CERT_REQUIRED             # mutual TLS: clients must have a cert
        return ctx

    def client_ssl(self):
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.load_verify_locations(cafile=self.ca_path)  # trust ONLY our mesh CA
        ctx.load_cert_chain(self.cert_path, self.key_path)
        # Mesh nodes have changing IPs, so we do not check hostnames. Trust comes from
        # "this certificate was issued by our private CA" (verify_mode stays CERT_REQUIRED).
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_REQUIRED
        return ctx

    def sign(self, data):
        return self._key.sign(DOMAIN + data, ec.ECDSA(hashes.SHA256()))


@dataclass
class PeerIdentity:
    """Who is on the other end of a TLS connection (already verified against the CA)."""
    cn: str
    public_key: object

    def verify(self, signature, data):
        try:
            self.public_key.verify(signature, DOMAIN + data, ec.ECDSA(hashes.SHA256()))
        except (InvalidSignature, TypeError, ValueError):
            raise BadSignature(f"invalid signature (claimed sender: {self.cn})")


def peer_identity(writer):
    ssl_obj = writer.get_extra_info("ssl_object")
    der = ssl_obj.getpeercert(binary_form=True) if ssl_obj else None
    if not der:
        raise SecurityError("peer presented no certificate")
    cert = x509.load_der_x509_certificate(der)
    cn = cert.subject.get_attributes_for_oid(NameOID.COMMON_NAME)[0].value
    return PeerIdentity(cn, cert.public_key())


# --------------------------------------------------------------------------
# Signed message framing:  [4B length][2B sig length][signature][pickled payload]
# --------------------------------------------------------------------------
def make_frame(identity, obj):
    payload = cloudpickle.dumps(obj)
    sig = identity.sign(payload)
    body = struct.pack("!H", len(sig)) + sig + payload
    return struct.pack("!I", len(body)) + body


async def send_signed(writer, identity, obj):
    writer.write(make_frame(identity, obj))
    await writer.drain()


async def recv_signed(reader, peer):
    (n,) = struct.unpack("!I", await reader.readexactly(4))
    if n > MAX_FRAME:
        raise SecurityError("frame too large")
    body = await reader.readexactly(n)
    if len(body) < 2:
        raise BadSignature("truncated frame")
    (sig_len,) = struct.unpack("!H", body[:2])
    if 2 + sig_len > len(body):
        raise BadSignature("truncated frame")
    signature, payload = body[2:2 + sig_len], body[2 + sig_len:]
    peer.verify(signature, payload)      # 1) check the signature ...
    return cloudpickle.loads(payload)    # 2) ... only then unpickle


# --------------------------------------------------------------------------
# Replay protection + counters
# --------------------------------------------------------------------------
class ReplayGuard:
    def __init__(self, max_skew=MAX_SKEW):
        self.max_skew = max_skew
        self._seen = {}  # nonce -> expiry time

    def check(self, nonce, ts):
        now = time.time()
        if not isinstance(nonce, str) or not isinstance(ts, (int, float)):
            raise ReplayError("malformed request")
        if abs(now - ts) > self.max_skew:
            raise ReplayError("stale timestamp (replay or clock skew)")
        for n in [n for n, exp in self._seen.items() if exp < now]:
            del self._seen[n]
        if nonce in self._seen:
            raise ReplayError("replayed request (nonce already used)")
        self._seen[nonce] = now + 2 * self.max_skew


@dataclass
class SecurityStats:
    verified: int = 0
    bad_signature: int = 0
    replay: int = 0
    unauthorized: int = 0

    @property
    def rejected(self):
        return self.bad_signature + self.replay + self.unauthorized