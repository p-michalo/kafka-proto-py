"""Starts the integration-test broker in Docker and prints the environment for ``pytest -m kafka``.

    python tests/broker/run_broker.py          # start (certificates are made in tests/broker/certs)
    python tests/broker/run_broker.py --stop

The test CA, the broker keystore and the client truststore (PKCS12, like a keytool truststore) are generated
here; they are test-only and not committed.
"""

import datetime as dt
import subprocess
import sys
import time
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import pkcs12
from cryptography.x509.oid import NameOID

HERE = Path(__file__).resolve().parent
CERTS = HERE / "certs"
NAME = "kafkaproto-test-broker"
IMAGE = "apache/kafka:3.9.0"


def _cert(subject: str, issuer: x509.Name | None, key, sign_key, ca: bool) -> x509.Certificate:
    now = dt.datetime.now(dt.UTC)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, subject)])
    b = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(issuer or name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(days=1))
        .not_valid_after(now + dt.timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True)
    )
    if not ca:
        b = b.add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost")]), critical=False)
    return b.sign(sign_key, hashes.SHA256())


def make_certs() -> None:
    CERTS.mkdir(exist_ok=True)
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca = _cert("kafkaproto test CA", None, ca_key, ca_key, True)
    key = ec.generate_private_key(ec.SECP256R1())
    broker = _cert("localhost", ca.subject, key, ca_key, False)
    (CERTS / "broker.p12").write_bytes(
        pkcs12.serialize_key_and_certificates(
            b"broker", key, broker, [ca], serialization.BestAvailableEncryption(b"broker-store")
        )
    )
    (CERTS / "truststore.p12").write_bytes(
        pkcs12.serialize_java_truststore(
            [pkcs12.PKCS12Certificate(ca, b"ca")], serialization.BestAvailableEncryption(b"trust-store")
        )
    )
    (CERTS / "ca.crt").write_bytes(ca.public_bytes(serialization.Encoding.PEM))


def start() -> None:
    make_certs()
    subprocess.run(["docker", "rm", "-f", NAME], capture_output=True)
    subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--name",
            NAME,
            "-p",
            "9093:9093",
            "-v",
            f"{HERE}:/broker:ro",
            "-v",
            f"{CERTS}:/certs:ro",
            "--entrypoint",
            "bash",
            IMAGE,
            "/broker/entrypoint.sh",
        ],
        check=True,
    )
    for _ in range(90):
        logs = subprocess.run(["docker", "logs", NAME], capture_output=True, text=True).stdout
        if "Kafka Server started" in logs:
            break
        time.sleep(1)
    else:
        sys.exit("broker did not start:\n" + logs[-3000:])
    print("set these for pytest -m kafka:")
    print("KAFKAPROTO_BOOTSTRAP=localhost:9093")
    print("KAFKAPROTO_USER=tester")
    print("KAFKAPROTO_PASSWORD=tester-secret")
    print(f"KAFKAPROTO_TRUSTSTORE={CERTS / 'truststore.p12'}")
    print("KAFKAPROTO_TRUSTSTORE_PASSWORD=trust-store")


if __name__ == "__main__":
    if "--stop" in sys.argv:
        subprocess.run(["docker", "rm", "-f", NAME], check=False)
    else:
        start()
