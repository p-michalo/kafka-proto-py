"""Truststores (PKCS12 from cryptography and from keytool, PEM), settings, and a real librdkafka TLS handshake."""

import contextlib
import datetime as dt
import ipaddress
import shutil
import socket
import ssl
import subprocess
import threading
from pathlib import Path

import pytest
from conftest import TOPICS
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import pkcs12
from cryptography.x509.oid import NameOID

from kafkaproto import ConsumerStartError, KafkaSettings, ProtoConsumer, Secrets, load_truststore

KEYTOOL = shutil.which("keytool") or next(
    (str(p) for p in Path("C:/Program Files/Java").glob("jdk-*/bin/keytool.exe")), None
)


def _name(cn: str) -> x509.Name:
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])


def make_ca(cn: str = "Test CA") -> tuple[ec.EllipticCurvePrivateKey, x509.Certificate]:
    key = ec.generate_private_key(ec.SECP256R1())
    now = dt.datetime.now(dt.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(_name(cn))
        .issuer_name(_name(cn))
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(days=1))
        .not_valid_after(now + dt.timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    return key, cert


def make_server(
    ca_key: ec.EllipticCurvePrivateKey, ca: x509.Certificate
) -> tuple[ec.EllipticCurvePrivateKey, x509.Certificate]:
    key = ec.generate_private_key(ec.SECP256R1())
    now = dt.datetime.now(dt.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(_name("localhost"))
        .issuer_name(ca.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(days=1))
        .not_valid_after(now + dt.timedelta(days=30))
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.DNSName("localhost"), x509.IPAddress(ipaddress.IPv4Address("127.0.0.1"))]
            ),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )
    return key, cert


def truststore_p12(path: Path, ca: x509.Certificate, password: str) -> Path:
    path.write_bytes(
        pkcs12.serialize_java_truststore(
            [pkcs12.PKCS12Certificate(ca, b"ca")], serialization.BestAvailableEncryption(password.encode())
        )
    )
    return path


@pytest.fixture(scope="module")
def ca() -> tuple[ec.EllipticCurvePrivateKey, x509.Certificate]:
    return make_ca()


def test_truststore_p12_pem_and_errors(tmp_path: Path, ca) -> None:
    _, cert = ca
    ts = load_truststore("k", truststore_p12(tmp_path / "ts.p12", cert, "secret2"), "secret2")
    assert ts.describe()[0].startswith("CN=Test CA (valid until ") and "BEGIN CERTIFICATE" in ts.pem
    (tmp_path / "ca.pem").write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    assert load_truststore("k", tmp_path / "ca.pem", None, "AUTO").certificates[0] == cert
    with pytest.raises(ValueError, match=r"Kafka 'k': truststore .*nope\.p12 not found"):
        load_truststore("k", tmp_path / "nope.p12", "x")
    with pytest.raises(ValueError, match=r"wrong truststore password or not PKCS12 \(3 chars\)"):
        load_truststore("k", tmp_path / "ts.p12", "bad")
    key, _ = ca
    (tmp_path / "keystore.p12").write_bytes(
        pkcs12.serialize_key_and_certificates(b"me", key, cert, None, serialization.BestAvailableEncryption(b"secret1"))
    )
    with pytest.raises(ValueError, match=r"no trusted certificates \(only a key entry"):
        load_truststore("k", tmp_path / "keystore.p12", "secret1")
    with pytest.raises(ValueError, match="is JKS"):
        load_truststore("k", tmp_path / "ts.p12", "x", "JKS")


@pytest.mark.skipif(KEYTOOL is None, reason="keytool not found")
def test_truststore_made_by_keytool(tmp_path: Path, ca) -> None:
    """The .p12 files of the JMeter plugin are made by keytool: they must load the same way."""
    _, cert = ca
    (tmp_path / "ca.crt").write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    subprocess.run(
        [
            KEYTOOL,
            "-importcert",
            "-noprompt",
            "-alias",
            "ca",
            "-file",
            str(tmp_path / "ca.crt"),
            "-keystore",
            str(tmp_path / "kt.p12"),
            "-storetype",
            "PKCS12",
            "-storepass",
            "changeit",
        ],
        check=True,
        capture_output=True,
    )
    ts = load_truststore("k", tmp_path / "kt.p12", "changeit", "PKCS12")
    assert ts.certificates == (cert,)


def test_settings_client_config(tmp_path: Path, ca) -> None:
    truststore_p12(tmp_path / "ts.p12", ca[1], "pw")
    s = KafkaSettings(
        "h:443",
        name="app1SiteA",
        username="u",
        password="p",
        truststore_location="ts.p12",
        truststore_password="pw",
        hostname_check=False,
        base_dir=tmp_path,
        extra="# c\nsocket.timeout.ms=5000\nsasl.mechanism=SCRAM-SHA-256",
    )
    conf = s.client_config()
    assert conf["security.protocol"] == "SASL_SSL" and conf["sasl.username"] == "u" and conf["sasl.password"] == "p"
    assert conf["sasl.mechanism"] == "SCRAM-SHA-256" and conf["socket.timeout.ms"] == "5000"  # extra wins
    assert conf["ssl.endpoint.identification.algorithm"] == "none" and "BEGIN CERTIFICATE" in conf["ssl.ca.pem"]
    assert s.truststore_path == str(tmp_path / "ts.p12") and s.check_truststore()[0].startswith("CN=Test CA")
    assert "p'" not in repr(s) and "password=<1 chars>" in str(s)
    plain = KafkaSettings("h:9092", security_protocol="plaintext").client_config()
    assert plain == {"bootstrap.servers": "h:9092", "security.protocol": "PLAINTEXT"}


def test_settings_fail_fast() -> None:
    with pytest.raises(ValueError, match="bootstrap servers are not set"):
        KafkaSettings(" ").client_config()
    with pytest.raises(ValueError, match="user is empty"):
        KafkaSettings("h:1", name="n").client_config()
    with pytest.raises(ValueError, match=r"'n': password is empty \(required for SASL_SSL/SCRAM-SHA-512\)"):
        KafkaSettings("h:1", name="n", username="u").client_config()
    with pytest.raises(ValueError, match="unknown security protocol"):
        KafkaSettings("h:1", security_protocol="TLS").client_config()
    with pytest.raises(ValueError, match="expected key=value"):
        KafkaSettings("h:1", security_protocol="PLAINTEXT", extra="oops").client_config()


def test_empty_truststore_hint_names_secrets_file(tmp_path: Path) -> None:
    (tmp_path / "secrets.properties").write_text("kafka.app1.sitea.pass=SECRETVALUE\nkafka.siteb.truststore=\n")
    sec = Secrets("secrets.properties", base_dir=tmp_path, fallback={})
    s = KafkaSettings(
        "h:443",
        name="app1SiteA",
        username="u",
        password=sec.get("kafka.app1.sitea.pass"),
        truststore_location=sec.get("kafka.siteb.truststore"),
    )
    hint = s.ssl_hint(sec.diagnostics())
    assert "NO TRUSTSTORE IS SET for Kafka 'app1SiteA'" in hint and "(found)" in hint
    assert "kafka.siteb.truststore" in hint and "SECRETVALUE" not in hint


# ---------------------------------------------------------------- real librdkafka handshake


class TlsServer:
    """Accepts TLS connections (no Kafka protocol) so librdkafka gets as far as the handshake."""

    def __init__(self, tmp: Path, key: ec.EllipticCurvePrivateKey, cert: x509.Certificate) -> None:
        (tmp / "srv.key").write_bytes(
            key.private_bytes(
                serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
            )
        )
        (tmp / "srv.crt").write_bytes(cert.public_bytes(serialization.Encoding.PEM))
        self.ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        self.ctx.load_cert_chain(tmp / "srv.crt", tmp / "srv.key")
        self.sock = socket.create_server(("127.0.0.1", 0))
        self.port = self.sock.getsockname()[1]
        self.handshakes = 0
        self.stop = threading.Event()
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self) -> None:
        self.sock.settimeout(0.2)
        while not self.stop.is_set():
            try:
                conn, _ = self.sock.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            try:
                with self.ctx.wrap_socket(conn, server_side=True) as tls:
                    self.handshakes += 1
                    tls.settimeout(0.5)
                    with contextlib.suppress(TimeoutError, OSError):
                        tls.recv(1024)
            except ssl.SSLError, OSError:
                conn.close()

    def close(self) -> None:
        self.stop.set()
        self.sock.close()


@pytest.fixture
def tls_server(tmp_path: Path, ca):
    server = TlsServer(tmp_path, *make_server(*ca))
    yield server
    server.close()


def _consumer(proto, tmp_path: Path, port: int, truststore: str) -> ProtoConsumer:
    s = KafkaSettings(
        f"127.0.0.1:{port}",  # not "localhost": a network-less host may not resolve it
        name="app1SiteA",
        security_protocol="SSL",
        truststore_location=truststore,
        truststore_password="pw",
        base_dir=tmp_path,
        extra={"socket.connection.setup.timeout.ms": "3000", "broker.address.family": "v4"},
    )
    return ProtoConsumer(s, proto, TOPICS.splitlines()[0])


def test_untrusted_server_gives_ssl_hint(proto, tmp_path: Path, tls_server: TlsServer) -> None:
    _other_key, other_ca = make_ca("Other CA")
    truststore_p12(tmp_path / "other.p12", other_ca, "pw")
    with pytest.raises(ConsumerStartError) as e:
        _consumer(proto, tmp_path, tls_server.port, "other.p12").start(timeout=15)
    text = str(e.value)
    assert "SSL handshake failed" in text and "does not trust the certificate of 127.0.0.1:" in text, text
    assert tls_server.handshakes == 0


def test_trusted_server_passes_handshake(proto, tmp_path: Path, ca, tls_server: TlsServer) -> None:
    truststore_p12(tmp_path / "good.p12", ca[1], "pw")
    with pytest.raises(ConsumerStartError) as e:  # not a Kafka broker, but the TLS part must succeed
        _consumer(proto, tmp_path, tls_server.port, "good.p12").start(timeout=8)
    assert tls_server.handshakes >= 1, str(e.value)
    assert "does not trust" not in str(e.value)
