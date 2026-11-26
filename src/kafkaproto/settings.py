"""Connection settings shared by consumers and producers, converted to librdkafka (confluent-kafka) config."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from functools import cached_property

from .paths import PathLike, resolve
from .truststore import TrustStore, load_truststore

__all__ = ["SASL_MECHANISMS", "SECURITY_PROTOCOLS", "KafkaSettings", "parse_extra"]

SECURITY_PROTOCOLS = ("SASL_SSL", "SASL_PLAINTEXT", "SSL", "PLAINTEXT")
SASL_MECHANISMS = ("SCRAM-SHA-512", "SCRAM-SHA-256", "PLAIN")


def parse_extra(extra: str | Mapping[str, str] | None) -> dict[str, str]:
    """Extra client properties: a mapping, or ``key=value`` lines (blank lines and ``#`` comments ignored).

    :raises ValueError: a line without ``=``
    """
    if extra is None:
        return {}
    if isinstance(extra, Mapping):
        return {str(k): str(v) for k, v in extra.items()}
    out: dict[str, str] = {}
    for line_no, raw in enumerate(extra.splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.partition("=")
        if not sep or not key.strip():
            raise ValueError(f"Extra properties line {line_no}: expected key=value, got: {line}")
        out[key.strip()] = value.strip()
    return out


@dataclass(frozen=True)
class KafkaSettings:
    """One Kafka connection.

    ``truststore_location`` may be relative to ``base_dir``. ``extra`` holds librdkafka properties that are added
    last (they override the generated ones). ``repr`` never shows the passwords.
    """

    bootstrap: str
    name: str = "default"
    security_protocol: str = "SASL_SSL"
    sasl_mechanism: str = "SCRAM-SHA-512"
    username: str = ""
    password: str = field(default="", repr=False)
    truststore_location: str = ""
    truststore_password: str = field(default="", repr=False)
    truststore_type: str = "PKCS12"
    hostname_check: bool = True
    extra: str | Mapping[str, str] | None = None
    base_dir: PathLike | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "security_protocol", (self.security_protocol or "SASL_SSL").strip().upper())
        object.__setattr__(self, "sasl_mechanism", (self.sasl_mechanism or "SCRAM-SHA-512").strip().upper())
        object.__setattr__(self, "name", (self.name or "default").strip())

    @property
    def uses_sasl(self) -> bool:
        return self.security_protocol.startswith("SASL")

    @property
    def uses_ssl(self) -> bool:
        return self.security_protocol.endswith("SSL")

    @property
    def truststore_path(self) -> str:
        """The absolute truststore path (relative = to ``base_dir``), or ``""``."""
        return resolve(self.truststore_location, self.base_dir)

    @cached_property
    def _truststore(self) -> TrustStore | None:
        if not self.uses_ssl or not self.truststore_path:
            return None
        return load_truststore(self.name, self.truststore_path, self.truststore_password, self.truststore_type)

    def check_truststore(self) -> list[str]:
        """Opens the truststore (SSL only) and returns its certificates (subject + expiry); ``[]`` when none is set.

        :raises ValueError: missing file, wrong password, no certificates
        """
        ts = self._truststore
        return [] if ts is None else ts.describe()

    def client_config(self) -> dict[str, str]:
        """librdkafka properties: bootstrap, security, SASL, TLS, then ``extra``.

        :raises ValueError: no bootstrap, an unusable truststore, or SASL without user/password
        """
        if not self.bootstrap.strip():
            raise ValueError(f"Kafka '{self.name}': bootstrap servers are not set")
        if self.security_protocol not in SECURITY_PROTOCOLS:
            raise ValueError(
                f"Kafka '{self.name}': unknown security protocol '{self.security_protocol}' "
                f"(use one of {', '.join(SECURITY_PROTOCOLS)})"
            )
        conf = {"bootstrap.servers": self.bootstrap.strip(), "security.protocol": self.security_protocol}
        extra = parse_extra(self.extra)
        if self.uses_sasl:
            conf["sasl.mechanism"] = self.sasl_mechanism
            if "sasl.username" not in extra:
                # Fail fast: with an empty SCRAM password the client only logs an error and retries until timeout.
                if not self.username.strip():
                    raise ValueError(
                        f"Kafka '{self.name}': user is empty (required for "
                        f"{self.security_protocol}/{self.sasl_mechanism})"
                    )
                if not self.password:
                    raise ValueError(
                        f"Kafka '{self.name}': password is empty (required for "
                        f"{self.security_protocol}/{self.sasl_mechanism})"
                    )
                conf["sasl.username"] = self.username.strip()
                conf["sasl.password"] = self.password
        if self.uses_ssl:
            ts = self._truststore
            if ts is not None:
                conf["ssl.ca.pem"] = ts.pem
            if not self.hostname_check:
                conf["ssl.endpoint.identification.algorithm"] = "none"
        conf.update(extra)
        return conf

    def ssl_hint(self, secrets_diagnostics: str = "") -> str:
        """Explains a TLS handshake failure: which truststore did not trust which bootstrap."""
        if not self.truststore_path:
            return (
                f" - NO TRUSTSTORE IS SET for Kafka '{self.name}', so the system CA store was used and it does "
                f"not know the CA of {self.bootstrap}. Check where the truststore setting comes from"
                + (f"; {secrets_diagnostics}" if secrets_diagnostics else "")
            )
        return (
            f" - the truststore {self.truststore_path} does not trust the certificate of {self.bootstrap}: "
            "it must contain the CA of THIS Kafka (are the truststores of two clusters swapped?)"
        )

    def __str__(self) -> str:
        return (
            f"KafkaSettings(name={self.name}, bootstrap={self.bootstrap}, security={self.security_protocol}, "
            f"mechanism={self.sasl_mechanism}, user={self.username}, password=<{len(self.password)} chars>, "
            f"truststore={self.truststore_location})"
        )
