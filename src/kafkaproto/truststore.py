"""Checks a truststore before Kafka uses it and converts it to PEM for librdkafka.

librdkafka reads CA certificates as PEM, so a PKCS12 truststore (made by keytool or openssl) is converted in
memory. A broken truststore fails at once with the real reason: missing file, wrong password, no certificates.
"""

import datetime as dt
from dataclasses import dataclass
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives.serialization import Encoding, pkcs12

__all__ = ["TRUSTSTORE_TYPES", "TrustStore", "load_truststore"]

TRUSTSTORE_TYPES = ("PKCS12", "PEM")


@dataclass(frozen=True, slots=True)
class TrustStore:
    """Loaded trusted certificates."""

    location: Path
    certificates: tuple[x509.Certificate, ...]

    @property
    def pem(self) -> str:
        """All certificates as one PEM text (for ``ssl.ca.pem``)."""
        return "".join(c.public_bytes(Encoding.PEM).decode("ascii") for c in self.certificates)

    def describe(self) -> list[str]:
        """One line per certificate: subject and expiry date, marked EXPIRED when it is."""
        now = dt.datetime.now(dt.UTC)
        out = []
        for c in self.certificates:
            until = c.not_valid_after_utc
            out.append(
                f"{c.subject.rfc4514_string()} (valid until {until:%Y-%m-%d}{' - EXPIRED' if until < now else ''})"
            )
        return out


def _type_of(location: Path, store_type: str | None) -> str:
    t = (store_type or "").strip().upper()
    if t in ("", "AUTO"):
        return "PEM" if location.suffix.lower() in (".pem", ".crt", ".cer") else "PKCS12"
    if t in ("P12", "PFX"):
        return "PKCS12"
    return t


def load_truststore(
    name: str, location: str | Path, password: str | None, store_type: str | None = "PKCS12"
) -> TrustStore:
    """Opens the truststore of the Kafka config ``name``.

    :param store_type: ``PKCS12`` (also for keytool-made ``.p12``), ``PEM``, or ``None``/``AUTO`` = by extension
    :raises ValueError: with a readable reason when the truststore cannot be used
    """
    path = Path(location)
    prefix = f"Kafka '{name}': truststore {path} "
    if not path.is_file():
        raise ValueError(prefix + "not found (check the path)")
    kind = _type_of(path, store_type)
    data = path.read_bytes()
    match kind:
        case "PKCS12":
            try:
                bundle = pkcs12.load_pkcs12(data, password.encode("utf-8") if password else None)
            except ValueError as e:
                shown = "password is empty" if not password else f"{len(password)} chars"
                raise ValueError(prefix + f"cannot be opened: wrong truststore password or not PKCS12 ({shown})") from e
            certs = tuple(c.certificate for c in bundle.additional_certs)
            if not certs:
                only_key = " (only a key entry: this is a keystore)" if bundle.key is not None else ""
                raise ValueError(
                    prefix + "contains no trusted certificates" + only_key + " - import the CA with: "
                    "keytool -importcert -alias ca -file ca.crt -keystore <file> -storetype PKCS12"
                )
        case "PEM":
            try:
                certs = tuple(x509.load_pem_x509_certificates(data))
            except ValueError as e:
                raise ValueError(prefix + f"cannot be read as PEM: {e}") from e
            if not certs:
                raise ValueError(prefix + "contains no certificates")
        case "JKS":
            raise ValueError(
                prefix + "is JKS, which librdkafka cannot read - convert it: keytool -importkeystore "
                "-srckeystore <file>.jks -destkeystore <file>.p12 -deststoretype PKCS12"
            )
        case _:
            raise ValueError(prefix + f"has an unknown type '{store_type}' (use PKCS12 or PEM)")
    return TrustStore(path, certs)
