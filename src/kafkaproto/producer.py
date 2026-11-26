"""Thread-safe producer: JSON -> protobuf -> the topic of an alias, waiting for the broker acknowledgement."""

import logging
import threading
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any, Self

from confluent_kafka import KafkaError, KafkaException

from .client import LIBRDKAFKA_LOGGER, ProducerFactory, describe_error, kafka_producer
from .proto import ProtoSupport, compact
from .settings import KafkaSettings
from .topics import TopicSpec, topic_map

__all__ = ["ProtoProducer", "SendError", "SendResult", "parse_headers"]

log = logging.getLogger(__name__)


class SendError(RuntimeError):
    """The broker did not acknowledge the record (error or timeout)."""


@dataclass(frozen=True, slots=True)
class SendResult:
    topic: str
    partition: int
    offset: int
    timestamp: int
    bytes: int
    """Size of the protobuf payload."""
    sent_json: str
    """The message as encoded on the wire, decoded back to compact JSON (shows the resolved ``Any`` types)."""


def parse_headers(text: str | None) -> dict[str, str]:
    """Record headers from ``name: value`` lines. ``#`` comments are skipped; an empty value means "not sent".

    :raises ValueError: a line without ``:``
    """
    out: dict[str, str] = {}
    for raw in (text or "").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        name, sep, value = line.partition(":")
        if not sep or not name.strip():
            raise ValueError(f"Header line must be 'name: value': {line}")
        if value.strip():
            out[name.strip()] = value.strip()
    return out


class ProtoProducer:
    """Sends JSON messages as protobuf to the topics of its aliases. One instance can be shared by threads::

    with ProtoProducer(settings, proto, "cmd|dev.commands|com.example.Command") as p:
        p.send("cmd", {"id": "1"}, key="k1", headers={"traceparent": "00-...-01"})
    """

    def __init__(
        self,
        settings: KafkaSettings,
        proto: ProtoSupport,
        topics: str | Iterable[TopicSpec] | Mapping[str, TopicSpec],
        *,
        name: str | None = None,
        acks: str = "all",
        ignore_unknown_fields: bool = False,
        extra: Mapping[str, Any] | None = None,
        factory: ProducerFactory = kafka_producer,
    ) -> None:
        self.settings = settings
        self.proto = proto
        self.name = name or settings.name
        self.topics = topic_map(topics)
        for spec in self.topics.values():
            proto.require(spec.type)  # fail early on a wrong type name
        self.ignore_unknown_fields = ignore_unknown_fields
        self._fatal: str | None = None
        conf: dict[str, Any] = {
            "client.id": f"kafkaproto-producer-{self.name}-{uuid.uuid4().hex[:8]}",
            "acks": (acks or "all").strip(),
            "error_cb": self._on_error,
            "logger": LIBRDKAFKA_LOGGER,
        }
        conf.update(settings.client_config())
        conf.update(extra or {})
        if certs := settings.check_truststore():
            log.info("Kafka producer '%s' truststore trusts: %s", self.name, certs)
        self._producer = factory(conf)
        self._stop = threading.Event()
        self._poller = threading.Thread(target=self._poll_loop, name=f"kafkaproto-producer-{self.name}", daemon=True)
        self._poller.start()
        log.info("Kafka producer '%s' created for %s", self.name, [str(s) for s in self.topics.values()])

    def _on_error(self, err: KafkaError) -> None:
        if err.fatal():
            self._fatal = describe_error(err)
        log.debug("kafka producer '%s' error: %s", self.name, describe_error(err))

    def _poll_loop(self) -> None:
        while not self._stop.is_set():
            self._producer.poll(0.1)

    @property
    def bootstrap(self) -> str:
        return self.settings.bootstrap

    @property
    def aliases(self) -> list[str]:
        return list(self.topics)

    def spec(self, alias: str) -> TopicSpec:
        spec = self.topics.get((alias or "").strip())
        if spec is None:
            raise KeyError(f"Unknown topic alias '{alias}' in producer '{self.name}'. Defined: {list(self.topics)}")
        return spec

    def send(
        self,
        alias: str,
        message: str | Mapping[str, Any],
        *,
        key: str | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float = 30,
    ) -> SendResult:
        """Encodes the message (JSON text or dict) and waits for the acknowledgement.

        :param key: ``None`` or ``""`` = no key
        :raises ValueError: the JSON does not match the message type
        :raises SendError: the broker reported an error, or no acknowledgement within ``timeout`` seconds
        """
        spec = self.spec(alias)
        payload = self.proto.from_json(message, spec.type, ignore_unknown_fields=self.ignore_unknown_fields)
        if self._fatal:
            raise SendError(f"Kafka producer '{self.name}' is unusable: {self._fatal}")
        done = threading.Event()
        outcome: dict[str, Any] = {}

        def delivered(err: KafkaError | None, msg: Any) -> None:
            outcome["err"], outcome["msg"] = err, msg
            done.set()

        try:
            self._producer.produce(
                spec.topic,
                value=payload,
                key=key.encode("utf-8") if key else None,
                headers=[(k, v.encode("utf-8")) for k, v in (headers or {}).items()] or None,
                on_delivery=delivered,
            )
        except (KafkaException, BufferError) as e:
            raise SendError(f"[{spec.alias}] cannot send to {spec.topic}: {describe_error(e)}") from e
        if not done.wait(timeout):
            raise SendError(
                f"[{spec.alias}] no acknowledgement from {self.bootstrap} for {spec.topic} within "
                f"{timeout} s" + (f": {self._fatal}" if self._fatal else "")
            )
        if outcome["err"] is not None:
            raise SendError(f"[{spec.alias}] send to {spec.topic} failed: {describe_error(outcome['err'])}")
        msg = outcome["msg"]
        try:
            sent = self.proto.to_json(payload, spec.type)
        except Exception:
            sent = message if isinstance(message, str) else compact(dict(message))
        return SendResult(msg.topic(), msg.partition(), msg.offset(), msg.timestamp()[1], len(payload), sent)

    def close(self, timeout: float = 5) -> None:
        """Flushes pending records and stops the delivery poller."""
        try:
            remaining = self._producer.flush(timeout)
            if remaining:
                log.warning("Kafka producer '%s' closed with %d undelivered record(s)", self.name, remaining)
        finally:
            self._stop.set()
            self._poller.join(2)
            log.info("Kafka producer '%s' closed", self.name)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"ProtoProducer(name={self.name!r}, bootstrap={self.bootstrap!r}, topics={self.aliases})"
