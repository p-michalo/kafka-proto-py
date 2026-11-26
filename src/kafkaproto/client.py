"""The small part of the confluent-kafka API the library uses, so tests and frameworks can plug in fakes."""

import logging
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Protocol, cast

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

__all__ = [
    "LIBRDKAFKA_LOGGER",
    "ConsumerFactory",
    "ConsumerLike",
    "ProducerFactory",
    "ProducerLike",
    "TopicPartition",
    "describe_error",
    "headers_of",
    "kafka_consumer",
    "kafka_producer",
]


LIBRDKAFKA_LOGGER = logging.getLogger("kafkaproto.librdkafka")
"""librdkafka log lines go here (served by ``poll()``) instead of stderr."""


class ConsumerLike(Protocol):
    def list_topics(self, topic: str | None = None, timeout: float = -1) -> Any: ...

    def get_watermark_offsets(
        self, partition: TopicPartition, timeout: float = -1, cached: bool = False
    ) -> tuple[int, int]: ...

    def assign(self, partitions: list[TopicPartition]) -> None: ...

    def position(self, partitions: list[TopicPartition]) -> list[TopicPartition]: ...

    def poll(self, timeout: float = -1) -> Any: ...

    def close(self) -> None: ...


class ProducerLike(Protocol):
    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        *,
        headers: Sequence[tuple[str, bytes]] | None = None,
        on_delivery: Callable[..., None] | None = None,
    ) -> None: ...

    def poll(self, timeout: float = -1) -> int: ...

    def flush(self, timeout: float = -1) -> int: ...


type ConsumerFactory = Callable[[dict[str, Any]], ConsumerLike]
type ProducerFactory = Callable[[dict[str, Any]], ProducerLike]


def kafka_consumer(conf: dict[str, Any]) -> ConsumerLike:
    """Production factory: a real :class:`confluent_kafka.Consumer`."""
    return cast(ConsumerLike, Consumer(conf))


def kafka_producer(conf: dict[str, Any]) -> ProducerLike:
    """Production factory: a real :class:`confluent_kafka.Producer`."""
    return cast(ProducerLike, Producer(conf))


def headers_of(raw: Sequence[tuple[str, bytes | None]] | Mapping[str, bytes | None] | None) -> dict[str, str]:
    """Record headers as UTF-8 text; a repeated header keeps its last value."""
    if not raw:
        return {}
    items = raw.items() if isinstance(raw, Mapping) else raw
    return {k: "" if v is None else v.decode("utf-8", errors="replace") for k, v in items}


def describe_error(e: BaseException | KafkaError) -> str:
    """Readable text of an exception chain or a :class:`KafkaError`."""
    if isinstance(e, KafkaError):
        return f"{e.name()}: {e.str()}"
    parts: list[str] = []
    cur: BaseException | None = e
    while cur is not None and len(parts) < 8:
        arg = cur.args[0] if cur.args and isinstance(cur.args[0], KafkaError) else None
        parts.append(f"{type(cur).__name__}: {describe_error(arg) if arg is not None else cur}")
        cur = cur.__cause__ or cur.__context__
    return " <- ".join(parts)
