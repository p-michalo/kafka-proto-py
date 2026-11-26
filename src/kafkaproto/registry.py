"""Named consumers and producers for one test run, closed together (the role of the JMeter config elements)."""

import logging
import threading
from typing import Self

from .consumer import ProtoConsumer
from .producer import ProtoProducer

__all__ = ["Registry"]

log = logging.getLogger(__name__)


class Registry:
    """Holds consumers and producers by name. No global state: create one per test run (or per session).

    A lookup with an empty name returns the only registered one of that kind::

        with Registry() as reg:
            reg.add_consumer(ProtoConsumer(...)).start()
            reg.consumer().wait_for(...)
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._consumers: dict[str, ProtoConsumer] = {}
        self._producers: dict[str, ProtoProducer] = {}

    def add_consumer(self, consumer: ProtoConsumer) -> ProtoConsumer:
        with self._lock:
            if consumer.name in self._consumers:
                raise ValueError(f"A consumer named '{consumer.name}' is already registered")
            self._consumers[consumer.name] = consumer
        return consumer

    def add_producer(self, producer: ProtoProducer) -> ProtoProducer:
        with self._lock:
            if producer.name in self._producers:
                raise ValueError(f"A producer named '{producer.name}' is already registered")
            self._producers[producer.name] = producer
        return producer

    @staticmethod
    def _pick[T](items: dict[str, T], name: str | None, kind: str) -> T:
        key = (name or "").strip()
        if not key:
            if len(items) == 1:
                return next(iter(items.values()))
            raise KeyError(f"No {kind} name given and {len(items)} {kind}s are registered: {list(items)}")
        if key not in items:
            raise KeyError(f"No {kind} named '{key}'. Registered: {list(items)}")
        return items[key]

    def consumer(self, name: str | None = None) -> ProtoConsumer:
        with self._lock:
            return self._pick(self._consumers, name, "consumer")

    def producer(self, name: str | None = None) -> ProtoProducer:
        with self._lock:
            return self._pick(self._producers, name, "producer")

    def close(self) -> None:
        """Stops all consumers and closes all producers; one failure does not stop the others."""
        with self._lock:
            consumers, self._consumers = list(self._consumers.values()), {}
            producers, self._producers = list(self._producers.values()), {}
        for c in consumers:
            try:
                c.stop()
            except Exception as e:
                log.warning("Stopping consumer '%s' failed: %s", c.name, e)
        for p in producers:
            try:
                p.close()
            except Exception as e:
                log.warning("Closing producer '%s' failed: %s", p.name, e)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
