"""Background readers for a set of topics, decoding every record to JSON into a per-topic :class:`MessageStore`.

Partitions are assigned manually, like ``kcat -C``: there is no group membership, and a reader is positioned at an
exact offset (the end of each partition, or the beginning) before :meth:`ProtoConsumer.start` returns, so every
message produced after that is seen. librdkafka requires a ``group.id`` even for manual assignment; a unique one
is generated and never committed.
"""

import logging
import threading
import time
import uuid
from collections.abc import Iterable, Mapping
from typing import Any, Self

from confluent_kafka import KafkaError, KafkaException

from .client import (
    LIBRDKAFKA_LOGGER,
    ConsumerFactory,
    ConsumerLike,
    TopicPartition,
    describe_error,
    headers_of,
    kafka_consumer,
)
from .matchers import MatchType, create_matcher
from .proto import ProtoSupport, undecodable
from .settings import KafkaSettings
from .store import Matcher, MessageStore, Received, SearchResult
from .topics import TopicSpec, topic_map

__all__ = ["ConsumerStartError", "ProtoConsumer"]

log = logging.getLogger(__name__)

_POLL_SECONDS = 0.3
_FAIL_CODES = {KafkaError._AUTHENTICATION, KafkaError.SASL_AUTHENTICATION_FAILED, KafkaError.TOPIC_AUTHORIZATION_FAILED}


class ConsumerStartError(RuntimeError):
    """A reader could not start (connection, TLS, authentication, unknown topic)."""


class _ErrorLog:
    """Keeps the last client errors reported through ``error_cb`` (they explain timeouts)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._errors: list[str] = []
        self.fatal: str | None = None

    def __call__(self, err: KafkaError) -> None:
        text = describe_error(err)
        with self._lock:
            if text not in self._errors:
                self._errors = [*self._errors, text][-5:]
        if err.fatal() or err.code() in _FAIL_CODES:
            self.fatal = text
        log.debug("kafka client error: %s", text)

    def text(self) -> str:
        with self._lock:
            return "; ".join(self._errors)


class _Reader:
    def __init__(self, owner: ProtoConsumer, spec: TopicSpec, store: MessageStore) -> None:
        self.owner = owner
        self.spec = spec
        self.store = store
        self.ready = threading.Event()
        self.stop_requested = threading.Event()
        self.start_failure: str | None = None
        self.errors = _ErrorLog()
        self.thread = threading.Thread(
            target=self.run, name=f"kafkaproto-reader-{owner.name}-{spec.alias}", daemon=True
        )

    def run(self) -> None:
        errors = self.errors
        consumer: ConsumerLike | None = None
        try:
            consumer = self.owner._new_client("reader", self.spec, errors)
            partitions = self.owner._assign_at(
                consumer,
                self.spec,
                errors,
                "beginning" if self.owner.from_beginning else "end",
                timeout=self.owner._start_timeout,
            )
            log.info(
                "[%s] reading %d partition(s) of %s from the %s",
                self.spec.alias,
                len(partitions),
                self.spec.topic,
                "beginning" if self.owner.from_beginning else "end",
            )
        except Exception as e:
            self.start_failure = self.owner._explain(e, errors)
            log.error("[%s] reader failed to start: %s", self.spec.alias, self.start_failure)
            self.store.fail(self.start_failure)
            self.ready.set()
            _close(consumer)
            return
        self.ready.set()
        try:
            while not self.stop_requested.is_set():
                msg = consumer.poll(_POLL_SECONDS)
                if errors.fatal:
                    raise KafkaException(errors.fatal)
                if msg is None:
                    continue
                if err := msg.error():
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    if err.fatal() or err.code() in _FAIL_CODES:
                        raise KafkaException(err)
                    log.warning("[%s] %s", self.spec.alias, describe_error(err))
                    continue
                self.owner._handle(self.spec, self.store, msg)
        except Exception as e:
            if not self.stop_requested.is_set():
                text = self.owner._explain(e, errors)
                log.error("[%s] reader stopped: %s", self.spec.alias, text)
                self.store.fail(f"reader stopped: {text}")
        finally:
            _close(consumer)


def _metadata(c: ConsumerLike, topic: str, timeout: float, errors: _ErrorLog) -> Any:
    """Topic metadata, asked in short attempts: librdkafka reports the reason of a failure (TLS, SASL) through
    ``error_cb``, which only runs inside ``poll()``."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            return c.list_topics(topic, timeout=max(0.5, min(3.0, deadline - time.monotonic())))
        except KafkaException:
            c.poll(0.2)  # serves error_cb
            if errors.fatal or time.monotonic() >= deadline:
                raise


def _close(c: ConsumerLike | None) -> None:
    if c is not None:
        try:
            c.close()
        except Exception as e:
            log.debug("close failed: %s", e)


class ProtoConsumer:
    """Reads the given topics in the background and keeps the decoded messages in memory.

    Use as a context manager, or call :meth:`start` and :meth:`stop`::

        with ProtoConsumer(settings, proto, "orders|dev.orders|com.example.Order") as c:
            found = c.wait_for("orders", MatchType.KEY_EQUALS, "42", timeout=30)
    """

    def __init__(
        self,
        settings: KafkaSettings,
        proto: ProtoSupport,
        topics: str | Iterable[TopicSpec] | Mapping[str, TopicSpec],
        *,
        name: str | None = None,
        from_beginning: bool = False,
        max_stored_per_topic: int = 10_000,
        factory: ConsumerFactory = kafka_consumer,
    ) -> None:
        self.settings = settings
        self.proto = proto
        self.name = name or settings.name
        self.topics = topic_map(topics)
        if not self.topics:
            raise ValueError(f"Kafka consumer '{self.name}': no topics")
        for spec in self.topics.values():
            proto.require(spec.type)
        self.from_beginning = from_beginning
        self._factory = factory
        self._stores = {alias: MessageStore(max_stored_per_topic) for alias in self.topics}
        self._readers: list[_Reader] = []
        self._lock = threading.Lock()
        self._running = False
        self._start_timeout = 60.0

    # ------------------------------------------------------------ lifecycle

    def start(self, timeout: float = 60) -> Self:
        """Starts all readers and waits until each is positioned.

        :raises ValueError: bad settings (credentials, truststore)
        :raises ConsumerStartError: a reader could not start; all readers are stopped then
        """
        with self._lock:
            if self._running:
                return self
            self.settings.client_config()  # fail once with a clear reason, not once per topic
            if certs := self.settings.check_truststore():
                log.info("Kafka consumer '%s' truststore trusts: %s", self.name, certs)
            self._running = True
            self._start_timeout = max(1.0, timeout - 1)
            self._readers = [_Reader(self, spec, self._stores[spec.alias]) for spec in self.topics.values()]
            for r in self._readers:
                r.thread.start()
            deadline = time.monotonic() + timeout
            all_ready = all(r.ready.wait(max(0.0, deadline - time.monotonic())) for r in self._readers)
            problem = next((f"[{r.spec.alias}] {r.start_failure}" for r in self._readers if r.start_failure), None)
            if problem is None and not all_ready:
                late = [r for r in self._readers if not r.ready.is_set()]
                problem = f"readers not ready within {timeout} s: " + ", ".join(
                    f"[{r.spec.alias}] {self._explain(TimeoutError('no metadata'), r.errors)}" for r in late
                )
        if problem is not None:
            self.stop()
            raise ConsumerStartError(f"Kafka consumer '{self.name}' failed to start: {problem}")
        log.info("Kafka consumer '%s' ready on %s", self.name, [str(s) for s in self.topics.values()])
        return self

    def stop(self, timeout: float = 8) -> None:
        """Stops the readers (the stored messages stay available)."""
        with self._lock:
            self._running = False
            readers, self._readers = self._readers, []
        for r in readers:
            r.stop_requested.set()
        for r in readers:
            r.thread.join(timeout)

    @property
    def running(self) -> bool:
        return self._running

    def __enter__(self) -> Self:
        return self.start()

    def __exit__(self, *exc: object) -> None:
        self.stop()

    # ------------------------------------------------------------ access

    @property
    def bootstrap(self) -> str:
        return self.settings.bootstrap

    @property
    def aliases(self) -> list[str]:
        return list(self.topics)

    def spec(self, alias: str) -> TopicSpec:
        """The topic of an alias; a helpful error for an unknown alias."""
        spec = self.topics.get((alias or "").strip())
        if spec is None:
            raise KeyError(f"Unknown topic alias '{alias}' in consumer '{self.name}'. Defined: {list(self.topics)}")
        return spec

    def store(self, alias: str) -> MessageStore:
        return self._stores[self.spec(alias).alias]

    def wait_for(
        self,
        alias: str,
        match: MatchType | str | Matcher = MatchType.ANY,
        expression: str = "",
        expected: str = "",
        *,
        timeout: float = 30,
        consume: bool = True,
        cancelled: Any = None,
    ) -> SearchResult:
        """Waits for a matching message on the topic of ``alias``; see :func:`create_matcher` for match types.

        ``match`` may also be any callable ``Received -> bool``.
        """
        matcher = match if callable(match) else create_matcher(match, expression, expected)
        return self.store(alias).wait_for(matcher, timeout, consume=consume, cancelled=cancelled)

    # ------------------------------------------------------------ last messages

    def last_messages(self, alias: str, count: int = 5, timeout: float = 30) -> list[Received]:
        """The last ``count`` messages now on the topic, like ``kcat -C -o-N -cN -e``.

        Uses a separate short-lived client, independent of the background reader and its store. With several
        partitions the newest ``count`` by timestamp are returned, oldest first. Offsets without a record
        (transaction markers of a transactional producer) are skipped: a partition that gave fewer than
        ``count`` records is read again with a twice larger window, down to its first offset.
        """
        spec = self.spec(alias)
        n = max(1, count)
        errors = _ErrorLog()
        client = self._new_client("last", spec, errors)
        deadline = time.monotonic() + timeout
        got: dict[int, dict[int, Any]] = {}
        try:
            marks = self._watermarks(client, spec, errors, timeout)
            window = {p: n for p, (low, high) in marks.items() if high > low}
            got = {p: {} for p in window}
            while window and time.monotonic() < deadline:
                starts = {p: max(marks[p][0], marks[p][1] - w) for p, w in window.items()}
                client.assign([TopicPartition(spec.topic, p, off) for p, off in starts.items()])
                pending = {p: marks[p][1] for p in window}
                while pending and time.monotonic() < deadline:
                    msg = client.poll(_POLL_SECONDS)
                    if (
                        msg is not None
                        and not msg.error()
                        and msg.partition() in pending
                        and msg.offset() < pending[msg.partition()]
                    ):
                        got[msg.partition()][msg.offset()] = msg
                    for tp in client.position([TopicPartition(spec.topic, p) for p in pending]):
                        if tp.offset >= 0 and tp.offset >= pending[tp.partition]:
                            del pending[tp.partition]
                if pending:
                    log.warning(
                        "[%s] last %d messages: not all partitions read within %s s: %s",
                        spec.alias,
                        n,
                        timeout,
                        sorted(pending),
                    )
                    break
                window = {p: w * 2 for p, w in window.items() if len(got[p]) < n and starts[p] > marks[p][0]}
        except Exception as e:
            raise ConsumerStartError(f"[{spec.alias}] last messages: {self._explain(e, errors)}") from e
        finally:
            _close(client)
        msgs = [m for per in got.values() for m in per.values()]
        msgs.sort(key=lambda m: (m.timestamp()[1], m.partition(), m.offset()))
        return [self._received(i, spec, m) for i, m in enumerate(msgs[-n:])]

    # ------------------------------------------------------------ internals

    def _new_client(self, role: str, spec: TopicSpec, errors: _ErrorLog) -> ConsumerLike:
        conf: dict[str, Any] = {
            "client.id": f"kafkaproto-{role}-{self.name}-{spec.alias}",
            "group.id": f"kafkaproto-{role}-{uuid.uuid4()}",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "error_cb": errors,
            "logger": LIBRDKAFKA_LOGGER,
        }
        conf.update(self.settings.client_config())
        return self._factory(conf)

    def _watermarks(
        self, c: ConsumerLike, spec: TopicSpec, errors: _ErrorLog, timeout: float
    ) -> dict[int, tuple[int, int]]:
        """Partition -> (low, high) watermark offsets of the topic."""
        md = _metadata(c, spec.topic, timeout, errors)
        tmd = md.topics.get(spec.topic)
        if tmd is None or tmd.error is not None or not tmd.partitions:
            reason = f" ({describe_error(tmd.error)})" if tmd is not None and tmd.error is not None else ""
            raise ConsumerStartError(f"topic '{spec.topic}' not found, or the user may not describe it{reason}")
        marks: dict[int, tuple[int, int]] = {}
        for p in sorted(tmd.partitions):
            low, high = c.get_watermark_offsets(TopicPartition(spec.topic, p), timeout=timeout)
            marks[p] = (low, high)
        return marks

    def _assign_at(
        self, c: ConsumerLike, spec: TopicSpec, errors: _ErrorLog, where: str, *, timeout: float = 30
    ) -> list[TopicPartition]:
        """Assigns all partitions at the exact first (``beginning``) or next (``end``) offset."""
        marks = self._watermarks(c, spec, errors, timeout)
        assignment = [
            TopicPartition(spec.topic, p, low if where == "beginning" else high) for p, (low, high) in marks.items()
        ]
        c.assign(assignment)
        return assignment

    def _received(self, seq: int, spec: TopicSpec, msg: Any) -> Received:
        return Received(
            seq,
            msg.topic(),
            msg.partition(),
            msg.offset(),
            _key(msg.key()),
            self._decode(spec, msg),
            msg.timestamp()[1],
            headers_of(msg.headers()),
        )

    def _decode(self, spec: TopicSpec, msg: Any) -> str:
        value = msg.value()
        if value is None:
            return "null"
        try:
            return self.proto.to_json(value, spec.type)
        except Exception as e:
            log.warning("[%s] cannot decode %s/%s as %s: %s", spec.alias, msg.partition(), msg.offset(), spec.type, e)
            return undecodable(value, str(e))

    def _handle(self, spec: TopicSpec, store: MessageStore, msg: Any) -> None:
        store.add(
            msg.topic(),
            msg.partition(),
            msg.offset(),
            _key(msg.key()),
            self._decode(spec, msg),
            msg.timestamp()[1],
            headers_of(msg.headers()),
        )
        log.debug("[%s] received %s/%s key=%s", spec.alias, msg.partition(), msg.offset(), msg.key())

    def _explain(self, e: BaseException, errors: _ErrorLog) -> str:
        text = describe_error(e)
        if client_errors := errors.text():
            text += f" (client errors: {client_errors})"
        if "SSL handshake failed" in text or "certificate verify failed" in text:
            text += self.settings.ssl_hint()
        return text

    def __repr__(self) -> str:
        return f"ProtoConsumer(name={self.name!r}, bootstrap={self.bootstrap!r}, topics={self.aliases})"


def _key(raw: bytes | str | None) -> str | None:
    if raw is None:
        return None
    return raw if isinstance(raw, str) else raw.decode("utf-8", errors="replace")
