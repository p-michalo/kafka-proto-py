"""Test fixtures: a descriptor set built in code and an in-memory Kafka with the confluent-kafka client API."""

import threading
import time
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import pytest
from confluent_kafka import KafkaError, TopicPartition
from google.protobuf import any_pb2, descriptor_pb2

from kafkaproto import KafkaSettings, ProtoSupport

F = descriptor_pb2.FieldDescriptorProto


def _field(name: str, number: int, ftype: int, type_name: str = "", repeated: bool = False) -> F:
    f = F(name=name, number=number, type=ftype, label=F.LABEL_REPEATED if repeated else F.LABEL_OPTIONAL)
    if type_name:
        f.type_name = type_name
    return f


def descriptor_set(include_any: bool = True) -> descriptor_pb2.FileDescriptorSet:
    fp = descriptor_pb2.FileDescriptorProto(
        name="test/v1/model.proto", package="test.v1", syntax="proto3", dependency=["google/protobuf/any.proto"]
    )
    inner = fp.message_type.add(name="Inner")
    inner.field.append(_field("data", 1, F.TYPE_STRING))
    env = fp.message_type.add(name="Envelope")
    env.field.extend(
        [
            _field("trace_id", 1, F.TYPE_STRING),
            _field("count", 2, F.TYPE_INT64),
            _field("payload", 3, F.TYPE_MESSAGE, ".google.protobuf.Any"),
            _field("items", 4, F.TYPE_MESSAGE, ".test.v1.Inner", repeated=True),
            _field("name", 5, F.TYPE_STRING),
            _field("active", 6, F.TYPE_BOOL),
        ]
    )
    nested = env.nested_type.add(name="Meta")
    nested.field.append(_field("source", 1, F.TYPE_STRING))
    fds = descriptor_pb2.FileDescriptorSet()
    if include_any:
        any_fp = descriptor_pb2.FileDescriptorProto()
        any_pb2.DESCRIPTOR.CopyToProto(any_fp)
        fds.file.append(any_fp)
    fds.file.append(fp)
    return fds


ENVELOPE = "test.v1.Envelope"


@pytest.fixture(scope="session")
def proto() -> ProtoSupport:
    return ProtoSupport(descriptor_set(), "test.desc")


@pytest.fixture
def desc_file(tmp_path: Any) -> Any:
    p = tmp_path / "model.desc"
    p.write_bytes(descriptor_set().SerializeToString())
    return p


# ---------------------------------------------------------------- in-memory Kafka


@dataclass
class Record:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None
    headers: list[tuple[str, bytes]] | None
    ts: int

    def as_message(self) -> FakeMessage:
        return FakeMessage(self)


class FakeMessage:
    def __init__(self, r: Record | None = None, err: KafkaError | None = None) -> None:
        self._r, self._err = r, err

    def topic(self) -> str:
        return self._r.topic

    def partition(self) -> int:
        return self._r.partition

    def offset(self) -> int:
        return self._r.offset

    def key(self) -> bytes | None:
        return self._r.key

    def value(self) -> bytes | None:
        return self._r.value

    def headers(self) -> list[tuple[str, bytes]] | None:
        return self._r.headers

    def timestamp(self) -> tuple[int, int]:
        return (1, self._r.ts)

    def error(self) -> KafkaError | None:
        return self._err


@dataclass
class FakeCluster:
    """Topics -> partitions -> records. ``gap_after`` simulates transaction markers (offsets with no record)."""

    partitions: dict[str, int] = field(default_factory=dict)
    log: dict[tuple[str, int], list[Record]] = field(default_factory=dict)
    next_offset: dict[tuple[str, int], int] = field(default_factory=dict)
    lock: threading.Lock = field(default_factory=threading.Lock)
    configs: list[dict[str, Any]] = field(default_factory=list)
    gap_after: bool = False
    fail_auth: bool = False

    def create(self, topic: str, partitions: int = 1) -> None:
        self.partitions[topic] = partitions
        for p in range(partitions):
            self.log[(topic, p)] = []
            self.next_offset[(topic, p)] = 0

    def append(
        self,
        topic: str,
        value: bytes | None,
        key: bytes | None = None,
        partition: int = 0,
        headers: list[tuple[str, bytes]] | None = None,
        ts: int | None = None,
    ) -> Record:
        with self.lock:
            off = self.next_offset[(topic, partition)]
            r = Record(topic, partition, off, key, value, headers, ts if ts is not None else int(time.time() * 1000))
            self.log[(topic, partition)].append(r)
            self.next_offset[(topic, partition)] = off + (2 if self.gap_after else 1)
            return r

    def consumer(self, conf: dict[str, Any]) -> FakeConsumer:
        self.configs.append(conf)
        return FakeConsumer(self, conf)

    def producer(self, conf: dict[str, Any]) -> FakeProducer:
        self.configs.append(conf)
        return FakeProducer(self)


class FakeConsumer:
    def __init__(self, cluster: FakeCluster, conf: dict[str, Any]) -> None:
        self.c, self.conf = cluster, conf
        self.pos: dict[int, int] = {}
        self.topic = ""
        self.closed = False

    def list_topics(self, topic: str | None = None, timeout: float = -1) -> Any:
        if self.c.fail_auth:
            self.conf["error_cb"](KafkaError(KafkaError._AUTHENTICATION, "SASL authentication error: bad user"))
            raise __import__("confluent_kafka").KafkaException(KafkaError(KafkaError._TRANSPORT, "timed out"))
        if topic not in self.c.partitions:
            return SimpleNamespace(
                topics={topic: SimpleNamespace(error=KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART), partitions={})}
            )
        return SimpleNamespace(
            topics={
                topic: SimpleNamespace(error=None, partitions={p: object() for p in range(self.c.partitions[topic])})
            }
        )

    def get_watermark_offsets(self, tp: TopicPartition, timeout: float = -1, cached: bool = False) -> tuple[int, int]:
        with self.c.lock:
            return 0, self.c.next_offset[(tp.topic, tp.partition)]

    def assign(self, partitions: list[TopicPartition]) -> None:
        self.topic = partitions[0].topic if partitions else ""
        self.pos = {tp.partition: tp.offset for tp in partitions}

    def position(self, partitions: list[TopicPartition]) -> list[TopicPartition]:
        return [TopicPartition(tp.topic, tp.partition, self.pos.get(tp.partition, -1001)) for tp in partitions]

    def poll(self, timeout: float = -1) -> FakeMessage | None:
        end = time.monotonic() + max(0.0, timeout)
        while True:
            with self.c.lock:
                for p, at in sorted(self.pos.items()):
                    for r in self.c.log[(self.topic, p)]:
                        if r.offset >= at:
                            self.pos[p] = r.offset + 1
                            return r.as_message()
                    self.pos[p] = max(at, self.c.next_offset[(self.topic, p)])  # skip markers at the end
            if time.monotonic() >= end:
                return None
            time.sleep(0.01)

    def close(self) -> None:
        self.closed = True


class FakeProducer:
    def __init__(self, cluster: FakeCluster) -> None:
        self.c = cluster
        self.pending: list[Any] = []
        self.lock = threading.Lock()

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        *,
        headers: Any = None,
        on_delivery: Any = None,
    ) -> None:
        if topic not in self.c.partitions:
            with self.lock:
                self.pending.append((on_delivery, KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART), None))
            return
        r = self.c.append(topic, value, key, headers=headers)
        with self.lock:
            self.pending.append((on_delivery, None, r.as_message()))

    def poll(self, timeout: float = -1) -> int:
        with self.lock:
            items, self.pending = self.pending, []
        for cb, err, msg in items:
            cb(err, msg)
        if not items:
            time.sleep(min(max(timeout, 0), 0.02))
        return len(items)

    def flush(self, timeout: float = -1) -> int:
        self.poll(0)
        return 0


@pytest.fixture
def cluster() -> FakeCluster:
    c = FakeCluster()
    c.create("dev.orders", partitions=2)
    c.create("dev.commands")
    return c


@pytest.fixture
def settings() -> KafkaSettings:
    return KafkaSettings("broker:443", name="app1SiteA", username="tester", password="pw-secret")


TOPICS = "orders|dev.orders|test.v1.Envelope\ncmd|dev.commands|test.v1.Envelope"
