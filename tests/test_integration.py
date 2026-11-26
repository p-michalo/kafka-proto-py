"""End-to-end on a real broker (SASL_SSL + SCRAM-SHA-512 + PKCS12 truststore). Start one with
``python tests/broker/run_broker.py`` and set the printed ``KAFKAPROTO_*`` variables."""

import json
import os
import uuid
from pathlib import Path

import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from conftest import ENVELOPE

from kafkaproto import (
    ConsumerStartError,
    KafkaSettings,
    MatchType,
    ProtoConsumer,
    ProtoProducer,
    Secrets,
    steps,
    trace,
)

pytestmark = [
    pytest.mark.kafka,
    pytest.mark.skipif(not os.environ.get("KAFKAPROTO_BOOTSTRAP"), reason="KAFKAPROTO_BOOTSTRAP not set"),
]


@pytest.fixture(scope="module")
def settings() -> KafkaSettings:
    env = Secrets(fallback=os.environ)  # the same lookup a framework would use, here only environment variables
    return KafkaSettings(
        env.get("KAFKAPROTO_BOOTSTRAP"),
        name="itest",
        username=env.get("KAFKAPROTO_USER"),
        password=env.get("KAFKAPROTO_PASSWORD"),
        truststore_location=env.get("KAFKAPROTO_TRUSTSTORE"),
        truststore_password=env.get("KAFKAPROTO_TRUSTSTORE_PASSWORD"),
    )


@pytest.fixture(scope="module")
def topics(settings: KafkaSettings) -> str:
    suffix = uuid.uuid4().hex[:8]
    names = [f"it.orders.{suffix}", f"it.commands.{suffix}"]
    admin = AdminClient(settings.client_config())
    for f in admin.create_topics([NewTopic(n, num_partitions=2, replication_factor=1) for n in names]).values():
        f.result(30)
    yield f"orders|{names[0]}|{ENVELOPE}\ncmd|{names[1]}|{ENVELOPE}"
    for f in admin.delete_topics(names).values():
        f.result(30)


def test_send_and_wait_by_trace(settings, proto, topics) -> None:
    t, s = trace.new_trace_id(), trace.new_span_id()
    with ProtoConsumer(settings, proto, topics).start(30) as c, ProtoProducer(settings, proto, topics) as p:
        sent = steps.send_message(
            p, "orders", {"traceId": trace.uber(t, s), "name": "first"}, key="k1", headers=trace.trace_headers(t, s)
        )
        assert sent.success, sent.response
        # what a tracing bridge forwards: same trace, new span, our span as parent
        p.send("cmd", {"traceId": f"{t}:{trace.new_span_id()}:{s}:1", "name": "bridged"})
        got = steps.wait_for_message(c, "cmd", MatchType.TRACE_ID, "", t, timeout=20, var="r")
        assert got.success, got.response
        assert trace.parent_span_id_of(json.loads(got.variables["r_full"])["traceId"]) == s
        hdr = c.wait_for("orders", MatchType.TRACE_ID, "$.missing", t, timeout=20).found
        assert hdr is not None and hdr.key == "k1" and hdr.headers["traceparent"] == trace.traceparent(t, s)


def test_last_messages_with_transaction_markers(settings, proto, topics) -> None:
    topic = topics.splitlines()[1].split("|")[1]
    tx = Producer(settings.client_config() | {"transactional.id": f"it-{uuid.uuid4()}"})
    tx.init_transactions(30)
    for i in range(6):  # one transaction per message: every commit leaves a marker offset
        tx.begin_transaction()
        tx.produce(topic, proto.from_json({"name": f"tx{i}"}, ENVELOPE), key=f"t{i}", partition=i % 2)
        tx.commit_transaction(30)
    c = ProtoConsumer(settings, proto, topics)
    names = [m.value.get("name") for m in c.last_messages("cmd", 4, timeout=20)]
    assert names[-4:] == ["tx2", "tx3", "tx4", "tx5"], names
    r = steps.last_messages(c, "cmd", 2, compare_to='{"name":"tx5"}')
    assert r.success and r.message.endswith("latest equals expected: true"), r.response


def test_wrong_password_fails_fast(settings, proto, topics) -> None:
    bad = KafkaSettings(
        settings.bootstrap,
        name="itest-bad",
        username=settings.username,
        password="wrong",
        truststore_location=settings.truststore_location,
        truststore_password=settings.truststore_password,
    )
    with pytest.raises(ConsumerStartError, match=r"(?i)authentication"):
        ProtoConsumer(bad, proto, topics).start(30)


def test_wrong_truststore_gives_hint(settings, proto, topics, tmp_path: Path) -> None:
    from test_tls import make_ca, truststore_p12

    truststore_p12(tmp_path / "other.p12", make_ca("Other CA")[1], "pw")
    bad = KafkaSettings(
        settings.bootstrap,
        name="itest-ts",
        username=settings.username,
        password=settings.password,
        truststore_location=str(tmp_path / "other.p12"),
        truststore_password="pw",
        extra={"broker.address.family": "v4"},
    )
    with pytest.raises(ConsumerStartError, match="does not trust the certificate of localhost:9093"):
        ProtoConsumer(bad, proto, topics).start(15)
