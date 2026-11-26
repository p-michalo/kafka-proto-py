"""Consumer, producer, steps and registry on the in-memory Kafka (the confluent-kafka client API)."""

import json
import threading

import pytest
from conftest import ENVELOPE, TOPICS, FakeCluster

from kafkaproto import (
    ConsumerStartError,
    KafkaSettings,
    MatchType,
    ProtoConsumer,
    ProtoProducer,
    ProtoSupport,
    Registry,
    SendError,
    steps,
    trace,
)


def _consumer(settings, proto, cluster: FakeCluster, **kw) -> ProtoConsumer:
    return ProtoConsumer(settings, proto, TOPICS, factory=cluster.consumer, **kw)


def _producer(settings, proto, cluster: FakeCluster) -> ProtoProducer:
    return ProtoProducer(settings, proto, TOPICS, factory=cluster.producer)


def test_reader_starts_at_end_and_sees_new_messages(settings, proto: ProtoSupport, cluster: FakeCluster) -> None:
    cluster.append("dev.orders", proto.from_json('{"name":"old"}', ENVELOPE), b"k0")
    with _consumer(settings, proto, cluster) as c, _producer(settings, proto, cluster) as p:
        assert cluster.configs[0]["group.id"].startswith("kafkaproto-reader-")
        assert cluster.configs[0]["enable.auto.commit"] is False and cluster.configs[0]["sasl.password"] == "pw-secret"
        sent = p.send("orders", {"name": "new", "count": 7}, key="k1", headers={"uber-trace-id": "a:b:0:1"})
        assert (sent.topic, sent.offset, json.loads(sent.sent_json)) == ("dev.orders", 1, {"name": "new", "count": "7"})
        r = c.wait_for("orders", MatchType.KEY_EQUALS, "k1", timeout=5)
        assert r.found is not None and r.found.value == {"name": "new", "count": "7"}
        assert dict(r.found.headers) == {"uber-trace-id": "a:b:0:1"}
        assert c.wait_for("orders", MatchType.CONTAINS, "old", timeout=0.3).code == "TIMEOUT"  # before start


def test_from_beginning_and_undecodable(settings, proto, cluster) -> None:
    cluster.append("dev.orders", proto.from_json('{"name":"old"}', ENVELOPE))
    cluster.append("dev.orders", b"\xff\xff\xff", partition=1)
    cluster.append("dev.orders", None, partition=1)
    with _consumer(settings, proto, cluster, from_beginning=True) as c:
        values = [c.wait_for("orders", timeout=5).found.json for _ in range(3)]
    assert '{"name":"old"}' in values and "null" in values
    bad = json.loads(next(v for v in values if "_decodeError" in v))
    assert bad["_rawBase64"] == "////"


def test_start_errors(settings, proto, cluster) -> None:
    with pytest.raises(ConsumerStartError, match=r"topic 'dev\.none' not found.*UNKNOWN_TOPIC_OR_PART"):
        ProtoConsumer(settings, proto, "x|dev.none|test.v1.Envelope", factory=cluster.consumer).start(5)
    cluster.fail_auth = True
    with pytest.raises(ConsumerStartError, match="SASL authentication error: bad user"):
        _consumer(settings, proto, cluster).start(5)
    with pytest.raises(ValueError, match=r"not found in test\.desc"):
        ProtoConsumer(settings, proto, "x|t|no.Type", factory=cluster.consumer)
    with pytest.raises(ValueError, match="password is empty"):
        ProtoConsumer(KafkaSettings("h:1", username="u"), proto, TOPICS, factory=cluster.consumer).start(5)


def test_last_messages_across_partitions_with_offset_gaps(settings, proto, cluster) -> None:
    cluster.gap_after = True  # like a transactional producer: commit markers leave offsets without records
    for i, part in enumerate([0, 1, 0, 1, 0]):
        cluster.append("dev.orders", proto.from_json({"name": f"m{i}"}, ENVELOPE), f"k{i}".encode(), part, ts=1000 + i)
    c = _consumer(settings, proto, cluster)
    last = c.last_messages("orders", 3, timeout=5)
    assert [m.key for m in last] == ["k2", "k3", "k4"]  # newest 3 by timestamp, oldest first
    assert [m.key for m in c.last_messages("orders", 10, timeout=5)] == ["k0", "k1", "k2", "k3", "k4"]
    assert c.last_messages("cmd", 2, timeout=5) == []


def test_producer_errors(settings, proto, cluster) -> None:
    with _producer(settings, proto, cluster) as p:
        with pytest.raises(ValueError, match=r"does not match test\.v1\.Envelope"):
            p.send("orders", '{"nope":1}')
        with pytest.raises(KeyError, match="Unknown topic alias 'x'"):
            p.send("x", "{}")
        cluster.partitions.pop("dev.commands")
        with pytest.raises(SendError, match="UNKNOWN_TOPIC_OR_PART"):
            p.send("cmd", "{}", timeout=5)


def test_steps_send_wait_extract_and_trace(settings, proto, cluster) -> None:
    t, s = trace.new_trace_id(), trace.new_span_id()
    with _consumer(settings, proto, cluster) as c, _producer(settings, proto, cluster) as p:
        sent = steps.send_message(
            p,
            "orders",
            {"traceId": trace.uber(t, s), "name": '{"inner":[1,2]}'},
            key="k1",
            headers=f"# trace\nuber-trace-id: {trace.uber(t, s)}\nempty:",
        )
        assert sent.success and sent.code == "OK", sent.response
        assert sent.request.startswith("== SEND TO ==") and "Topic : dev.orders" in sent.request
        assert (
            "Kafka : app1SiteA (broker:443)" in sent.request
            and f"  uber-trace-id: {trace.uber(t, s)}" in sent.request
            and "empty" not in sent.request
        )
        assert sent.response_headers["offset"] == "0" and sent.message.startswith("Sent to dev.orders partition 0")

        # the bridge continues the trace with a new span and our span as parent
        bridged = f"{t}:{trace.new_span_id()}:{s}:1"
        p.send("cmd", {"traceId": bridged, "name": "out"})
        found = steps.wait_for_message(c, "cmd", MatchType.TRACE_ID, "", t, timeout=5, var="res", extract="$.name")
        assert found.success and found.response == "out" and found.variables["res"] == '{"key":null,"message":"out"}'
        assert json.loads(found.variables["res_full"])["traceId"] == bridged
        assert trace.parent_span_id_of(json.loads(found.variables["res_full"])["traceId"]) == s

        got = steps.wait_for_message(c, "orders", MatchType.KEY_EQUALS, "k1", timeout=5, var="o", extract="$.name")
        assert got.success and json.loads(got.response) == {"inner": [1, 2]}  # a JSON string is unwrapped
        assert json.loads(got.variables["o_headers"]) == {"uber-trace-id": trace.uber(t, s)}
        assert got.response_headers["header uber-trace-id"] == trace.uber(t, s)

        p.send("orders", {"name": "x"}, key="k2")
        bad = steps.wait_for_message(c, "orders", MatchType.KEY_EQUALS, "k2", timeout=5, extract="$.missing")
        assert bad.code == "EXTRACT_FAILED" and "Whole message:" in bad.response and not bad.success


def test_steps_failures_are_results(settings, proto, cluster) -> None:
    with _consumer(settings, proto, cluster) as c, _producer(settings, proto, cluster) as p:
        p.send("orders", {"name": "actual", "count": 1})
        r = steps.wait_for_message(c, "orders", MatchType.JSON_EQUALS, '{"name":"expected","count":1}', timeout=0.5)
        assert r.code == "TIMEOUT" and not r and "Differences: expected vs latest message" in r.response
        assert '$.name: expected "expected", actual "actual"' in r.response
        assert (
            steps.wait_for_message(c, "nope", timeout=0).request.startswith("== RECEIVE FROM ==")
            and "Topic : ? (not resolved:" in steps.wait_for_message(c, "nope").request
        )
        assert steps.wait_for_message(c, "orders", "bad-type").code == "ERROR"
        assert steps.send_message(p, "orders", "{}", headers="no colon").code == "BAD_HEADERS"
        assert steps.send_message(p, "orders", '{"x":1}').code == "INVALID_JSON"
        ev = threading.Event()
        ev.set()
        assert steps.wait_for_message(c, "cmd", timeout=5, cancelled=ev).code == "CANCELLED"


def test_steps_last_messages_compare(settings, proto, cluster) -> None:
    for name in ("a", "b" * 300):
        cluster.append("dev.commands", proto.from_json({"name": name}, ENVELOPE), b"k")
    r = steps.last_messages(
        _consumer(settings, proto, cluster), "cmd", 2, compare_to='{"name":"a"}', max_string_chars=20
    )
    assert r.success and r.message == "2 message(s); latest equals expected: false"
    assert r.variables["last_count"] == "2" and r.variables["last_1_equals"] == "true"
    assert r.variables["last_2_equals"] == "false" and "...[cut 280 chars]" in r.response
    assert "==> EQUALS expected" in r.response and "==> DIFFERS from expected:" in r.response


def test_registry(settings, proto, cluster) -> None:
    other = KafkaSettings("b2:443", name="app2SiteA", username="u", password="p")
    with Registry() as reg:
        c1 = reg.add_consumer(_consumer(settings, proto, cluster)).start(5)
        assert reg.consumer() is c1 and reg.consumer("app1SiteA") is c1
        reg.add_consumer(_consumer(other, proto, cluster))
        with pytest.raises(KeyError, match="2 consumers are registered"):
            reg.consumer()
        with pytest.raises(ValueError, match="already registered"):
            reg.add_consumer(_consumer(settings, proto, cluster))
        reg.add_producer(_producer(settings, proto, cluster))
        assert reg.producer().name == "app1SiteA"
    assert not c1.running
