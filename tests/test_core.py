import base64
import json
import threading
import time

import pytest
from conftest import ENVELOPE, descriptor_set

from kafkaproto import (
    MatchType,
    MessageStore,
    ProtoSupport,
    Secrets,
    create_matcher,
    jsontools,
    parse_headers,
    parse_topics,
    resolve,
    trace,
)
from kafkaproto.topics import topic_map

# ---------------------------------------------------------------- trace


def test_trace_formats_and_parsing() -> None:
    t, s = trace.new_trace_id(), trace.new_span_id()
    assert len(t) == 32 and len(s) == 16 and int(t, 16) and int(s, 16)
    assert trace.uber(t, s) == f"{t}:{s}:0:1"
    assert trace.traceparent(t, s) == f"00-{t}-{s}-01"
    assert trace.trace_id_of(trace.uber(t, s)) == t
    assert trace.trace_id_of(trace.traceparent(t, s).upper()) == t
    assert trace.trace_id_of("abc:1:0:1") == "0" * 29 + "abc"
    assert trace.trace_id_of(f"{t}%3A{s}%3A0%3A1") == t
    assert trace.trace_id_of(" 20261117 ") == "20261117"
    assert trace.span_id_of(trace.uber(t, s)) == s
    assert trace.parent_span_id_of(f"{t}:{trace.new_span_id()}:{s}:1") == s
    assert trace.parent_span_id_of(trace.traceparent(t, s)) == ""
    assert trace.is_context(trace.uber(t, s)) and not trace.is_context("plain")
    assert trace.describe(f"{t}:aa:{s}:1") == f"trace={t} span=aa parent={s}"
    assert "not a Jaeger/W3C context" in trace.describe("x")


def test_same_trace_by_field_or_header() -> None:
    t = trace.new_trace_id()
    continued = f"{t}:{trace.new_span_id()}:{trace.new_span_id()}:1"  # the bridge continues the trace
    assert trace.same_trace(t, continued)
    assert trace.same_trace(trace.uber(t, "1"), continued)
    assert not trace.same_trace(t, trace.uber(trace.new_trace_id(), "1"))  # a new trace (parent 0)
    assert trace.same_trace(t, "unrelated", {"traceparent": trace.traceparent(t, "0" * 15 + "1")})
    assert trace.same_trace(t, None, {"uber-trace-id": continued})
    assert not trace.same_trace("", continued)
    assert trace.trace_headers(t, "ab") == {"uber-trace-id": f"{t}:ab:0:1", "traceparent": f"00-{t}-ab-01"}


# ---------------------------------------------------------------- topics, headers, paths


def test_topics() -> None:
    specs = parse_topics("# comment\n\n orders | dev.orders | a.B \ndev.cmd|a.C")
    assert [str(s) for s in specs] == ["orders|dev.orders|a.B", "dev.cmd|dev.cmd|a.C"]
    with pytest.raises(ValueError, match="line 1"):
        parse_topics("only-one")
    with pytest.raises(ValueError, match="must not be empty"):
        parse_topics("a||b")
    with pytest.raises(ValueError, match="Duplicate alias"):
        topic_map("a|t1|x\na|t2|x")


def test_headers() -> None:
    assert parse_headers("# c\nuber-trace-id: a:b:0:1\nempty:  \n x : y:z ") == {"uber-trace-id": "a:b:0:1", "x": "y:z"}
    with pytest.raises(ValueError, match="name: value"):
        parse_headers("no colon")


def test_paths(tmp_path) -> None:
    base = tmp_path / "tests"
    assert resolve("messages", base) == str(base / "messages")
    assert resolve("./messages/", base) == str(base / "messages")
    assert resolve("../model.desc", base) == str(tmp_path / "model.desc")
    assert resolve("a\\b.p12", base) == str(base / "a" / "b.p12")
    absolute = str(tmp_path / "x" / "y.desc")
    assert resolve(absolute, base) == absolute
    assert resolve(absolute.replace("\\", "/"), base) == absolute
    assert resolve("  ", base) == "" and resolve(None) == ""


# ---------------------------------------------------------------- secrets


def test_secrets_file_then_fallback(tmp_path) -> None:
    (tmp_path / "secrets.properties").write_text(
        "# comment\nkafka.app1.sitea.pass = p@ss,with=chars \nkafka.sitea.truststore=C:/ts/sitea.p12\n"
        "kafka.siteb.truststore=\nmulti = one \\\n    two\nesc=a\\tb\\u0041\n",
        encoding="utf-8",
    )
    env = {"kafka.app2.siteb.pass": "fromMapping", "KAFKA_APP3_PASS": "fromEnvName"}
    s = Secrets("secrets.properties", base_dir=tmp_path, fallback=env)
    assert s.get("kafka.app1.sitea.pass") == "p@ss,with=chars"
    assert s.get("multi") == "one two" and s.get("esc") == "a\tbA"
    assert s.get("kafka.app2.siteb.pass") == "fromMapping"
    assert s.get("kafka.app3.pass") == "fromEnvName"
    assert s.get("kafka.siteb.truststore") == ""  # empty in the file, nothing in the fallback
    assert s.first("kafka.app1.siteb.truststore", "kafka.sitea.truststore") == "C:/ts/sitea.p12"
    d = s.diagnostics()
    assert f"{tmp_path / 'secrets.properties'} (found)" in d
    assert "kafka.siteb.truststore" in d and "p@ss" not in d and "fromMapping" not in d
    assert "keys in the file: ['esc', 'kafka.app1.sitea.pass', 'kafka.sitea.truststore'" in d


def test_secrets_missing_file(tmp_path) -> None:
    s = Secrets("nope.properties", base_dir=tmp_path, fallback={"k": "v"})
    assert s.get("k") == "v" and s.get("other", "dflt") == "dflt"
    assert "(NOT FOUND; base folder:" in s.diagnostics()


def test_secrets_reload_on_change(tmp_path) -> None:
    f = tmp_path / "s.properties"
    f.write_text("a=1\n", encoding="utf-8")
    s = Secrets(f, fallback={})
    assert s.get("a") == "1"
    time.sleep(0.05)
    f.write_text("a=2\n", encoding="utf-8")
    import os

    os.utime(f, (time.time() + 5, time.time() + 5))
    assert s.get("a") == "2"


# ---------------------------------------------------------------- proto


def test_proto_roundtrip_with_any(proto: ProtoSupport) -> None:
    msg = {
        "traceId": "t1",
        "count": "12345678901234",
        "items": [{"data": "x"}],
        "active": True,
        "payload": {"@type": "type.googleapis.com/test.v1.Inner", "data": "inside"},
    }
    data = proto.from_json(json.dumps(msg), ENVELOPE)
    out = json.loads(proto.to_json(data, ENVELOPE))
    assert out == msg  # int64 as string, Any with @type, defaults omitted
    assert proto.from_json({"trace_id": "t1"}, ENVELOPE) == proto.from_json('{"traceId":"t1"}', ENVELOPE)
    assert "test.v1.Envelope.Meta" in proto.message_types()


def test_proto_errors(proto: ProtoSupport) -> None:
    with pytest.raises(ValueError, match=r"does not match test\.v1\.Envelope"):
        proto.from_json('{"nope": 1}', ENVELOPE)
    assert proto.from_json('{"nope": 1, "name": "n"}', ENVELOPE, ignore_unknown_fields=True)
    with pytest.raises(ValueError, match=r"Similar: \['test.v1.Envelope', 'test.v1.Envelope.Meta'\]"):
        proto.require("other.Envelope")
    with pytest.raises(Exception):  # noqa: B017 - DecodeError
        proto.to_json(b"\xff\xff\xff", ENVELOPE)


def test_proto_any_wrapper_and_unknown_any_type(proto: ProtoSupport) -> None:
    from google.protobuf import any_pb2

    inner = proto.from_json('{"data":"d"}', "test.v1.Inner")
    wrapper = any_pb2.Any(type_url="type.googleapis.com/test.v1.Inner", value=inner).SerializeToString()
    assert json.loads(proto.to_json(wrapper, ENVELOPE)) == {"data": "d"}  # the packed type decides
    env = proto.message_class(ENVELOPE)()
    env.payload.type_url = "type.googleapis.com/unknown.Type"
    env.payload.value = b"\x08\x01"
    out = json.loads(proto.to_json(env.SerializeToString(), ENVELOPE))
    assert out["_type"] == ENVELOPE and "_jsonConversionError" in out and base64.b64decode(out["_rawBase64"])


def test_proto_load_file_and_well_known_fallback(desc_file, tmp_path) -> None:
    assert ProtoSupport.load("model.desc", base_dir=tmp_path).find(ENVELOPE) is not None
    no_any = ProtoSupport(descriptor_set(include_any=False))  # any.proto from the protobuf runtime
    assert no_any.require(ENVELOPE)
    with pytest.raises(ValueError, match=r"Cannot read descriptor file .*none\.desc"):
        ProtoSupport.load("none.desc", base_dir=tmp_path)
    fds = descriptor_set()
    fds.file[1].dependency.append("company/missing.proto")
    with pytest.raises(ValueError, match="--include_imports"):
        ProtoSupport(fds)


# ---------------------------------------------------------------- jsontools


def test_differences_tolerate_proto_mapping() -> None:
    source = {
        "trace_id": "a",
        "count": 5,
        "zero": 0,
        "flag": False,
        "list": [],
        "obj": {},
        "n": None,
        "nested": {"inner_value": 1.0},
    }
    decoded = {"traceId": "a", "count": "5", "nested": {"innerValue": 1}}
    assert jsontools.differences(source, decoded) == []
    diff = jsontools.differences({"a": [1, 2], "b": "x", "c": {"d": 1}}, {"a": [1], "b": "y", "e": 2})
    assert diff == [
        "$.a: array size expected 2, actual 1",
        '$.b: expected "x", actual "y"',
        '$.c: expected {"d":1}, actual <missing>',
        "$.e: expected <missing>, actual 2",
    ]
    assert jsontools.differences("{bad", "{}")[0].startswith("$: expected is not valid JSON")
    assert not jsontools.equal({"a": True}, {"a": "x"})


def test_extract_and_shorten() -> None:
    msg = '{"id":1,"value":"{\\"x\\":[1,2]}","items":[{"data":"a"},{"data":"b"}]}'
    r = jsontools.extract(msg, "$.value")
    assert r.extracted == '{"x":[1,2]}' and json.loads(r.remainder) == {
        "id": 1,
        "items": [{"data": "a"}, {"data": "b"}],
    }
    assert jsontools.extract(msg, "$.items[1].data").extracted == "b"
    assert jsontools.extract(msg, "$").remainder == "{}"
    with pytest.raises(
        ValueError, match=r"not found.*Top-level fields: \['id', 'value', 'items'\].*\$\.items\[0\]\.data"
    ):
        jsontools.extract(msg, "$.data")
    with pytest.raises(ValueError, match="single node"):
        jsontools.extract(msg, "$.items[*].data")
    short = jsontools.shorten('{"img":"' + "A" * 300 + '","n":1}', 10)
    assert '"AAAAAAAAAA...[cut 290 chars]"' in short and jsontools.shorten("not json", 10) == "not json"
    assert jsontools.key_and_message(None, '{"a":1}') == '{"key":null,"message":{"a":1}}'
    assert jsontools.key_and_message("k", "text") == '{"key":"k","message":"text"}'


# ---------------------------------------------------------------- matchers and store


def _store_with(*items: tuple[str | None, str, dict[str, str] | None]) -> MessageStore:
    s = MessageStore(100)
    for i, (key, js, headers) in enumerate(items):
        s.add("t", 0, i, key, js, 1000 + i, headers)
    return s


def test_match_types() -> None:
    t = trace.new_trace_id()
    s = _store_with(
        ("k1", '{"name":"alpha","count":"5","items":[{"data":"x"}]}', None),
        ("key-2", f'{{"traceId":"{t}:{trace.new_span_id()}:0123456789abcdef:1"}}', None),
        (None, '{"other":1}', {"traceparent": trace.traceparent(t, "1" * 16)}),
    )

    def first(match: MatchType, expr: str = "", expected: str = "") -> int | None:
        r = s.wait_for(create_matcher(match, expr, expected), 0, consume=False).found
        return None if r is None else r.offset

    assert first(MatchType.ANY) == 0
    assert first(MatchType.CONTAINS, '"alpha"') == 0
    assert first(MatchType.KEY_EQUALS, "key-2") == 1
    assert first(MatchType.KEY_CONTAINS, "-2") == 1
    assert first(MatchType.REGEX, r'"other":\d') == 2
    assert first(MatchType.JSON_PATH, "$.items[0].data") == 0
    assert first(MatchType.JSON_PATH, "$.count", "5") == 0
    assert first(MatchType.JSON_PATH, "$.items[?(@.data == 'x')]") == 0
    assert first(MatchType.JSON_PATH, "$.count", "6") is None
    assert first(MatchType.JSON_EQUALS, '{"name":"alpha","count":5,"items":[{"data":"x"}],"x":0}') == 0
    assert first(MatchType.TRACE_ID, "", t) == 1
    assert first(MatchType.TRACE_ID, "$.missing", t) == 2  # header
    with pytest.raises(ValueError, match="Unknown match type"):
        create_matcher("nope")
    with pytest.raises(ValueError, match="expression is empty"):
        create_matcher(MatchType.REGEX)
    with pytest.raises(ValueError, match="Invalid regex"):
        create_matcher(MatchType.REGEX, "(")
    with pytest.raises(ValueError, match="trace-id is empty"):
        create_matcher(MatchType.TRACE_ID)


def test_store_consume_timeout_failure_cancel() -> None:
    s = _store_with(("a", "{}", None), ("b", "{}", None))
    any_ = create_matcher(MatchType.ANY)
    assert s.wait_for(any_, 0).found.key == "a"
    assert s.wait_for(any_, 0).found.key == "b"  # a is consumed
    r = s.wait_for(create_matcher(MatchType.KEY_EQUALS, "z"), 0.3)
    assert r.code == "TIMEOUT" and r.checked == [] and r.waited_ms >= 250
    ev = threading.Event()
    threading.Timer(0.1, ev.set).start()
    assert s.wait_for(any_, 5, cancelled=ev).code == "CANCELLED"
    threading.Timer(0.1, s.fail, ["authentication lost"]).start()
    r = s.wait_for(any_, 5)
    assert r.code == "READER_FAILED" and r.failure == "authentication lost"


def test_store_waits_for_new_message_and_bounds() -> None:
    s = MessageStore(3)
    threading.Timer(0.2, s.add, ["t", 0, 9, "late", "{}", 1]).start()
    r = s.wait_for(create_matcher(MatchType.KEY_EQUALS, "late"), 5)
    assert r.found is not None and r.found.offset == 9 and r.waited_ms < 4000
    for i in range(5):
        s.add("t", 0, i, str(i), "{}", 1)
    assert [m.key for m in s.snapshot()] == ["2", "3", "4"] and s.total_received == 6
    s.clear()
    assert len(s) == 0
