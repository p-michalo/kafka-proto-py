# kafkaproto

`kafkaproto` is a Python 3.14 library for tests. It reads and writes Kafka topics with **Protobuf** messages
described by a `.desc` file, over SASL (SCRAM-SHA-512/256, PLAIN) and TLS. Strimzi on OpenShift needs exactly this
setup.

It is the Python port of the JMeter plugin
[jmeter-kafka-proto](https://github.com/p-michalo/jmeter-kafka-proto). The JMeter elements become plain classes and
functions with no global state, so a bigger test framework (pytest, Robot Framework, a custom runner) can use them.

- Messages are shown as **readable JSON**: `google.protobuf.Any` is unpacked with `@type`.
- Background readers keep messages in memory, so a test can **wait for a message** that matches a condition.
- Messages can be matched by **trace-id** (Jaeger `uber-trace-id`, W3C `traceparent`), so a message that a tracing
  bridge forwarded with a new span is still found.
- Test **steps** return a full result record: a readable request (which topic, alias and Kafka), the response, and
  variables for later steps.
- Fail-fast checks with readable errors: an empty password, a broken truststore, a TLS handshake failure (with a
  hint), an unknown topic, a failed authentication.

## Install

```
pip install "kafkaproto @ git+https://github.com/p-michalo/kafka-proto-py"
pip install -e ".[dev]"                          # from a clone, with the development tools
pip install dist/kafkaproto-1.0.0-py3-none-any.whl  # a built wheel (python -m build)
```

### Air-gapped machines (no internet, no package index)

Build an offline bundle on a machine that has internet access:

```
python tools/build_offline_bundle.py                    # Windows x64, Python 3.14 installer included
python tools/build_offline_bundle.py --platform linux   # Linux x86_64 (glibc 2.28+)
```

The bundle is a `.zip` in `dist/` that holds:
- `wheelhouse/`: every dependency as a wheel for the target;
- `vendor/`: the same packages unpacked, for machines where pip may not be used;
- the Python installer (Windows only);
- the offline tests;
- `install.ps1` / `install.sh`;
- `SHA256SUMS.txt`.

On the target, `install.ps1 -InstallPython` (Windows PowerShell 5.1 or newer) or `install.sh` does the rest:
1. creates a venv;
2. runs `pip install --no-index --find-links wheelhouse kafkaproto`, which reads only local files;
3. runs the offline tests.

See `README-offline.md` inside the bundle.

Requirements:
- Python 3.14;
- `confluent-kafka` (librdkafka; wheels include it);
- `protobuf`;
- `jsonpath-ng`;
- `cryptography`.

## Quick start

```python
from kafkaproto import KafkaSettings, MatchType, ProtoConsumer, ProtoProducer, ProtoSupport, Secrets, steps, trace

secrets = Secrets("secrets.properties", base_dir="tests")          # file first, then environment variables
settings = KafkaSettings(
    "bootstrap.example:443", name="siteA",
    username=secrets.get("kafka.app1.sitea.user"), password=secrets.get("kafka.app1.sitea.pass"),
    truststore_location=secrets.get("kafka.sitea.truststore"),      # PKCS12 (keytool) or PEM
    truststore_password=secrets.get("kafka.sitea.truststore.pass"),
    base_dir="tests",                                               # relative paths are resolved here
)
proto = ProtoSupport.load("model.desc", base_dir="tests")
topics = """
cmd|dev.app1.Command|com.example.events.Command
result|dev.app1.CommandResult|com.example.events.CommandResult
"""

with ProtoConsumer(settings, proto, topics).start() as consumer, ProtoProducer(settings, proto, topics) as producer:
    t, s = trace.new_trace_id(), trace.new_span_id()
    sent = steps.send_message(producer, "cmd", {"traceId": trace.uber(t, s), "id": "42"},
                              key="42", headers=trace.trace_headers(t, s))
    got = steps.wait_for_message(consumer, "result", MatchType.TRACE_ID, "", t, timeout=30, var="res")
    assert sent and got, got.response
    print(got.request, got.response, got.variables["res"])
```

[examples/](examples) shows how a framework wires this up: a session-wide `Registry` built from a secrets file and
environment variables, and a test made of steps whose request and response go to the report.

## From the JMeter plugin to Python

| JMeter plugin | kafkaproto |
|---|---|
| Kafka Proto Consumer Config | `ProtoConsumer(settings, proto, topics)` with `.start()` / `.stop()` or `with` |
| Kafka Proto Producer Config | `ProtoProducer(settings, proto, topics, acks="all")` |
| Kafka Proto Wait For Message | `steps.wait_for_message(...)`, or `consumer.wait_for(...)` for the raw `SearchResult` |
| Kafka Proto Last Messages | `steps.last_messages(...)`, or `consumer.last_messages(...)` |
| Kafka Proto Send Message | `steps.send_message(...)`, or `producer.send(...)` for the raw `SendResult` |
| Config *name* and registry | `Registry` (one per test run; an empty name gives the only registered one) |
| `TraceContext` | `kafkaproto.trace` |
| `Secrets` (`SECRETS_FILE`, then JMeter property) | `Secrets(file, fallback=os.environ)` |
| `ScriptPaths` (relative to the `.jmx`) | `resolve_path(path, base_dir)`, and `base_dir=` on settings and `ProtoSupport.load` |
| JMeter variables `<var>`, `<var>_key`, ... | `StepResult.variables` |
| Sampler data / response / response headers | `StepResult.request` / `.response` / `.response_headers` |

## Topics

Each line is `alias|topic|type`. You can also write `topic|type`, and then the alias is the topic name. Lines that
start with `#` are ignored. Topics can be passed as text, as a list of `TopicSpec`, or as a mapping.

The readers use manual partition assignment, like kcat, with no group membership:
- each reader starts at an **exact offset**: the end of every partition, or the beginning with
  `from_beginning=True`;
- `start()` returns only when every reader is positioned, so every message produced after that is seen;
- librdkafka requires a `group.id` even for manual assignment, so a unique one is generated and nothing is ever
  committed.

A message that cannot be decoded is kept as `{"_decodeError": ..., "_rawBase64": ...}`.

## Match types

| `MatchType` | `expression` | `expected` |
|---|---|---|
| `ANY` | - | - (the first message not yet consumed) |
| `CONTAINS` | text in the message JSON | - |
| `KEY_EQUALS` / `KEY_CONTAINS` | key | - |
| `REGEX` | regex (search) | - |
| `JSON_PATH` | JSONPath (filters such as `$.items[?(@.id == 1)]` work) | empty = the path exists, otherwise one of its values |
| `JSON_EQUALS` | the expected JSON | - (semantic compare; differences are shown on timeout) |
| `TRACE_ID` | JSONPath of the trace field (default `$.traceId`) | a trace-id or a Jaeger/W3C value |

`match` also accepts any callable `Received -> bool`.

By default a match is **consumed**, so later waits skip it. `consume=False` leaves it in place.

`cancelled=` takes a `threading.Event` or a callable, so a framework can stop a wait.

The **semantic JSON compare** (`jsontools.differences`) tolerates what the protobuf JSON mapping changes:
- field name style: `trace_id` = `traceId`;
- proto3 default values: missing = `0`, `false`, `""`, `[]`, `{}`, `null`;
- number formats: `5` = `5.0` = `"5"`, because int64 is printed as a string.

## Steps and results

| Step | Codes | Variables |
|---|---|---|
| `send_message` | `OK`, `BAD_HEADERS`, `INVALID_JSON`, `ERROR` | - |
| `wait_for_message` | `OK`, `TIMEOUT`, `READER_FAILED`, `CANCELLED`, `EXTRACT_FAILED`, `ERROR` | `<var>` = `{"key":..,"message":..}`, `<var>_key`, `<var>_full`, `<var>_headers` |
| `last_messages` | `OK`, `ERROR` | `<var>_count`, `<var>_1`..`<var>_N` (N = newest), `<var>_N_equals` with `compare_to` |

A step does not raise for a test failure. It returns a `StepResult` that is false in a boolean context. The request
starts with the topic block:

```
== SEND TO =======================================
Topic : dev.app1.Command
Alias : cmd
Type  : com.example.events.Command
Kafka : siteA (bootstrap.example:443)
==================================================
```

With `extract="$.payload"`, `wait_for_message` returns only that part. A string field that holds JSON is unwrapped,
and the part that was cut off is logged at INFO.

`last_messages` reads the newest N messages of a topic. A transactional producer leaves commit markers on offsets
that have no record. When a partition gives fewer than N records, it is read again with a window twice as large,
down to its first offset. The JMeter plugin and `kcat -o-N` return fewer messages in this case.

## Trace context

`kafkaproto.trace` provides:
- `new_trace_id()` and `new_span_id()`;
- `uber(t, s)`, which gives `t:s:0:1`;
- `traceparent(t, s)`, which gives `00-t-s-01`;
- `trace_headers(t, s)`, which gives both headers;
- `trace_id_of`, `span_id_of`, `parent_span_id_of`, `is_context`, `same_trace(expected, value, headers)` and `describe`.

## TLS and truststores

librdkafka reads CA certificates as PEM. A **PKCS12 truststore** (for example one made with
`keytool -importcert ... -storetype PKCS12`) is therefore converted in memory and passed as `ssl.ca.pem`. A PEM
file works as it is. JKS is not supported, and the error message shows the `keytool -importkeystore` command that
converts it.

`KafkaSettings.check_truststore()` lists the trusted certificates. A missing file, a wrong password or a keystore
given instead of a truststore fails at once with that reason.

A failed handshake adds a hint to the error: which truststore did not trust which bootstrap. When no truststore is
set, the hint says so, and `settings.ssl_hint(secrets.diagnostics())` also names the secrets file and the keys
that had no value. Secret values are never printed.

`hostname_check=False` turns off server hostname verification. Use `extra=` (a mapping or `key=value` lines) for
any other librdkafka property; these properties override the generated ones.

## Secrets and paths

`Secrets(file, base_dir=..., fallback=os.environ)` reads a Java-style `.properties` file and reads it again when it
changes. When a key has no value there, it looks in the fallback, first under the same key and then under the
environment-style name, e.g. `kafka.app1.sitea.pass` becomes `KAFKA_APP1_SITEA_PASS`.

`secrets.first(per_config_key, per_site_key)` returns the first key that has a value. `diagnostics()` lists key
names only, never values.

## Logging

The library logs through `logging` under `kafkaproto.*` and never configures handlers. librdkafka log lines go to
`kafkaproto.librdkafka`, not stderr.

## Development

```
py -3.14 -m venv .venv && .venv\Scripts\activate
pip install -e ".[dev]"
ruff check src tests && ruff format --check src tests && mypy
pytest                                    # unit tests, and the TLS tests that use the real librdkafka
python tests/broker/run_broker.py         # Kafka 3.9 in Docker: SASL_SSL + SCRAM-SHA-512 + PKCS12 truststore
# set the printed KAFKAPROTO_* variables, then:
pytest -m kafka                           # end to end on the broker
python tests/broker/run_broker.py --stop
```

The tests cover:
- Protobuf <-> JSON with `Any`, including a top-level `Any` wrapper and an `Any` whose type is unknown;
- the matchers and the store: consume, timeout, reader failure, cancel;
- the semantic compare, JSON extract and shortening;
- secrets and paths;
- truststores made with cryptography and with keytool;
- a real librdkafka handshake against a local TLS server, with a trusted and an untrusted CA;
- consumer, producer and steps on an in-memory Kafka;
- on the real broker: send and wait by trace-id, last messages with transaction markers, a wrong password and a
  wrong truststore.
