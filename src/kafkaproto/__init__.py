"""Kafka (SASL/SCRAM, TLS) with Protobuf messages from a ``.desc`` file, as a library for test frameworks.

Main entry points:

* :class:`ProtoSupport` - message types from a descriptor set, protobuf <-> JSON;
* :class:`KafkaSettings` - one connection (SASL, truststore, extra librdkafka properties);
* :class:`ProtoConsumer` - background readers with in-memory stores and :meth:`~ProtoConsumer.wait_for`;
* :class:`ProtoProducer` - JSON -> protobuf -> topic, waiting for the acknowledgement;
* :mod:`kafkaproto.steps` - test steps with a full result record (request, response, variables);
* :mod:`kafkaproto.trace` - Jaeger/W3C trace context;
* :class:`Secrets`, :func:`resolve_path` - values and paths kept outside the test code.
"""

from . import jsontools, steps, trace
from .consumer import ConsumerStartError, ProtoConsumer
from .matchers import MatchType, create_matcher
from .paths import resolve, resolve_path
from .producer import ProtoProducer, SendError, SendResult, parse_headers
from .proto import ProtoSupport, load_proto
from .registry import Registry
from .secretfile import Secrets
from .settings import KafkaSettings
from .steps import StepResult
from .store import MessageStore, Received, SearchResult
from .topics import TopicSpec, parse_topics
from .truststore import TrustStore, load_truststore

__version__ = "1.0.0"

__all__ = [
    "ConsumerStartError",
    "KafkaSettings",
    "MatchType",
    "MessageStore",
    "ProtoConsumer",
    "ProtoProducer",
    "ProtoSupport",
    "Received",
    "Registry",
    "SearchResult",
    "Secrets",
    "SendError",
    "SendResult",
    "StepResult",
    "TopicSpec",
    "TrustStore",
    "create_matcher",
    "jsontools",
    "load_proto",
    "load_truststore",
    "parse_headers",
    "parse_topics",
    "resolve",
    "resolve_path",
    "steps",
    "trace",
]
