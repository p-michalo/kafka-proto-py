"""How a test framework wires the library: one Registry per test session, configured from a secrets file and
environment variables, so passwords never appear in the test code.

Environment (or keys in the secrets file named by KAFKAPROTO_SECRETS):
  KAFKAPROTO_BOOTSTRAP, KAFKAPROTO_USER, KAFKAPROTO_PASSWORD, KAFKAPROTO_TRUSTSTORE, KAFKAPROTO_TRUSTSTORE_PASSWORD,
  KAFKAPROTO_DESC (the .desc file), KAFKAPROTO_TOPICS (alias|topic|type lines; ';' also separates lines)
Relative paths are resolved against this folder.
"""

import logging
import os
from collections.abc import Iterator
from pathlib import Path

import pytest

from kafkaproto import KafkaSettings, ProtoConsumer, ProtoProducer, ProtoSupport, Registry, Secrets

HERE = Path(__file__).parent


@pytest.fixture(scope="session")
def secrets() -> Secrets:
    return Secrets(os.environ.get("KAFKAPROTO_SECRETS"), base_dir=HERE)


@pytest.fixture(scope="session")
def kafka(secrets: Secrets) -> Iterator[Registry]:
    if not secrets.get("KAFKAPROTO_BOOTSTRAP"):
        pytest.skip("KAFKAPROTO_BOOTSTRAP not set")
    logging.getLogger("kafkaproto").setLevel(logging.INFO)
    settings = KafkaSettings(
        secrets.get("KAFKAPROTO_BOOTSTRAP"),
        name="siteA",
        username=secrets.get("KAFKAPROTO_USER"),
        password=secrets.get("KAFKAPROTO_PASSWORD"),
        truststore_location=secrets.get("KAFKAPROTO_TRUSTSTORE"),
        truststore_password=secrets.get("KAFKAPROTO_TRUSTSTORE_PASSWORD"),
        base_dir=HERE,
    )
    proto = ProtoSupport.load(secrets.get("KAFKAPROTO_DESC"), base_dir=HERE)
    topics = secrets.get("KAFKAPROTO_TOPICS").replace(";", "\n")
    with Registry() as reg:
        reg.add_consumer(ProtoConsumer(settings, proto, topics)).start(timeout=60)
        reg.add_producer(ProtoProducer(settings, proto, topics))
        yield reg
