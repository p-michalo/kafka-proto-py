"""Topic definitions: ``alias|topic|type`` (or ``topic|type``, alias = topic)."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass

__all__ = ["TopicSpec", "parse_topics", "topic_map"]


@dataclass(frozen=True, slots=True)
class TopicSpec:
    """One topic: the alias used in tests, the Kafka topic and the fully qualified protobuf message type."""

    alias: str
    topic: str
    type: str

    def __str__(self) -> str:
        return f"{self.alias}|{self.topic}|{self.type}"


def parse_topics(text: str | None) -> list[TopicSpec]:
    """Parses one definition per line. Blank lines and lines starting with ``#`` are ignored.

    :raises ValueError: a line with the wrong number of parts or an empty part
    """
    result: list[TopicSpec] = []
    for line_no, raw in enumerate((text or "").splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        parts = [p.strip() for p in line.split("|")]
        match parts:
            case [alias, topic, type_]:
                pass
            case [topic, type_]:
                alias = topic
            case _:
                raise ValueError(f"Topic line {line_no}: expected 'alias|topic|type' but got: {line}")
        if not alias or not topic or not type_:
            raise ValueError(f"Topic line {line_no}: alias, topic and type must not be empty: {line}")
        result.append(TopicSpec(alias, topic, type_))
    return result


def topic_map(topics: str | Iterable[TopicSpec] | Mapping[str, TopicSpec]) -> dict[str, TopicSpec]:
    """Topics keyed by alias, in definition order, from text, specs or an existing mapping.

    :raises ValueError: duplicate alias
    """
    if isinstance(topics, Mapping):
        return dict(topics)
    specs = parse_topics(topics) if isinstance(topics, str) else list(topics)
    result: dict[str, TopicSpec] = {}
    for spec in specs:
        if spec.alias in result:
            raise ValueError(f"Duplicate alias: {spec.alias}")
        result[spec.alias] = spec
    return result
