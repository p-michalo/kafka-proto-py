"""Protobuf <-> JSON with message types from a descriptor set.

The descriptor set is a ``.desc`` file made with ``protoc --include_imports --descriptor_set_out=...``.
``google.protobuf.Any`` fields are shown as readable JSON with an ``"@type"`` member, as long as the packed type is
in the descriptor set. Instances are immutable after loading and safe to share between threads.
"""

import base64
import json
import logging
from collections.abc import Mapping
from typing import Any

from google.protobuf import any_pb2, descriptor_pb2, descriptor_pool, json_format, message_factory
from google.protobuf.descriptor import Descriptor
from google.protobuf.message import DecodeError, Message

from .paths import PathLike, resolve_path

__all__ = ["ProtoSupport", "compact", "load_proto", "pretty", "undecodable"]

log = logging.getLogger(__name__)


def compact(value: Any) -> str:
    """Compact JSON text (no spaces, non-ASCII kept)."""
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def pretty(text: str | None) -> str | None:
    """Re-indents JSON for display; returns the input unchanged if it is not valid JSON."""
    if text is None:
        return None
    try:
        return json.dumps(json.loads(text), indent=2, ensure_ascii=False)
    except ValueError:
        return text


def undecodable(data: bytes | None, reason: str) -> str:
    """JSON for bytes that cannot be decoded, so a message is never silently lost."""
    return compact({"_decodeError": reason, "_rawBase64": None if data is None else base64.b64encode(data).decode()})


class ProtoSupport:
    """Message types of one descriptor set and JSON conversion for them."""

    def __init__(self, descriptor_set: descriptor_pb2.FileDescriptorSet, source: str = "<memory>") -> None:
        self._source = source
        self._pool = descriptor_pool.DescriptorPool()
        self._messages: dict[str, Descriptor] = {}
        added: set[str] = set()
        by_name = {f.name: f for f in descriptor_set.file}
        for fp in descriptor_set.file:
            self._add_file(fp, by_name, added)
        for name in added:
            fd = self._pool.FindFileByName(name)
            for d in fd.message_types_by_name.values():
                self._register(d)

    def _add_file(
        self,
        fp: descriptor_pb2.FileDescriptorProto,
        by_name: Mapping[str, descriptor_pb2.FileDescriptorProto],
        added: set[str],
    ) -> None:
        if fp.name in added:
            return
        for dep in fp.dependency:
            if dep in by_name:
                self._add_file(by_name[dep], by_name, added)
            elif dep.startswith("google/protobuf/"):
                self._add_well_known(dep, added)
            else:
                raise ValueError(
                    f"Descriptor file {fp.name} depends on {dep} which is not in the descriptor set. "
                    "Recreate the .desc with --include_imports."
                )
        try:
            self._pool.Add(fp)
        except TypeError as e:
            raise ValueError(f"Invalid descriptor {fp.name}: {e}") from e
        added.add(fp.name)

    def _add_well_known(self, name: str, added: set[str]) -> None:
        if name in added:
            return
        try:
            fd = descriptor_pool.Default().FindFileByName(name)
        except KeyError as e:
            raise ValueError(
                f"Well-known type file {name} is not available; recreate the .desc with --include_imports"
            ) from e
        fp = descriptor_pb2.FileDescriptorProto()
        fd.CopyToProto(fp)
        for dep in fp.dependency:
            self._add_well_known(dep, added)
        self._pool.Add(fp)
        added.add(name)

    def _register(self, d: Descriptor) -> None:
        self._messages[d.full_name] = d
        for nested in d.nested_types:
            self._register(nested)

    @classmethod
    def load(cls, descriptor_file: PathLike, base_dir: PathLike | None = None) -> ProtoSupport:
        """Loads a ``.desc`` file; a relative path is resolved against ``base_dir``.

        :raises ValueError: the file cannot be read or is not a descriptor set
        """
        if not str(descriptor_file).strip():
            raise ValueError("Descriptor file (.desc) is not set")
        path = resolve_path(descriptor_file, base_dir)
        try:
            data = path.read_bytes()
        except OSError as e:
            raise ValueError(f"Cannot read descriptor file {path}: {e.strerror or e}") from e
        return cls.from_bytes(data, str(path))

    @classmethod
    def from_bytes(cls, data: bytes, source: str = "<memory>") -> ProtoSupport:
        fds = descriptor_pb2.FileDescriptorSet()
        try:
            fds.ParseFromString(data)
        except DecodeError as e:
            raise ValueError(f"{source} is not a protobuf descriptor set: {e}") from e
        return cls(fds, source)

    @property
    def source(self) -> str:
        return self._source

    @property
    def pool(self) -> descriptor_pool.DescriptorPool:
        return self._pool

    def message_types(self) -> list[str]:
        """Full names of all message types, nested ones included."""
        return list(self._messages)

    def find(self, full_name: str | None) -> Descriptor | None:
        """A message type by full name, e.g. ``my.pkg.Envelope`` (nested: ``my.pkg.Outer.Inner``)."""
        return self._messages.get((full_name or "").strip())

    def require(self, full_name: str) -> Descriptor:
        """Like :meth:`find` but fails with a message that suggests similar type names."""
        d = self.find(full_name)
        if d is not None:
            return d
        needle = (full_name or "").rsplit(".", 1)[-1].lower()
        similar = [n for n in self._messages if needle and needle in n.lower()][:5]
        raise ValueError(
            f"Message type '{full_name}' not found in {self._source}" + (f". Similar: {similar}" if similar else "")
        )

    def message_class(self, type_name: str | Descriptor) -> type[Message]:
        d = type_name if isinstance(type_name, Descriptor) else self.require(type_name)
        cls: type[Message] = message_factory.GetMessageClass(d)
        return cls

    def decode(self, data: bytes, type_name: str | Descriptor) -> Message:
        """Parses bytes. A top-level ``google.protobuf.Any`` wrapper whose packed type is known is unwrapped first.

        :raises DecodeError: the bytes do not match the type
        """
        msg = self._parse_any_wrapper(data)
        if msg is not None:
            return msg
        m = self.message_class(type_name)()
        m.ParseFromString(data)
        return m

    def _parse_any_wrapper(self, data: bytes) -> Message | None:
        try:
            wrapper = any_pb2.Any()
            wrapper.ParseFromString(data)
        except DecodeError:
            return None
        url = wrapper.type_url
        if "/" not in url or not wrapper.value:
            return None
        d = self.find(url.rsplit("/", 1)[-1])
        if d is None:
            return None
        try:
            m = message_factory.GetMessageClass(d)()
            m.ParseFromString(wrapper.value)
            return m
        except DecodeError:
            return None

    def to_dict(self, msg: Message) -> dict[str, Any]:
        """The proto3 JSON mapping (lowerCamelCase names, defaults omitted, int64 as string)."""
        out: dict[str, Any] = json_format.MessageToDict(msg, descriptor_pool=self._pool)
        return out

    def to_json(self, data: bytes, type_name: str | Descriptor) -> str:
        """Decodes bytes to compact JSON text.

        A message that cannot be printed (e.g. an ``Any`` whose type is missing from the descriptor set) becomes
        ``{"_jsonConversionError": ..., "_type": ..., "_rawBase64": ...}``.

        :raises DecodeError: the bytes do not match the type
        """
        msg = self.decode(data, type_name)
        try:
            return compact(self.to_dict(msg))
        except (json_format.Error, TypeError, KeyError) as e:
            name = msg.DESCRIPTOR.full_name
            log.warning("Cannot print %s as JSON (%s); falling back to a raw representation", name, e)
            return compact(
                {
                    "_jsonConversionError": str(e),
                    "_type": name,
                    "_rawBase64": base64.b64encode(msg.SerializeToString()).decode(),
                }
            )

    def from_json(
        self, value: str | Mapping[str, Any], type_name: str | Descriptor, *, ignore_unknown_fields: bool = False
    ) -> bytes:
        """Encodes JSON text or a dict as protobuf bytes.

        :raises ValueError: the JSON does not match the message type
        """
        m = self.message_class(type_name)()
        try:
            if isinstance(value, Mapping):
                json_format.ParseDict(
                    dict(value), m, ignore_unknown_fields=ignore_unknown_fields, descriptor_pool=self._pool
                )
            else:
                json_format.Parse(value, m, ignore_unknown_fields=ignore_unknown_fields, descriptor_pool=self._pool)
        except json_format.ParseError as e:
            raise ValueError(f"JSON does not match {m.DESCRIPTOR.full_name}: {e}") from e
        data: bytes = m.SerializeToString()
        return data

    def __repr__(self) -> str:
        return f"ProtoSupport(source={self._source!r}, types={len(self._messages)})"


def load_proto(descriptor_file: PathLike, base_dir: PathLike | None = None) -> ProtoSupport:
    """Shortcut for :meth:`ProtoSupport.load`."""
    return ProtoSupport.load(descriptor_file, base_dir)
