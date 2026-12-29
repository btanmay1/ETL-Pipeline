"""
Composable record transformers.

Each transformer is a callable that takes a record (dict) and returns a new
record, or None to drop it. Input records are never modified in place, so a
transformer can be shared between worker threads.
"""

import hashlib
import json
import threading
import unicodedata
from datetime import date, datetime
from typing import Any, Callable, Dict, Iterable, List, Optional

Record = Dict[str, Any]
Transformer = Callable[[Record], Optional[Record]]


def _is_empty(value: Any) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


class RequiredFieldsValidator:
    """Drop records in which a required field is missing or blank."""

    def __init__(self, fields: Iterable[str]):
        self.fields = list(fields)

    def __call__(self, record: Record) -> Optional[Record]:
        if any(_is_empty(record.get(f)) for f in self.fields):
            return None
        return record


class SchemaValidator:
    """Drop records whose fields are absent or of the wrong type.

    With strict=True, records with fields outside the schema are dropped too.
    """

    def __init__(self, schema: Dict[str, type], strict: bool = False):
        self.schema = dict(schema)
        self.strict = strict

    def __call__(self, record: Record) -> Optional[Record]:
        for name, expected in self.schema.items():
            if name not in record or not isinstance(record[name], expected):
                return None
        if self.strict and set(record) - set(self.schema):
            return None
        return record


class RangeValidator:
    """Drop records whose numeric field is missing, invalid or out of range."""

    def __init__(self, field: str, min: Optional[float] = None, max: Optional[float] = None):
        self.field, self.min, self.max = field, min, max

    def __call__(self, record: Record) -> Optional[Record]:
        try:
            value = float(record[self.field])
        except (KeyError, TypeError, ValueError):
            return None
        if value != value:  # NaN
            return None
        if self.min is not None and value < self.min:
            return None
        if self.max is not None and value > self.max:
            return None
        return record


class FieldNormalizer:
    """Strip whitespace and apply Unicode NFC. All string fields by default."""

    def __init__(self, fields: Optional[Iterable[str]] = None):
        self.fields = None if fields is None else list(fields)

    def __call__(self, record: Record) -> Record:
        out = dict(record)
        for name in self.fields if self.fields is not None else list(out):
            if isinstance(out.get(name), str):
                out[name] = unicodedata.normalize("NFC", out[name]).strip()
        return out


class TypeCaster:
    """Cast fields. Blank values become None; a bad value raises ValueError,
    which the pipeline counts as a failed record."""

    def __init__(self, casts: Dict[str, Callable[[Any], Any]]):
        self.casts = dict(casts)

    def __call__(self, record: Record) -> Record:
        out = dict(record)
        for name, cast in self.casts.items():
            if name in out:
                out[name] = None if _is_empty(out[name]) else cast(out[name])
        return out


class DateParser:
    """Parse common date formats into output_format. Ambiguous dates such as
    03/04/2024 are read day first. An unknown format raises ValueError."""

    FORMATS: List[str] = [
        "%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y/%m/%d",
        "%d/%m/%Y", "%d-%m-%Y", "%m/%d/%Y", "%d %b %Y", "%d %B %Y", "%b %d, %Y", "%B %d, %Y",
    ]

    def __init__(self, fields: Iterable[str], output_format: str = "%Y-%m-%d"):
        self.fields = list(fields)
        self.output_format = output_format

    def _parse(self, value: Any) -> str:
        if isinstance(value, (date, datetime)):
            return value.strftime(self.output_format)
        text = str(value).strip()
        for fmt in self.FORMATS:
            try:
                return datetime.strptime(text, fmt).strftime(self.output_format)
            except ValueError:
                continue
        raise ValueError(f"Unrecognised date: {text!r}")

    def __call__(self, record: Record) -> Record:
        out = dict(record)
        for name in self.fields:
            if not _is_empty(out.get(name)):
                out[name] = self._parse(out[name])
        return out


class FieldDropper:
    """Remove fields."""

    def __init__(self, fields: Iterable[str]):
        self.fields = set(fields)

    def __call__(self, record: Record) -> Record:
        return {k: v for k, v in record.items() if k not in self.fields}


class FieldRenamer:
    """Rename fields with an {old: new} mapping."""

    def __init__(self, mapping: Dict[str, str]):
        self.mapping = dict(mapping)

    def __call__(self, record: Record) -> Record:
        return {self.mapping.get(k, k): v for k, v in record.items()}


class FieldEnricher:
    """Add or replace fields with values computed from the record."""

    def __init__(self, enrichments: Dict[str, Callable[[Record], Any]]):
        self.enrichments = dict(enrichments)

    def __call__(self, record: Record) -> Record:
        out = dict(record)
        for name, compute in self.enrichments.items():
            out[name] = compute(out)
        return out


def _key(record: Record, fields: List[str]) -> str:
    # JSON keeps ("a", "bc") and ("ab", "c") apart, which joining would not.
    return json.dumps([record.get(f) for f in fields], default=str, ensure_ascii=False)


class RecordHasher:
    """Attach a SHA-256 fingerprint of the key fields as `_hash`."""

    def __init__(self, key_fields: Iterable[str], output_field: str = "_hash"):
        self.key_fields = list(key_fields)
        self.output_field = output_field

    def __call__(self, record: Record) -> Record:
        digest = hashlib.sha256(_key(record, self.key_fields).encode("utf-8")).hexdigest()
        return {**record, self.output_field: digest}


class DuplicateFilter:
    """Drop records whose key was already seen. Check and insert happen under
    one lock, so exactly one thread wins for each key."""

    def __init__(self, key_fields: Iterable[str]):
        self.key_fields = list(key_fields)
        self._seen = set()
        self._lock = threading.Lock()

    def __call__(self, record: Record) -> Optional[Record]:
        key = _key(record, self.key_fields)
        with self._lock:
            if key in self._seen:
                return None
            self._seen.add(key)
        return record


def chain(*transformers: Transformer) -> Transformer:
    """Compose transformers left to right. Stops as soon as one returns None."""

    def run(record: Record) -> Optional[Record]:
        for transformer in transformers:
            record = transformer(record)
            if record is None:
                return None
        return record

    return run
