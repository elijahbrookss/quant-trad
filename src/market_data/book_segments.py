"""Managed book identities and the one encoding used by hot and cold segments."""
from __future__ import annotations

from base64 import urlsafe_b64encode, b64decode
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
import json
import re
import struct

import pyarrow as pa
import pyarrow.parquet as pq

from .canonical import CanonicalFactRecord
from .canonical_storage import record_to_storage_row
from .fact_archive import _schema, _JSON_COLUMNS, _json_bytes, _decode_json, _validated_archive_record

PREFIX = "l2p1_"
_FORMAT = b"market.book.segment.v1"
_POSITION = struct.Struct(">16sIQI")
MAX_BYTES = 64 * 1024**2
MAX_EVENTS = 50_000


def event_id(session_id: str, epoch: int, receive: int, event: int) -> str:
    if (not re.fullmatch(r"mss_[0-9a-f]{32}", session_id) or
            any(type(i) is not int for i in (epoch, receive, event)) or
            not 0 <= epoch < 2**31 or not 1 <= receive < 2**63 or not 0 <= event < 2**31):
        raise ValueError("book_position_invalid")
    data = _POSITION.pack(bytes.fromhex(session_id[4:]), epoch, receive, event)
    return PREFIX + urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def parse_event_id(value: str) -> tuple[str, int, int, int]:
    if not re.fullmatch(r"l2p1_[A-Za-z0-9_-]{43}", value):
        raise ValueError("book_id_invalid")
    token, epoch, receive, event = _POSITION.unpack(b64decode(value[5:] + "=", altchars=b"-_", validate=True))
    position = "mss_" + token.hex(), epoch, receive, event
    if event_id(*position) != value:
        raise ValueError("book_id_noncanonical")
    return position


def fact_position(fact):
    p = fact.provenance["_qt_l2_evidence"]
    pos = (p["session_id"], p["connection_epoch"], p["receive_ordinal"], p["event_ordinal"])
    if (fact.fact_type != "market.l2_book" or fact.state.value != "active" or
            fact.observation_key != ":".join([p["definition_id"], *map(str, pos)])):
        raise ValueError("book_key_mismatch")
    return pos


@dataclass(frozen=True)
class BookSegment:
    manifest_id: str
    definition_id: str
    session_id: str
    connection_epoch: int
    first_receive_ordinal: int
    last_receive_ordinal: int
    series_id: int
    source_id: int
    dimensions: dict
    evidence: dict
    records: tuple[CanonicalFactRecord, ...]
    digest: str

    @property
    def max_commit_seq(self):
        return self.records[-1].market_commit_seq if self.records else 0

    @property
    def positions(self):
        return [r.fact_version_id for r in self.records]

    def validate(self):
        """The decision trace must match the accepted subset exactly, in both directions."""
        for n in (self.first_receive_ordinal, self.last_receive_ordinal):
            event_id(self.session_id, self.connection_epoch, n, 0)
        if (self.last_receive_ordinal < self.first_receive_ordinal or
                self.last_receive_ordinal - self.first_receive_ordinal >= MAX_EVENTS or
                len(self.evidence["decisions"]) > MAX_EVENTS or
                type(self.evidence["terminal"]) is not bool):
            raise ValueError("book_segment_bounds_invalid")
        actual = iter(self.records)
        previous = (0, -1)
        last_commit = 0
        for item in self.evidence["decisions"]:
            key = item["receive_ordinal"], item["event_ordinal"]
            pos = self.session_id, self.connection_epoch, *key
            identity = event_id(*pos)
            if (key <= previous or not self.first_receive_ordinal <= key[0] <= self.last_receive_ordinal
                    or type(item["accepted"]) is not bool):
                raise ValueError("book_decision_order_invalid")
            previous = key
            if not item["accepted"]:
                continue
            row = next(actual, None)
            if (row is None or row.fact_version_id != identity or row.series_id != self.series_id
                    or row.source_id != self.source_id or row.revision != 1
                    or row.market_commit_seq <= last_commit or fact_position(row.fact) != pos
                    or row.fact.provenance["_qt_l2_evidence"]["definition_id"] != self.definition_id
                    or row.fact.accepted_at != datetime.fromisoformat(item["accepted_at"].replace("Z", "+00:00"))):
                raise ValueError("book_accepted_event_mismatch")
            last_commit = row.market_commit_seq
        if next(actual, None) is not None:
            raise ValueError("book_extra_accepted_event")

    def encode(self) -> tuple[bytes, int]:
        """Return the immutable object and exact logical bytes already measured."""
        self.validate()
        metadata = {k: v for k, v in vars(self).items() if k not in ("records", "digest")}
        header = _json_bytes(metadata)
        size = len(header)
        if size > MAX_BYTES:
            raise ValueError("book_segment_header_limit")
        rows = []
        for record in self.records:
            row = record_to_storage_row(record, series_dimensions=self.dimensions)
            size += len(_json_bytes(row))
            if size > MAX_BYTES:
                raise ValueError("book_segment_logical_limit")
            for key in _JSON_COLUMNS:
                row[key] = _json_bytes(row[key]).decode("ascii")
            rows.append(row)
        schema = _schema().with_metadata({_FORMAT: header})
        sink = pa.BufferOutputStream()
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), sink, compression="zstd",
                       row_group_size=512, write_statistics=False)
        data = sink.getvalue().to_pybytes()
        if len(data) > MAX_BYTES:
            raise ValueError("book_segment_size_limit")
        return data, size

    @classmethod
    def decode(cls, data: bytes, digest: str, *, logical_byte_count: int) -> BookSegment:
        if type(logical_byte_count) is not int or not 0 < logical_byte_count <= MAX_BYTES:
            raise ValueError("book_segment_logical_limit")
        if not data or len(data) > MAX_BYTES or sha256(data).hexdigest() != digest:
            raise ValueError("book_segment_digest_mismatch")
        page = pq.ParquetFile(pa.BufferReader(data), thrift_string_size_limit=MAX_BYTES,
                              thrift_container_size_limit=100_000)
        if (page.metadata.num_rows > MAX_EVENTS or page.schema_arrow != _schema()
                or _FORMAT not in (page.schema_arrow.metadata or {})
                or sum(page.metadata.row_group(i).total_byte_size
                       for i in range(page.num_row_groups)) > 2 * MAX_BYTES):
            raise ValueError("book_segment_schema_invalid")
        header_bytes = page.schema_arrow.metadata[_FORMAT]
        size = len(header_bytes)
        if size > logical_byte_count:
            raise ValueError("book_segment_logical_size_mismatch")
        header = json.loads(header_bytes)
        records = []
        for batch in page.iter_batches(batch_size=512, use_threads=False):
            for row in batch.to_pylist():
                row = _decode_json(row)
                size += len(_json_bytes(row))
                if size > logical_byte_count:
                    raise ValueError("book_segment_logical_size_mismatch")
                if row["series_dimensions"] != header["dimensions"]:
                    raise ValueError("book_segment_dimensions_mismatch")
                records.append(_validated_archive_record(row))
        if size != logical_byte_count:
            raise ValueError("book_segment_logical_size_mismatch")
        segment = cls(**header, records=tuple(records), digest=digest)
        segment.validate()
        return segment
