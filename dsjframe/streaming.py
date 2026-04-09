"""
Shared NDJSON and DSJC streaming helpers.
"""

from __future__ import annotations

import gzip
import io
import json
from contextlib import contextmanager
from pathlib import Path
from typing import Any, BinaryIO, Iterable, Iterator

import pyarrow as pa

from .errors import DataValidationError

_GZIP_HEADER = b"\x1f\x8b\x08"


def load_streaming_metadata(source: str | Path | bytes | BinaryIO, dataset_format: str) -> dict[str, Any]:
    for line in _iter_text_lines(source, dataset_format):
        if not line.strip():
            continue
        try:
            return json.loads(line)
        except json.JSONDecodeError as exc:
            raise DataValidationError("invalid JSON payload", reason="json_decode_error") from exc
    raise DataValidationError("empty input payload")


def iter_dataset_rows(
    source: str | Path | bytes | BinaryIO,
    dataset_format: str,
    columns: list[str],
) -> Iterator[list[Any] | Any]:
    metadata_seen = False
    line_index = -1
    for raw_line in _iter_text_lines(source, dataset_format):
        if not raw_line.strip():
            continue
        if not metadata_seen:
            metadata_seen = True
            continue
        line_index += 1
        try:
            item = json.loads(raw_line)
        except json.JSONDecodeError as exc:
            raise DataValidationError("invalid JSON payload", reason="json_decode_error", row_index=line_index) from exc
        if isinstance(item, dict):
            yield [item.get(name) for name in columns]
            continue
        yield item


def write_ndjson_stream(
    destination: str | Path,
    dataset_metadata: dict[str, Any],
    rows: Iterable[list[Any] | dict[str, Any] | Any],
) -> None:
    with pa.output_stream(destination, compression=None, buffer_size=64 * 1024) as raw_stream:
        with io.TextIOWrapper(raw_stream, encoding="utf-8") as handle:
            _write_ndjson_lines(handle, dataset_metadata, rows)


def write_dsjc_stream(
    destination: str | Path,
    dataset_metadata: dict[str, Any],
    rows: Iterable[list[Any] | dict[str, Any] | Any],
    *,
    compression_level: int = 6,
) -> None:
    with pa.output_stream(destination, compression=None, buffer_size=64 * 1024) as raw_stream:
        with gzip.GzipFile(fileobj=raw_stream, mode="wb", compresslevel=compression_level) as compressed_stream:
            with io.TextIOWrapper(compressed_stream, encoding="utf-8") as handle:
                _write_ndjson_lines(handle, dataset_metadata, rows)


def _write_ndjson_lines(handle, dataset_metadata: dict[str, Any], rows: Iterable[list[Any] | dict[str, Any] | Any]) -> None:
    handle.write(json.dumps(dataset_metadata, ensure_ascii=False, separators=(",", ":")))
    handle.write("\n")
    for row in rows:
        handle.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")))
        handle.write("\n")


def _iter_text_lines(source: str | Path | bytes | BinaryIO, dataset_format: str) -> Iterator[str]:
    if dataset_format not in {"ndjson", "dsjc"}:
        raise DataValidationError("unsupported input format", dataset_format=dataset_format)

    with _open_binary_stream(source, dataset_format) as stream:
        with io.TextIOWrapper(stream, encoding="utf-8") as handle:
            yield from handle


@contextmanager
def _open_binary_stream(source: str | Path | bytes | BinaryIO, dataset_format: str):
    compression = "gzip" if dataset_format == "dsjc" else None
    try:
        if dataset_format == "dsjc":
            _ensure_gzip_header(source)
        if isinstance(source, (bytes, bytearray, memoryview)):
            payload = bytes(source)
            with pa.BufferReader(payload) as base_stream:
                if compression:
                    with pa.CompressedInputStream(base_stream, compression) as stream:
                        yield stream
                else:
                    yield base_stream
            return

        if hasattr(source, "read"):
            position = source.tell() if hasattr(source, "tell") and hasattr(source, "seek") else None
            if hasattr(source, "seek"):
                source.seek(0)
            payload = source.read()
            if position is not None:
                source.seek(position)
            if isinstance(payload, str):
                payload = payload.encode("utf-8")
            with pa.BufferReader(payload) as base_stream:
                if compression:
                    with pa.CompressedInputStream(base_stream, compression) as stream:
                        yield stream
                else:
                    yield base_stream
            return

        if isinstance(source, (str, Path)):
            kwargs = {"compression": compression} if compression else {}
            with pa.input_stream(source, **kwargs) as stream:
                yield stream
            return
    except (OSError, pa.ArrowInvalid) as exc:
        if dataset_format == "dsjc":
            raise DataValidationError("invalid DSJC payload", reason="decompression_error") from exc
        raise


def _ensure_gzip_header(source: str | Path | bytes | BinaryIO) -> None:
    header = _read_header(source)
    if not header.startswith(_GZIP_HEADER):
        raise DataValidationError("invalid DSJC payload", reason="decompression_error")


def _read_header(source: str | Path | bytes | BinaryIO, size: int = 3) -> bytes:
    if isinstance(source, (bytes, bytearray, memoryview)):
        return bytes(source[:size])
    if isinstance(source, (str, Path)):
        with Path(source).open("rb") as handle:
            return handle.read(size)
    if hasattr(source, "read"):
        position = source.tell() if hasattr(source, "tell") and hasattr(source, "seek") else None
        header = source.read(size)
        if position is not None:
            source.seek(position)
        if isinstance(header, str):
            return header.encode("utf-8")
        return header
    raise DataValidationError("unsupported input source", source_type=type(source).__name__)
