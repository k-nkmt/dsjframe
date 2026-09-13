"""
Read orchestration for Dataset-JSON family sources.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, BinaryIO

from .conversion import (
    build_arrow_schema as _build_arrow_schema,
    resolve_empty_string_null_indexes,
    rows_to_arrow_table,
    validate_rows_against_schema,
)
from .detection import detect_payload_format
from .errors import DataValidationError
from .metadata import build_readstat_metadata, split_dataset
from .streaming import iter_dataset_rows, load_streaming_metadata
from .validation import (
    build_validation_result,
    issue_from_exception,
    validate_dataset_structure,
    validate_records_count,
    validate_streaming_metadata_structure,
)


def load_dataset_source(source: str | Path | bytes | BinaryIO) -> tuple[str, dict[str, Any]]:
    source_content, suffix = _read_source_content(source)
    if not source_content.strip():
        raise DataValidationError("empty input payload")

    dataset_format = detect_payload_format(source_content, suffix)
    if dataset_format == "json":
        try:
            return dataset_format, json.loads(source_content.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise DataValidationError("invalid JSON payload", reason="json_decode_error") from exc
    # bytes source
    metadata = load_streaming_metadata(source, dataset_format)
    columns = [column["name"] for column in metadata.get("columns", [])]
    rows = list(iter_dataset_rows(source, dataset_format, columns))
    dataset = dict(metadata)
    dataset["rows"] = rows
    dataset.setdefault("records", len(rows))
    return dataset_format, dataset


def read_dataset_table(
    source: str | Path | bytes | BinaryIO,
    *,
    empty_to_null: bool = True,
    partial_as_null: bool = False,
):
    if _is_streaming_source(source):
        dataset_format = _resolve_streaming_format(source)
        metadata_section = load_streaming_metadata(source, dataset_format)
        validate_streaming_metadata_structure(metadata_section)
        dataset_metadata, columns = split_dataset(metadata_section)
        schema = _build_arrow_schema(columns, dataset_metadata)
        row_iterator = iter_dataset_rows(source, dataset_format, [column["name"] for column in columns])
        empty_string_null_indexes = resolve_empty_string_null_indexes(columns, empty_to_null)
        table = rows_to_arrow_table(
            row_iterator,
            columns,
            schema,
            empty_string_null_indexes=empty_string_null_indexes,
            partial_as_null=partial_as_null,
        )
        validate_records_count(dataset_metadata.get("records"), table.num_rows)
        dataset_metadata["records"] = table.num_rows
        readstat_meta = build_readstat_metadata(dataset_metadata, columns)
        return table, readstat_meta

    source_format, dataset = load_dataset_source(source)
    validate_dataset_structure(dataset)
    dataset_metadata, columns = split_dataset(dataset)
    schema = _build_arrow_schema(columns, dataset_metadata)
    empty_string_null_indexes = resolve_empty_string_null_indexes(columns, empty_to_null)
    table = rows_to_arrow_table(
        dataset.get("rows", []),
        columns,
        schema,
        empty_string_null_indexes=empty_string_null_indexes,
        partial_as_null=partial_as_null,
    )
    validate_records_count(dataset_metadata.get("records"), table.num_rows)
    dataset_metadata["records"] = table.num_rows
    readstat_meta = build_readstat_metadata(dataset_metadata, columns)
    return table, readstat_meta


def validate_streaming_dataset(
    source: str | Path | bytes | BinaryIO,
    format_info: dict[str, object | None],
    *,
    validate_metadata: bool,
    validate_data: bool,
) -> dict[str, object | None]:
    dataset_format = str(format_info["format"])
    try:
        metadata_section = load_streaming_metadata(source, dataset_format)
    except Exception as exc:
        return build_validation_result(False, dataset_format, False, False, issue_from_exception(exc, default_code="load_error"))

    if validate_metadata:
        try:
            validate_streaming_metadata_structure(metadata_section)
        except Exception as exc:
            return build_validation_result(False, dataset_format, False, None if not validate_data else None, issue_from_exception(exc, default_code="schema_error"))

    dataset_metadata, columns = split_dataset(metadata_section)
    column_names = [column["name"] for column in columns]

    if validate_data:
        try:
            schema = _build_arrow_schema(columns, dataset_metadata)
            row_count = validate_rows_against_schema(iter_dataset_rows(source, dataset_format, column_names), columns, schema)
            validate_records_count(dataset_metadata.get("records"), row_count)
        except Exception as exc:
            return build_validation_result(
                False,
                dataset_format,
                True if validate_metadata else None,
                False,
                issue_from_exception(exc, default_code="type_error"),
            )

    return build_validation_result(
        True,
        dataset_format,
        True if validate_metadata else None,
        True if validate_data else None,
    )


def _is_streaming_source(source: str | Path | bytes | BinaryIO) -> bool:
    try:
        return _resolve_streaming_format(source) in {"ndjson", "dsjc"}
    except DataValidationError:
        return False


def _resolve_streaming_format(source: str | Path | bytes | BinaryIO) -> str:
    if isinstance(source, (str, Path)) and Path(source).suffix.lower() in {".ndjson", ".dsjc"}:
        return Path(source).suffix.lower().lstrip(".")
    source_content, _ = _read_source_content(source)
    return detect_payload_format(source_content)


def _read_source_content(source: str | Path | bytes | BinaryIO) -> tuple[bytes, str | None]:
    if isinstance(source, bytes):
        return source, None
    if isinstance(source, (str, Path)):
        path = Path(source)
        return path.read_bytes(), path.suffix.lower()
    if hasattr(source, "read"):
        position = source.tell() if hasattr(source, "tell") and hasattr(source, "seek") else None
        source_content = source.read()
        if position is not None:
            source.seek(position)
        if isinstance(source_content, str):
            source_content = source_content.encode("utf-8")
        return source_content, None
    raise DataValidationError("unsupported input source", source_type=type(source).__name__)
