"""
Write orchestration for Dataset-JSON family outputs.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .conversion import arrow_table_to_rows, iter_arrow_rows, normalize_frame_to_table
from .errors import DataValidationError
from .metadata import order_dataset_metadata, resolve_export_columns
from .streaming import write_dsjc_stream, write_ndjson_stream
from .validation import validate_dataset_structure, validate_export_metadata


def infer_output_format(destination: str | Path, output_format: str | None) -> str:
    if output_format is not None:
        return output_format
    suffix = Path(destination).suffix.lower()
    if suffix == ".json":
        return "json"
    if suffix == ".ndjson":
        return "ndjson"
    if suffix == ".dsjc":
        return "dsjc"
    raise DataValidationError("could not determine output format from destination", destination=str(destination))


def dump_dataset(dataset: dict[str, Any], output_format: str, *, json_indent: int | None = 2) -> str | bytes:
    if output_format == "json":
        if json_indent is None:
            return json.dumps(dataset, ensure_ascii=False, separators=(",", ":")) + "\n"
        return json.dumps(dataset, ensure_ascii=False, indent=json_indent) + "\n"
    metadata = {key: value for key, value in dataset.items() if key != "rows"}
    lines = [json.dumps(metadata, ensure_ascii=False, separators=(",", ":"))]
    lines.extend(json.dumps(row, ensure_ascii=False, separators=(",", ":")) for row in dataset["rows"])
    ndjson = "\n".join(lines) + "\n"
    if output_format == "ndjson":
        return ndjson
    if output_format == "dsjc":
        return ndjson.encode("utf-8")
    raise DataValidationError("unsupported output format", output_format=output_format)


def write_dataset_file(
    frame,
    metadata: dict[str, object],
    destination: str | Path,
    *,
    output_format: str | None = None,
    define_xml: str | Path | None = None,
    compression_level: int = 6,
    json_indent: int | None = 2,
) -> str:
    table = normalize_frame_to_table(frame)
    columns = metadata.get("columns")
    if not isinstance(columns, list):
        columns = resolve_export_columns(metadata, table, define_xml)
    dataset = {key: value for key, value in metadata.items() if key != "columns"}
    dataset["records"] = table.num_rows
    dataset["columns"] = columns
    dataset = order_dataset_metadata(dataset)

    resolved_output_format = infer_output_format(destination, output_format)
    destination_path = Path(destination)
    destination_path.parent.mkdir(parents=True, exist_ok=True)

    if resolved_output_format == "ndjson":
        validate_export_metadata(metadata)
        write_ndjson_stream(destination_path, dataset, iter_arrow_rows(table, columns))
    elif resolved_output_format == "dsjc":
        validate_export_metadata(metadata)
        write_dsjc_stream(destination_path, dataset, iter_arrow_rows(table, columns), compression_level=compression_level)
    else:
        dataset["rows"] = arrow_table_to_rows(table, columns)
        dataset = order_dataset_metadata(dataset)
        validate_dataset_structure(dataset)
        serialized = dump_dataset(dataset, resolved_output_format, json_indent=json_indent)
        if isinstance(serialized, bytes):
            destination_path.write_bytes(serialized)
        else:
            destination_path.write_text(serialized, encoding="utf-8")
    return f"Wrote {table.num_rows} records to {destination_path} as {resolved_output_format}."