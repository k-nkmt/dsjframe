from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any, Collection, Iterable, Iterator

import pyarrow as pa

from .errors import DataValidationError, UnsupportedTypeError
from .validation import is_valid_reduced_precision_date, validate_temporal_text_value

_ARROW_TYPE_MAP = {
    "string": pa.string(),
    "URI": pa.string(),
    "integer": pa.int64(),
    "decimal": pa.decimal128(38, 18),
    "float": pa.float32(),
    "double": pa.float64(),
    "boolean": pa.bool_(),
    "datetime": pa.timestamp("us"),
    "date": pa.date32(),
    "time": pa.time64("us"),
}
_SCHEMA_METADATA_KEYS = {
    "datasetJSONCreationDateTime",
    "datasetJSONVersion",
    "fileOID",
    "dbLastModifiedDateTime",
    "originator",
    "sourceSystem",
    "studyOID",
    "metaDataVersionOID",
    "metaDataRef",
    "itemGroupOID",
    "name",
    "label",
}
_ROW_BATCH_SIZE = 16_384
_TEMPORAL_DATA_TYPES = {"date", "time", "datetime"}


def build_arrow_schema(columns: list[dict[str, Any]], dataset_metadata: dict[str, Any]) -> pa.Schema:
    fields = []
    for column in columns:
        data_type = column["dataType"]
        arrow_type = resolve_arrow_type(column)
        if arrow_type is None:
            raise UnsupportedTypeError(
                f"unsupported column type: {data_type}",
                column_name=column.get("name"),
                data_type=data_type,
            )
        metadata = {
            key.encode("utf-8"): str(value).encode("utf-8")
            for key, value in column.items()
            if value is not None
        }
        fields.append(pa.field(column["name"], arrow_type, nullable=True, metadata=metadata))

    schema_metadata = _encode_dataset_schema_metadata(dataset_metadata)
    return pa.schema(fields, metadata=schema_metadata)


def resolve_arrow_type(column: dict[str, Any]) -> pa.DataType | None:
    data_type = column.get("dataType")
    if data_type in {"date", "time", "datetime"}:
        target_data_type = column.get("targetDataType")
        if target_data_type == "integer":
            return _ARROW_TYPE_MAP.get(data_type)
        return pa.string()
    return _ARROW_TYPE_MAP.get(data_type)


def _encode_dataset_schema_metadata(dataset_metadata: dict[str, Any]) -> dict[bytes, bytes]:
    metadata: dict[bytes, bytes] = {}
    for key, value in dataset_metadata.items():
        if key not in _SCHEMA_METADATA_KEYS or value is None:
            continue

        if isinstance(value, (dict, list)):
            text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        else:
            text = str(value)
        metadata[key.encode("utf-8")] = text.encode("utf-8")
    return metadata


@dataclass(slots=True)
class ColumnConverter:
    index: int
    name: str
    arrow_type: pa.DataType
    column: dict[str, Any]
    empty_string_to_null: bool = False
    partial_as_null: bool = False

    def normalize(self, value: Any) -> Any:
        return _normalize_input_value(
            value,
            self.column,
            self.arrow_type,
            empty_string_to_null=self.empty_string_to_null,
            partial_as_null=self.partial_as_null,
        )


def build_column_converters(
    columns: list[dict[str, Any]],
    schema: pa.Schema,
    *,
    empty_string_null_indexes: Collection[int] = (),
    partial_as_null: bool = False,
) -> list[ColumnConverter]:
    target_indexes = set(empty_string_null_indexes)
    return [
        ColumnConverter(
            index=index,
            name=column["name"],
            arrow_type=field.type,
            column=column,
            empty_string_to_null=index in target_indexes,
            partial_as_null=partial_as_null,
        )
        for index, (column, field) in enumerate(zip(columns, schema, strict=True))
    ]


def iter_row_record_batches(
    rows: Iterable[Any],
    columns: list[dict[str, Any]],
    schema: pa.Schema,
    *,
    empty_string_null_indexes: Collection[int] = (),
    partial_as_null: bool = False,
) -> Iterator[pa.RecordBatch]:
    converters = build_column_converters(
        columns,
        schema,
        empty_string_null_indexes=empty_string_null_indexes,
        partial_as_null=partial_as_null,
    )
    pending_columns = _new_column_buffers(len(converters))
    row_offset = 0
    pending_count = 0

    for row_index, row in enumerate(rows):
        _append_normalized_row(row, converters, pending_columns, row_index)
        pending_count += 1
        if pending_count >= _ROW_BATCH_SIZE:
            yield _columns_to_record_batch(pending_columns, converters, schema, row_offset)
            row_offset += pending_count
            pending_columns = _new_column_buffers(len(converters))
            pending_count = 0

    if pending_count:
        yield _columns_to_record_batch(pending_columns, converters, schema, row_offset)


def rows_to_arrow_table(
    rows: Iterable[Any],
    columns: list[dict[str, Any]],
    schema: pa.Schema,
    *,
    empty_string_null_indexes: Collection[int] = (),
    partial_as_null: bool = False,
) -> pa.Table:
    batches = iter_row_record_batches(
        rows,
        columns,
        schema,
        empty_string_null_indexes=empty_string_null_indexes,
        partial_as_null=partial_as_null,
    )
    batches = list(batches)

    if not batches:
        return pa.Table.from_batches([], schema=schema)
    return pa.Table.from_batches(batches, schema=schema)


def validate_rows_against_schema(rows: Iterable[Any], columns: list[dict[str, Any]], schema: pa.Schema) -> int:
    validated_row_count = 0
    for batch in iter_row_record_batches(rows, columns, schema):
        validated_row_count += batch.num_rows

    return validated_row_count


def resolve_empty_string_null_indexes(columns: list[dict[str, Any]], enabled: bool) -> tuple[int, ...]:
    if not enabled:
        return ()
    return tuple(
        index
        for index, column in enumerate(columns)
        if column.get("dataType") in {"string", "URI"}
    )


def _new_column_buffers(column_count: int) -> list[list[Any]]:
    return [[] for _ in range(column_count)]


def _append_normalized_row(
    row: Any,
    converters: list[ColumnConverter],
    pending_columns: list[list[Any]],
    row_index: int,
) -> None:
    if not isinstance(row, list):
        raise DataValidationError(
            "row does not match columns schema",
            row_index=row_index,
            path=f"rows.{row_index}",
            reason="row_not_array",
        )
    if len(row) != len(converters):
        raise DataValidationError(
            "row does not match columns schema",
            row_index=row_index,
            expected_columns=len(converters),
            actual_values=len(row),
            reason="row_length_mismatch",
        )

    for converter in converters:
        try:
            pending_columns[converter.index].append(converter.normalize(row[converter.index]))
        except (ArithmeticError, TypeError, ValueError) as exc:
            raise DataValidationError(
                f"failed to convert value for column {converter.name}",
                row_index=row_index,
                column_name=converter.name,
                value=row[converter.index],
                reason="value_conversion_error",
            ) from exc


def _columns_to_record_batch(
    column_values: list[list[Any]],
    converters: list[ColumnConverter],
    schema: pa.Schema,
    row_offset: int,
) -> pa.RecordBatch:
    arrays = []
    for converter, values in zip(converters, column_values, strict=True):
        try:
            arrays.append(pa.array(values, type=converter.arrow_type))
        except (pa.ArrowInvalid, pa.ArrowTypeError) as exc:
            failing_row = _find_failing_row(values, converter.arrow_type)
            raise DataValidationError(
                f"failed to convert value for column {converter.name}",
                row_index=row_offset + failing_row,
                column_name=converter.name,
                value=values[failing_row],
                reason="value_conversion_error",
            ) from exc
    return pa.RecordBatch.from_arrays(arrays, schema=schema)


def _find_failing_row(values: list[Any], data_type: pa.DataType) -> int:
    for index, value in enumerate(values):
        if value is None:
            continue
        try:
            pa.scalar(value, type=data_type)
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            return index
    return 0


def _normalize_input_value(
    value: Any,
    column: dict[str, Any],
    arrow_type: pa.DataType,
    *,
    empty_string_to_null: bool = False,
    partial_as_null: bool = False,
) -> Any:
    if value is None:
        return None

    data_type = column.get("dataType")
    if empty_string_to_null and data_type in {"string", "URI"} and value == "":
        return None
    if data_type == "integer":
        if isinstance(value, bool):
            raise ValueError("boolean is not a valid integer value")
        if isinstance(value, float):
            raise ValueError("floating-point value is not a valid integer")
    if data_type == "decimal" and isinstance(value, str):
        if value.strip() == "":
            return None
        decimal_value = Decimal(value)
        if pa.types.is_decimal(arrow_type):
            quantum = Decimal(1).scaleb(-arrow_type.scale)
            return decimal_value.quantize(quantum)
        return decimal_value
    if data_type in _TEMPORAL_DATA_TYPES and pa.types.is_string(arrow_type):
        validate_temporal_text_value(value, data_type)
        return value
    if (
        partial_as_null
        and column.get("targetDataType") == "integer"
        and data_type in {"date", "datetime"}
        and isinstance(value, str)
        and is_valid_reduced_precision_date(value)
    ):
        return None
    if data_type == "date" and pa.types.is_date(arrow_type) and isinstance(value, str):
        return date.fromisoformat(value.strip())
    if data_type == "datetime" and pa.types.is_timestamp(arrow_type) and isinstance(value, str):
        return _parse_datetime_value(value)
    if data_type == "time" and pa.types.is_time(arrow_type) and isinstance(value, str):
        return _parse_time_value(value)
    return value


def _parse_datetime_value(value: str) -> datetime:
    normalized = value.strip()
    if len(normalized) == 10:
        return datetime.fromisoformat(normalized + "T00:00:00")
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    return datetime.fromisoformat(normalized)


def _parse_time_value(value: str) -> time:
    normalized = value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1]
    return time.fromisoformat(normalized)


def normalize_frame_to_table(frame: Any) -> pa.Table:
    if isinstance(frame, pa.Table):
        return frame
    try:
        import pandas as pd  # type: ignore
    except ImportError:  # pragma: no cover - handled in api.py
        pd = None
    if pd is not None and isinstance(frame, pd.DataFrame):
        return pa.Table.from_pandas(frame, preserve_index=False)
    raise DataValidationError("frame must be a pyarrow Table or pandas DataFrame", frame_type=type(frame).__name__)


def infer_dataset_columns(table: pa.Table) -> list[dict[str, Any]]:
    columns = []
    for index, field in enumerate(table.schema):
        column_values = table.column(index).to_pylist()
        try:
            data_type = infer_dataset_type(field.type, column_values)
        except UnsupportedTypeError as exc:
            raise UnsupportedTypeError(exc.message, column_name=field.name, data_type=str(field.type)) from exc
        columns.append(
            {
                "itemOID": f"IT.{field.name}",
                "name": field.name,
                "label": field.name,
                "dataType": data_type,
                **infer_target_data_type(field.type),
            }
        )
    return columns


def infer_target_data_type(data_type: pa.DataType) -> dict[str, str]:
    if pa.types.is_decimal(data_type):
        return {"targetDataType": "decimal"}
    return {}


def infer_dataset_type(data_type: pa.DataType, values: list[Any]) -> str:
    if pa.types.is_binary(data_type) or pa.types.is_large_binary(data_type):
        raise UnsupportedTypeError("unsupported Arrow type", column_name=None, data_type=str(data_type))
    if pa.types.is_string(data_type) or pa.types.is_large_string(data_type):
        non_null = [value for value in values if value is not None]
        if non_null and all(isinstance(value, str) and "://" in value for value in non_null):
            return "URI"
        return "string"
    if pa.types.is_integer(data_type):
        return "integer"
    if pa.types.is_decimal(data_type):
        return "decimal"
    if pa.types.is_float32(data_type):
        return "float"
    if pa.types.is_float64(data_type):
        return "double"
    if pa.types.is_boolean(data_type):
        return "boolean"
    if pa.types.is_timestamp(data_type):
        return "datetime"
    if pa.types.is_date(data_type):
        return "date"
    if pa.types.is_time(data_type):
        return "time"
    raise UnsupportedTypeError("unsupported Arrow type", column_name=None, data_type=str(data_type))


def arrow_table_to_rows(table: pa.Table, columns: list[dict[str, Any]] | None = None) -> list[list[Any]]:
    if table.num_rows == 0:
        return []

    column_options = _resolve_output_column_options(table.schema, columns)
    serialized_columns = [
        _serialize_output_column(table.column(index).to_pylist(), table.schema.names[index], column_options[index])
        for index in range(table.num_columns)
    ]
    return [list(row) for row in zip(*serialized_columns, strict=True)]


def iter_arrow_rows(table: pa.Table, columns: list[dict[str, Any]] | None = None, *, batch_size: int = 65_536) -> Iterator[list[Any]]:
    column_options = _resolve_output_column_options(table.schema, columns)
    row_offset = 0
    for batch in table.to_batches(max_chunksize=batch_size):
        serialized_columns = [
            _serialize_output_column(
                batch.column(index).to_pylist(),
                batch.schema.names[index],
                column_options[index],
                row_offset=row_offset,
            )
            for index in range(batch.num_columns)
        ]
        for row in zip(*serialized_columns, strict=True):
            yield list(row)
        row_offset += batch.num_rows


def _serialize_output_column(
    values: list[Any],
    column_name: str,
    column: dict[str, Any] | None,
    *,
    row_offset: int = 0,
) -> list[Any]:
    serialized = []
    for index, value in enumerate(values):
        try:
            serialized.append(_serialize_output_value(value, column))
        except ValueError as exc:
            raise DataValidationError(
                f"failed to convert value for column {column_name}",
                row_index=row_offset + index,
                column_name=column_name,
                value=value,
                reason="value_conversion_error",
            ) from exc
    return serialized


def _resolve_output_column_options(schema: pa.Schema, columns: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    explicit_columns = {
        column["name"]: column
        for column in columns or []
        if isinstance(column, dict) and isinstance(column.get("name"), str)
    }
    resolved = []
    for field in schema:
        options: dict[str, Any] = {}
        if field.metadata:
            for raw_key, raw_value in field.metadata.items():
                key = raw_key.decode("utf-8")
                value = raw_value.decode("utf-8")
                if key == "length":
                    try:
                        options[key] = int(value)
                    except ValueError:
                        options[key] = value
                else:
                    options[key] = value
        options.update(explicit_columns.get(field.name, {}))
        resolved.append(options)
    return resolved


def _serialize_output_value(value: Any, column: dict[str, Any] | None = None) -> Any:
    data_type = column.get("dataType") if isinstance(column, dict) else None
    if isinstance(value, str) and data_type in _TEMPORAL_DATA_TYPES:
        validate_temporal_text_value(value, data_type)
        return value
    if isinstance(value, Decimal):
        return _serialize_decimal_output(value, column)
    if isinstance(value, (date, datetime, time)):
        return value.isoformat()
    return value


def _serialize_decimal_output(value: Decimal, column: dict[str, Any] | None = None) -> str:
    length = column.get("length") if isinstance(column, dict) else None
    if not isinstance(length, int) or length <= 0:
        return str(value)

    fixed = format(value, "f")
    exact = fixed.rstrip("0").rstrip(".") if "." in fixed else fixed
    if exact in {"", "-"}:
        exact = "0"

    if len(exact) > length:
        raise DataValidationError(
            "decimal value exceeds configured length",
            column_name=column.get("name") if isinstance(column, dict) else None,
            value=str(value),
            expected_length=length,
            reason="decimal_length_exceeded",
        )

    if "." in fixed and len(exact) < length:
        if "." not in exact:
            exact = exact + "."
        return exact + ("0" * (length - len(exact)))

    return exact
