from __future__ import annotations

import json
import re
from functools import lru_cache
from pathlib import Path
from datetime import date, datetime, time
from typing import Any

from jsonschema.validators import validator_for

from .errors import DataValidationError, UnsupportedTypeError

_SCHEMA_DIR = Path(__file__).resolve().parent / "schema"
_SUPPORTED_DATA_TYPES = {
    "string",
    "integer",
    "decimal",
    "float",
    "double",
    "boolean",
    "datetime",
    "date",
    "time",
    "URI",
}
_REQUIRED_EXPORT_FIELDS = (
    "datasetJSONCreationDateTime",
    "datasetJSONVersion",
    "itemGroupOID",
    "name",
    "label",
)
_ALLOWED_EXPORT_FIELDS = {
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
    "columns",
}
_ALLOWED_COLUMN_FIELDS = {
    "itemOID",
    "name",
    "label",
    "dataType",
    "targetDataType",
    "length",
    "displayFormat",
    "keySequence",
}
_TARGET_DATA_TYPES = {"integer", "decimal"}
_ALLOWED_TARGET_DATA_TYPES_BY_DATA_TYPE = {
    "decimal": {"decimal"},
    "date": {"integer"},
    "datetime": {"integer"},
    "time": {"integer"},
}
_TEMPORAL_TEXT_DATA_TYPES = {"date", "time", "datetime"}
_DATE_TIME_PATTERN = re.compile(
    r"^([0-9]{4})(-(([0][1-9])|([1][0-2])))(-(([0][1-9])|([1-2][0-9])|([3][0-1])))T"
    r"(([0-1][0-9])|([2][0-3])):([0-5][0-9])(:([0-5][0-9]))((\.[0-9]+))?"
    r"((((\+|-)(([0-1][0-9])|([2][0-3])):[0-5][0-9])|(Z)))?$"
)
_VERSION_PATTERN = re.compile(r"^1\.1(\.(0|([1-9][0-9]*)))?$")

ValidationIssue = dict[str, object | None]
ValidationReport = dict[str, object | None]


@lru_cache(maxsize=4)
def load_schema(schema_name: str) -> dict[str, Any]:
    schema_path = _SCHEMA_DIR / schema_name
    if not schema_path.exists():
        raise DataValidationError("schema file not found", path=str(schema_path))
    try:
        return json.loads(schema_path.read_text(encoding="utf-8"))
    except UnicodeDecodeError as exc:
        raise DataValidationError("schema file must be UTF-8 encoded", path=str(schema_path)) from exc


def ensure_supported_column_types(columns: list[dict[str, Any]], *, require_decimal_target_data_type: bool = False) -> None:
    for index, column in enumerate(columns):
        data_type = column.get("dataType")
        if data_type is None:
            continue
        if data_type not in _SUPPORTED_DATA_TYPES:
            raise UnsupportedTypeError(
                f"unsupported column type: {data_type}",
                column_name=column.get("name"),
                data_type=data_type,
            )
        _validate_target_data_type_for_column(
            column,
            path_prefix=f"columns.{index}",
            require_decimal_target_data_type=require_decimal_target_data_type,
        )


def _validate_target_data_type_for_column(
    column: dict[str, Any],
    *,
    path_prefix: str,
    require_decimal_target_data_type: bool = False,
) -> None:
    target_data_type = column.get("targetDataType")
    data_type = column.get("dataType")
    if require_decimal_target_data_type and data_type == "decimal" and target_data_type is None:
        raise DataValidationError(
            "targetDataType is required for dataType decimal",
            path=f"{path_prefix}.targetDataType",
        )
    if target_data_type is None:
        return
    if target_data_type not in _TARGET_DATA_TYPES:
        raise DataValidationError(
            f"unsupported targetDataType: {target_data_type}",
            path=f"{path_prefix}.targetDataType",
        )

    data_type = column.get("dataType")
    allowed_target_data_types = _ALLOWED_TARGET_DATA_TYPES_BY_DATA_TYPE.get(data_type)
    if allowed_target_data_types is None:
        raise DataValidationError(
            f"targetDataType is not allowed for dataType {data_type}",
            path=f"{path_prefix}.targetDataType",
        )
    if target_data_type not in allowed_target_data_types:
        raise DataValidationError(
            f"targetDataType {target_data_type} is not allowed for dataType {data_type}",
            path=f"{path_prefix}.targetDataType",
        )


def validate_dataset_structure(dataset: dict[str, Any]) -> None:
    _validate_structure(dataset, "dataset.schema.json")


def validate_streaming_metadata_structure(metadata: dict[str, Any]) -> None:
    _validate_structure(metadata, "dataset-ndjson-schema.json")


def _validate_structure(instance: dict[str, Any], schema_name: str) -> None:
    ensure_supported_column_types(instance.get("columns", []), require_decimal_target_data_type=True)
    schema = load_schema(schema_name)
    validator_class = validator_for(schema)
    validator_class.check_schema(schema)
    validator = validator_class(schema)
    errors = sorted(validator.iter_errors(instance), key=lambda err: list(err.absolute_path))
    if not errors:
        return

    first = errors[0]
    path = ".".join(str(part) for part in first.absolute_path) or "$"
    if first.validator == "required":
        missing = first.message.split("'")[1]
        message = f"missing required field: {missing}"
    else:
        message = f"validation failed at {path}: {first.message}"
    raise DataValidationError(message, path=path, validator=first.validator)


def validate_records_count(expected_records: Any, actual_records: int) -> None:
    if isinstance(expected_records, bool) or not isinstance(expected_records, int):
        return
    if expected_records == actual_records:
        return
    raise DataValidationError(
        "records does not match actual row count",
        path="records",
        expected_records=expected_records,
        actual_records=actual_records,
        reason="records_mismatch",
    )


def validate_temporal_text_value(value: Any, data_type: str) -> None:
    if not isinstance(value, str):
        raise ValueError(f"{data_type} value must be a string")

    text = value.strip()
    if not text:
        raise ValueError(f"{data_type} value must not be empty")

    _validate_temporal_text(text, data_type)


def is_valid_reduced_precision_date(value: str) -> bool:
    """Return whether value is a valid YYYY or YYYY-MM ISO 8601 date."""
    text = value.strip()
    if len(text) == 4 and text.isdigit():
        complete_date = f"{text}-01-01"
    elif len(text) == 7 and text[4] == "-":
        complete_date = f"{text}-01"
    else:
        return False

    try:
        date.fromisoformat(complete_date)
    except ValueError:
        return False
    return True


@lru_cache(maxsize=4096)
def _validate_temporal_text(text: str, data_type: str) -> None:
    if data_type == "date":
        _validate_iso8601_date_text(text, allow_reduced_precision=True)
        return
    if data_type == "time":
        _validate_iso8601_time_text(text)
        return
    if data_type == "datetime":
        _validate_iso8601_datetime_text(text)
        return

    if data_type not in _TEMPORAL_TEXT_DATA_TYPES:
        raise ValueError(f"unsupported temporal data type: {data_type}")


def _validate_iso8601_date_text(text: str, *, allow_reduced_precision: bool) -> None:
    if is_valid_reduced_precision_date(text):
        if not allow_reduced_precision:
            raise ValueError("datetime values that include a time must include a full date")
        return
    if len(text) != 10 or text[4] != "-" or text[7] != "-":
        raise ValueError("invalid ISO 8601 date")
    date.fromisoformat(text)


def _validate_iso8601_time_text(text: str) -> None:
    time.fromisoformat(_normalize_utc_designator(text))


def _validate_iso8601_datetime_text(text: str) -> None:
    if "T" not in text:
        _validate_iso8601_date_text(text, allow_reduced_precision=True)
        return

    datetime.fromisoformat(_normalize_utc_designator(text))


def _normalize_utc_designator(text: str) -> str:
    if text.endswith("Z"):
        return text[:-1] + "+00:00"
    return text


def issue_from_exception(exc: Exception, *, default_code: str) -> ValidationIssue:
    if isinstance(exc, DataValidationError):
        context = exc.context
        return {
            "code": str(context.get("reason") or default_code),
            "message": exc.message,
            "path": context.get("path") if isinstance(context.get("path"), str) else None,
            "row_index": context.get("row_index") if isinstance(context.get("row_index"), int) else None,
            "column_name": context.get("column_name") if isinstance(context.get("column_name"), str) else None,
            "value": context.get("value"),
        }
    if isinstance(exc, UnsupportedTypeError):
        return {
            "code": "unsupported_type",
            "message": exc.message,
            "path": None,
            "row_index": None,
            "column_name": exc.context.get("column_name") if isinstance(exc.context.get("column_name"), str) else None,
            "value": None,
        }
    return {
        "code": default_code,
        "message": str(exc),
        "path": None,
        "row_index": None,
        "column_name": None,
        "value": None,
    }


def build_validation_result(
    ok: bool,
    dataset_format: str,
    metadata_valid: bool | None,
    data_valid: bool | None,
    issue: ValidationIssue | None = None,
) -> ValidationReport:
    return {
        "ok": ok,
        "format": dataset_format,
        "metadata_valid": metadata_valid,
        "data_valid": data_valid,
        "issue_code": None if issue is None else issue.get("code"),
        "message": None if issue is None else issue.get("message"),
    }


def validate_export_metadata(metadata: dict[str, Any]) -> None:
    if not isinstance(metadata, dict):
        raise DataValidationError("metadata must be a dictionary", path="metadata")

    unexpected = sorted(set(metadata) - _ALLOWED_EXPORT_FIELDS)
    if unexpected:
        raise DataValidationError(
            f"unexpected metadata fields: {', '.join(unexpected)}",
            path="metadata",
            fields=unexpected,
        )

    missing = [field for field in _REQUIRED_EXPORT_FIELDS if not metadata.get(field)]
    if missing:
        raise DataValidationError(
            f"missing required export metadata: {', '.join(missing)}",
            path="metadata",
        )

    if not _DATE_TIME_PATTERN.match(str(metadata["datasetJSONCreationDateTime"])):
        raise DataValidationError("datasetJSONCreationDateTime has invalid format", path="datasetJSONCreationDateTime")
    if not _VERSION_PATTERN.match(str(metadata["datasetJSONVersion"])):
        raise DataValidationError("datasetJSONVersion must be 1.1.x", path="datasetJSONVersion")

    for key in ("itemGroupOID", "name", "label", "fileOID", "studyOID", "metaDataVersionOID", "metaDataRef", "originator"):
        value = metadata.get(key)
        if value is not None and not isinstance(value, str):
            raise DataValidationError(f"{key} must be a string", path=key)

    if metadata.get("sourceSystem") is not None:
        source_system = metadata["sourceSystem"]
        if not isinstance(source_system, dict):
            raise DataValidationError("sourceSystem must be an object", path="sourceSystem")
        source_unexpected = sorted(set(source_system) - {"name", "version"})
        if source_unexpected:
            raise DataValidationError(
                f"unexpected sourceSystem fields: {', '.join(source_unexpected)}",
                path="sourceSystem",
                fields=source_unexpected,
            )
        if not source_system.get("name") or not source_system.get("version"):
            raise DataValidationError("sourceSystem requires name and version", path="sourceSystem")

    columns = metadata.get("columns")
    if columns is None:
        return
    if not isinstance(columns, list):
        raise DataValidationError("columns must be a list", path="columns")

    for index, column in enumerate(columns):
        if not isinstance(column, dict):
            raise DataValidationError("column metadata must be an object", path=f"columns.{index}")
        column_unexpected = sorted(set(column) - _ALLOWED_COLUMN_FIELDS)
        if column_unexpected:
            raise DataValidationError(
                f"unexpected column metadata fields: {', '.join(column_unexpected)}",
                path=f"columns.{index}",
                fields=column_unexpected,
            )
        if not column.get("name"):
            raise DataValidationError("column metadata requires name", path=f"columns.{index}.name")
        if column.get("dataType") is not None and column["dataType"] not in _SUPPORTED_DATA_TYPES:
            raise UnsupportedTypeError(
                f"unsupported column type: {column['dataType']}",
                column_name=column.get("name"),
                data_type=column.get("dataType"),
            )
        _validate_target_data_type_for_column(column, path_prefix=f"columns.{index}")
        if column.get("length") is not None and (not isinstance(column["length"], int) or column["length"] < 1):
            raise DataValidationError("length must be a positive integer", path=f"columns.{index}.length")
        if column.get("keySequence") is not None and (
            not isinstance(column["keySequence"], int) or column["keySequence"] < 1
        ):
            raise DataValidationError("keySequence must be a positive integer", path=f"columns.{index}.keySequence")