from __future__ import annotations

import json

import pytest

from dsjframe import read_dataset
from dsjframe.errors import DataValidationError, UnsupportedTypeError
from dsjframe.validation import issue_from_exception, validate_export_metadata


def test_input_validation_missing_required(input_data_dir) -> None:
    """Raise a validation error when a required field is missing."""
    with pytest.raises(DataValidationError) as exc_info:
        read_dataset(input_data_dir / "invalid_missing_label.json")

    assert "label" in exc_info.value.message


def test_input_validation_row_length(input_data_dir) -> None:
    """Detect mismatches between column count and row length."""
    with pytest.raises(DataValidationError) as exc_info:
        read_dataset(input_data_dir / "invalid_row_length.json")

    assert exc_info.value.context["row_index"] == 0
    assert exc_info.value.context["reason"] == "row_length_mismatch"


def test_input_validation_empty_payload(tmp_path) -> None:
    """Reject empty payloads as empty input."""
    empty_json = tmp_path / "empty.json"
    empty_ndjson = tmp_path / "empty.ndjson"
    empty_json.write_text("", encoding="utf-8")
    empty_ndjson.write_text("", encoding="utf-8")

    for path in (empty_json, empty_ndjson):
        with pytest.raises(DataValidationError) as exc_info:
            read_dataset(path)

        assert exc_info.value.message == "empty input payload"


def test_input_validation_unknown_properties(input_data_dir) -> None:
    """Reject properties that are not defined in the schema."""
    with pytest.raises(DataValidationError) as exc_info:
        read_dataset(input_data_dir / "invalid_unknown_property.json")

    assert "unexpected" in exc_info.value.message


def test_input_validation_unsupported_type(input_data_dir) -> None:
    """Reject unsupported column types."""
    with pytest.raises(UnsupportedTypeError) as exc_info:
        read_dataset(input_data_dir / "invalid_unsupported_type.json")

    assert exc_info.value.context["column_name"] == "BLOB"


def test_input_validation_integer_rejects_float(input_data_dir) -> None:
    """Raise a conversion error when an integer column receives a float."""
    with pytest.raises(DataValidationError) as exc_info:
        read_dataset(input_data_dir / "invalid_integer_float.json")

    assert exc_info.value.context["column_name"] == "AGE"
    assert exc_info.value.context["reason"] == "value_conversion_error"


def test_export_metadata_unexpected_fields(sample_metadata: dict) -> None:
    """Reject unexpected export metadata fields."""
    invalid_metadata = dict(sample_metadata)
    invalid_metadata["unexpected"] = True

    with pytest.raises(DataValidationError) as exc_info:
        validate_export_metadata(invalid_metadata)

    assert "unexpected metadata fields" in exc_info.value.message


def test_export_metadata_source_system(sample_metadata: dict) -> None:
    """Require both name and version in sourceSystem."""
    invalid_metadata = dict(sample_metadata)
    invalid_metadata["sourceSystem"] = {"name": "EDC"}

    with pytest.raises(DataValidationError) as exc_info:
        validate_export_metadata(invalid_metadata)

    assert "sourceSystem requires name and version" in exc_info.value.message


def test_export_metadata_column_shape(sample_metadata: dict) -> None:
    """Reject unexpected fields in column metadata."""
    invalid_metadata = dict(sample_metadata)
    invalid_metadata["columns"] = [{"name": "USUBJID", "dataType": "string", "badField": True}]

    with pytest.raises(DataValidationError) as exc_info:
        validate_export_metadata(invalid_metadata)

    assert "unexpected column metadata fields" in exc_info.value.message


def test_issue_from_exception_maps_supported_error_shapes() -> None:
    """Map DataValidationError, UnsupportedTypeError, and generic exceptions into report issues."""
    data_validation_issue = issue_from_exception(
        DataValidationError(
            "failed to convert value for column AGE",
            reason="value_conversion_error",
            path="rows.0",
            row_index=0,
            column_name="AGE",
            value=35.1,
        ),
        default_code="type_error",
    )
    unsupported_type_issue = issue_from_exception(
        UnsupportedTypeError("unsupported column type: binary", column_name="BLOB", data_type="binary"),
        default_code="schema_error",
    )
    generic_issue = issue_from_exception(RuntimeError("unexpected failure"), default_code="load_error")

    assert data_validation_issue == {
        "code": "value_conversion_error",
        "message": "failed to convert value for column AGE",
        "path": "rows.0",
        "row_index": 0,
        "column_name": "AGE",
        "value": 35.1,
    }
    assert unsupported_type_issue == {
        "code": "unsupported_type",
        "message": "unsupported column type: binary",
        "path": None,
        "row_index": None,
        "column_name": "BLOB",
        "value": None,
    }
    assert generic_issue == {
        "code": "load_error",
        "message": "unexpected failure",
        "path": None,
        "row_index": None,
        "column_name": None,
        "value": None,
    }


def test_export_metadata_validates_extended_shapes(input_data_dir) -> None:
    """Accept valid export metadata while checking several shape validation branches."""
    valid_metadata = json.loads((input_data_dir / "export_metadata_valid.json").read_text(encoding="utf-8"))
    validate_export_metadata(valid_metadata)

    invalid_cases = [
        ("datasetJSONCreationDateTime", "invalid", "datasetJSONCreationDateTime has invalid format"),
        ("datasetJSONVersion", "2.0", "datasetJSONVersion must be 1.1.x"),
        ("sourceSystem", "EDC", "sourceSystem must be an object"),
        ("columns", {}, "columns must be a list"),
    ]

    for field_name, invalid_value, expected_message in invalid_cases:
        invalid_metadata = dict(valid_metadata)
        invalid_metadata[field_name] = invalid_value
        with pytest.raises(DataValidationError) as exc_info:
            validate_export_metadata(invalid_metadata)
        assert exc_info.value.message == expected_message


def test_export_metadata_validates_column_constraints(input_data_dir) -> None:
    """Check targetDataType, length, and keySequence constraints together."""
    valid_metadata = json.loads((input_data_dir / "export_metadata_valid.json").read_text(encoding="utf-8"))

    invalid_columns = [
        ({"targetDataType": "float"}, "unsupported targetDataType: float"),
        ({"dataType": "float", "targetDataType": "integer"}, "targetDataType is not allowed for dataType float"),
        ({"dataType": "date", "targetDataType": "decimal"}, "targetDataType decimal is not allowed for dataType date"),
        ({"length": 0}, "length must be a positive integer"),
        ({"keySequence": 0}, "keySequence must be a positive integer"),
    ]

    for overrides, expected_message in invalid_columns:
        invalid_metadata = dict(valid_metadata)
        invalid_column = dict(valid_metadata["columns"][1])
        invalid_column.update(overrides)
        invalid_metadata["columns"] = [valid_metadata["columns"][0], invalid_column]
        with pytest.raises(DataValidationError) as exc_info:
            validate_export_metadata(invalid_metadata)
        assert exc_info.value.message == expected_message


def test_export_metadata_requires_dictionary_and_required_fields() -> None:
    """Reject non-dict metadata and metadata missing required fields."""
    with pytest.raises(DataValidationError) as exc_info:
        validate_export_metadata("bad")

    assert exc_info.value.message == "metadata must be a dictionary"
    assert exc_info.value.context["path"] == "metadata"

    invalid_metadata = {"name": "ADSL"}
    with pytest.raises(DataValidationError) as exc_info:
        validate_export_metadata(invalid_metadata)

    assert exc_info.value.context["path"] == "metadata"
    assert exc_info.value.message == (
        "missing required export metadata: datasetJSONCreationDateTime, "
        "datasetJSONVersion, itemGroupOID, label"
    )
