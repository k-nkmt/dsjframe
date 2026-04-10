from __future__ import annotations

import json
from datetime import date
from types import SimpleNamespace

import pyarrow as pa
import pytest

from dsjframe import build_metadata, build_schema, detect_format, validate_dataset
from dsjframe.errors import DefineXmlError
from dsjframe.errors import DataValidationError, DefineXmlError
from dsjframe.metadata import load_define_xml_dataset_metadata, load_define_xml_map
from tests.integration.helpers import canonicalize_metadata, load_expected_json, load_expected_validation_json


def _expected_build_metadata_from_define_xml(define_xml_file, item_group_oid: str, *, column_names: list[str] | None = None) -> dict:
    expected = {
        "datasetJSONVersion": "1.1",
        "metaDataRef": "define.xml",
        **load_define_xml_dataset_metadata(define_xml_file, item_group_oid),
    }
    column_map = load_define_xml_map(define_xml_file, item_group_oid)
    if column_names is None:
        expected["columns"] = list(column_map.values())
    else:
        expected["columns"] = [column_map[name] for name in column_names]
    return expected


def test_detect_format_reports_info(dataset_json_file, dataset_ndjson_file, dataset_dsjc_file, tmp_path) -> None:
    """Report each supported format and detect empty input."""
    empty_file = tmp_path / "empty.json"
    mismatched_file = tmp_path / "mismatch.json"
    empty_file.write_text("\n", encoding="utf-8")
    mismatched_file.write_text('{"name":"META","columns":[]}\n[]\n', encoding="utf-8")

    json_report = detect_format(dataset_json_file)
    ndjson_report = detect_format(dataset_ndjson_file)
    dsjc_report = detect_format(dataset_dsjc_file)
    empty_report = detect_format(empty_file)
    mismatch_report = detect_format(mismatched_file)

    assert json_report["ok"] is True
    assert json_report["format"] == "json"

    assert ndjson_report["ok"] is True
    assert ndjson_report["format"] == "ndjson"

    assert dsjc_report["ok"] is True
    assert dsjc_report["format"] == "dsjc"
    assert dsjc_report["suffix_hint"] == "dsjc"

    assert empty_report["ok"] is False
    assert empty_report["issue_code"] == "empty_input"

    assert mismatch_report["ok"] is False
    assert mismatch_report["format"] == "ndjson"
    assert mismatch_report["suffix_hint"] == "json"
    assert mismatch_report["content_hint"] == "ndjson"
    assert mismatch_report["issue_code"] == "format_mismatch"


def test_validate_dataset_reports_result(dataset_json_file, input_data_dir) -> None:
    """Return success and representative failure reasons from validate_dataset."""
    valid_report = validate_dataset(dataset_json_file)
    metadata_only_report = validate_dataset(dataset_json_file, validate_data=False)
    invalid_report = validate_dataset(input_data_dir / "invalid_row_length.json")
    invalid_type_report = validate_dataset(input_data_dir / "invalid_type_value.json")
    invalid_integer_report = validate_dataset(input_data_dir / "invalid_integer_float.json")

    assert valid_report == {
        "ok": True,
        "format": "json",
        "metadata_valid": True,
        "data_valid": True,
        "issue_code": None,
        "message": None,
    }

    assert metadata_only_report == {
        "ok": True,
        "format": "json",
        "metadata_valid": True,
        "data_valid": None,
        "issue_code": None,
        "message": None,
    }

    assert invalid_report["ok"] is False
    assert invalid_report["metadata_valid"] is True
    assert invalid_report["data_valid"] is False
    assert invalid_report["issue_code"] == "row_length_mismatch"

    assert invalid_type_report["ok"] is False
    assert invalid_type_report["metadata_valid"] is True
    assert invalid_type_report["data_valid"] is False
    assert invalid_type_report["issue_code"] == "value_conversion_error"

    assert invalid_integer_report["ok"] is False
    assert invalid_integer_report["metadata_valid"] is True
    assert invalid_integer_report["data_valid"] is False
    assert invalid_integer_report["issue_code"] == "value_conversion_error"


def test_validate_dataset_reports_records_mismatch(dataset_json_payload, dataset_ndjson_file, tmp_path) -> None:
    """Detect mismatches between records and the actual row count."""
    invalid_json = tmp_path / "invalid_records.json"
    invalid_ndjson = tmp_path / "invalid_records.ndjson"
    invalid_payload = dict(dataset_json_payload)
    invalid_payload["records"] = len(dataset_json_payload["rows"]) + 1
    invalid_json.write_text(json.dumps(invalid_payload, ensure_ascii=False, indent=2), encoding="utf-8")

    ndjson_lines = dataset_ndjson_file.read_text(encoding="utf-8").splitlines()
    metadata = json.loads(ndjson_lines[0])
    metadata["records"] = int(metadata["records"]) + 1
    invalid_ndjson.write_text(
        "\n".join([json.dumps(metadata, separators=(",", ":")), *ndjson_lines[1:]]) + "\n",
        encoding="utf-8",
    )

    invalid_json_report = validate_dataset(invalid_json)
    invalid_ndjson_report = validate_dataset(invalid_ndjson)

    assert invalid_json_report["ok"] is False
    assert invalid_json_report["issue_code"] == "records_mismatch"
    assert invalid_json_report["message"] == "records does not match actual row count"

    assert invalid_ndjson_report["ok"] is False
    assert invalid_ndjson_report["issue_code"] == "records_mismatch"
    assert invalid_ndjson_report["message"] == "records does not match actual row count"


def test_validate_dataset_streaming_reports_match_expected_fixtures(input_data_dir) -> None:
    """Compare streaming validation results against the expected fixtures."""
    reports = {
        "expected_validate_streaming_success.json": validate_dataset(input_data_dir / "streaming_small.ndjson"),
        "expected_validate_streaming_metadata_only.json": validate_dataset(
            input_data_dir / "streaming_small.ndjson",
            validate_data=False,
        ),
        "expected_validate_streaming_schema_error.json": validate_dataset(input_data_dir / "streaming_missing_label.ndjson"),
        "expected_validate_streaming_load_error.json": validate_dataset(input_data_dir / "streaming_invalid_metadata.ndjson"),
        "expected_validate_streaming_records_mismatch.json": validate_dataset(input_data_dir / "streaming_records_mismatch.ndjson"),
    }

    for fixture_name, report in reports.items():
        assert report == load_expected_validation_json(fixture_name)


def test_validate_dataset_string_temporal_values_support_partial_dates(input_data_dir) -> None:
    """Validate reduced-precision ISO 8601 dates for string-backed temporal columns."""
    valid_path = input_data_dir / "valid_string_temporal_partial_dates.json"
    invalid_path = input_data_dir / "invalid_string_temporal_partial_dates.json"

    valid_report = validate_dataset(valid_path)
    invalid_report = validate_dataset(invalid_path)

    assert valid_report == {
        "ok": True,
        "format": "json",
        "metadata_valid": True,
        "data_valid": True,
        "issue_code": None,
        "message": None,
    }
    assert invalid_report["ok"] is False
    assert invalid_report["metadata_valid"] is True
    assert invalid_report["data_valid"] is False
    assert invalid_report["issue_code"] == "value_conversion_error"


def test_build_schema_from_source(dataset_json_file, dataset_json_payload) -> None:
    """Build the same Arrow schema from a source and from a payload dict."""
    source_schema = build_schema(dataset_json_file)
    payload_schema = build_schema(dataset_json_payload)

    assert isinstance(source_schema, pa.Schema)
    assert source_schema.equals(payload_schema, check_metadata=True)


def test_build_metadata_readstat() -> None:
    """Give readstat metadata precedence over pandas attrs."""
    dataframe = pa.table({"USUBJID": ["SUBJ-001"], "ADT": [date(2012, 12, 2)]}).to_pandas()
    dataframe.attrs["name"] = "SHOULD_NOT_BE_USED"
    readstat_meta = SimpleNamespace(
        table_name="ADSL",
        file_label="Subject Level Analysis Dataset",
        column_names=["USUBJID", "ADT"],
        column_names_to_labels={"USUBJID": "Unique Subject Identifier", "ADT": "Analysis Date"},
        variable_storage_width={"USUBJID": 20, "ADT": 8},
        original_variable_types={"USUBJID": "$20.", "ADT": "DATE9."},
    )

    metadata = build_metadata(
        frame=dataframe,
        metadata={"itemGroupOID": "IG.ADSL"},
        readstat_meta=readstat_meta,
    )

    assert {key: metadata[key] for key in ("name", "label", "itemGroupOID")} == {
        "name": "ADSL",
        "label": "Subject Level Analysis Dataset",
        "itemGroupOID": "IG.ADSL",
    }
    assert [
        {key: column[key] for key in ("itemOID", "name", "label", "dataType", "length")}
        for column in metadata["columns"][:2]
    ] == load_expected_json("expected_build_metadata_readstat_columns.json")


@pytest.mark.parametrize("metadata_input", [{"name": "ADSL"}, {"itemGroupOID": "IG.ADSL"}])
def test_build_metadata_define_xml_resolves_adsl_metadata(metadata_input, define_xml_file) -> None:
    """Resolve the same ADSL metadata from Define-XML by name or itemGroupOID."""
    metadata = build_metadata(metadata=metadata_input, define_xml=define_xml_file)

    assert canonicalize_metadata(metadata) == load_expected_json("expected_build_metadata_define_xml_input.json")


def test_build_metadata_official_example_name_and_item_group_oid(
    official_example_define_xml_file,
) -> None:
    """Resolve metadata from the official example Define-XML by name or itemGroupOID."""
    table = pa.table({"STUDYID": ["S1"], "USUBJID": ["01"], "SUBJID": ["01"]})

    by_name = build_metadata(
        frame=table,
        metadata={"name": "ADSL"},
        define_xml=official_example_define_xml_file,
    )
    by_item_group_oid = build_metadata(
        frame=table,
        metadata={"itemGroupOID": "IG.ADSL"},
        define_xml=official_example_define_xml_file,
    )

    expected = _expected_build_metadata_from_define_xml(
        official_example_define_xml_file,
        "IG.ADSL",
        column_names=["STUDYID", "USUBJID", "SUBJID"],
    )

    assert canonicalize_metadata(by_name) == expected
    assert canonicalize_metadata(by_item_group_oid) == expected


def test_build_metadata_official_example_define_xml_columns_without_frame(
    official_example_define_xml_file,
) -> None:
    """Use column type information from the official example Define-XML even without a frame."""
    metadata = build_metadata(
        metadata={"name": "ADSL"},
        define_xml=official_example_define_xml_file,
    )

    assert canonicalize_metadata(metadata) == _expected_build_metadata_from_define_xml(
        official_example_define_xml_file,
        "IG.ADSL",
    )


def test_build_metadata_define_xml_requires_item_group_or_name(define_xml_file) -> None:
    """Fail when Define-XML resolution has neither itemGroupOID nor dataset name."""
    with pytest.raises(DefineXmlError) as exc_info:
        build_metadata(define_xml=define_xml_file)

    assert exc_info.value.message == "itemGroupOID not found in define.xml"
