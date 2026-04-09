from __future__ import annotations

import gzip
import io
import json
import zlib

import pyarrow as pa
import pytest

from dsjframe import read_dataset
from dsjframe.errors import DataValidationError
from tests.integration.helpers import load_expected_json


def test_read_dataset_formats(
    dataset_json_file,
    dataset_ndjson_file,
    dataset_dsjc_file,
) -> None:
    """Read JSON, NDJSON, and DSJC into the same table content."""
    json_result = read_dataset(dataset_json_file)
    ndjson_result = read_dataset(dataset_ndjson_file)
    dsjc_result = read_dataset(dataset_dsjc_file)

    assert isinstance(json_result, pa.Table)
    assert json_result.num_rows == 2
    assert json_result.column_names == ["DTC", "ADT", "ATM", "ADTM", "AVAL", "REF"]
    assert json_result.schema.metadata[b"name"] == b"MIXED"
    assert json_result.schema.metadata[b"itemGroupOID"] == b"IG.MIXED"
    assert b"dataset_name" not in json_result.schema.metadata
    assert b"item_group_oid" not in json_result.schema.metadata
    assert not any(key.startswith(b"dsjframe.dataset.") for key in json_result.schema.metadata)
    assert json_result.to_pylist() == ndjson_result.to_pylist()
    assert json_result.to_pylist() == dsjc_result.to_pylist()


def test_read_dataset_dsjc_metadata(dataset_dsjc_file) -> None:
    """Return pyreadstat-like metadata when reading DSJC."""
    result, readstat_meta = read_dataset(dataset_dsjc_file, out_metadata=True)

    assert result.num_rows == 2
    assert readstat_meta.table_name == "MIXED"
    assert readstat_meta.column_labels == [
        "Datetime Char",
        "Analysis Date",
        "Analysis Time",
        "Analysis Datetime",
        "Analysis Value",
        "Reference URI",
    ]
    assert readstat_meta.number_columns == 6
    assert readstat_meta.number_rows == 2


def test_read_dataset_rejects_non_gzip_dsjc(dataset_ndjson_file, tmp_path) -> None:
    """Reject DSJC-like payloads that do not have a gzip header."""
    dsjc_path = tmp_path / "adsl-prefixed.dsjc"
    dsjc_path.write_bytes(zlib.compress(dataset_ndjson_file.read_bytes()))

    with pytest.raises(DataValidationError) as exc_info:
        read_dataset(dsjc_path)

    assert exc_info.value.context["reason"] == "decompression_error"


def test_read_dataset_metadata_only_ndjson(tmp_path) -> None:
    """Return an empty table from NDJSON that contains only the metadata line."""
    ndjson_path = tmp_path / "empty.ndjson"
    metadata = load_expected_json("expected_read_metadata_only_ndjson.json")
    ndjson_path.write_text(json.dumps(metadata) + "\n", encoding="utf-8")

    result = read_dataset(ndjson_path)

    assert result.num_rows == 0
    assert result.column_names == ["USUBJID"]


def test_read_dataset_rejects_empty_payloads(tmp_path) -> None:
    """Reject empty JSON and NDJSON payloads as empty input."""
    json_path = tmp_path / "empty.json"
    ndjson_path = tmp_path / "empty.ndjson"
    json_path.write_text("\n", encoding="utf-8")
    ndjson_path.write_text("\n", encoding="utf-8")

    for path in (json_path, ndjson_path):
        try:
            read_dataset(path)
        except Exception as exc:
            assert getattr(exc, "message", str(exc)) == "empty input payload"
        else:  # pragma: no cover
            raise AssertionError("expected DataValidationError for empty input")


def test_read_dataset_pandas_output(dataset_json_file) -> None:
    """Preserve metadata when returning pandas output."""
    result, readstat_meta = read_dataset(dataset_json_file, as_pandas=True, out_metadata=True)

    assert list(result.columns) == ["DTC", "ADT", "ATM", "ADTM", "AVAL", "REF"]
    assert readstat_meta.table_name == "MIXED"
    assert readstat_meta.file_label == "Mixed Type Dataset"
    assert readstat_meta.number_columns == 6
    assert readstat_meta.number_rows == 2
    assert result.attrs["readstat_meta"].table_name == "MIXED"


def test_read_dataset_target_types(input_data_dir) -> None:
    """Map columns with targetDataType to the expected Arrow types."""
    result = read_dataset(input_data_dir / "mixed_types.json")

    assert result.schema.field("DTC").type == pa.string()
    assert result.schema.field("ADT").type == pa.date32()
    assert result.schema.field("ATM").type == pa.time64("us")
    assert result.schema.field("ADTM").type == pa.timestamp("us")


def test_read_dataset_streaming_sources_without_suffix(input_data_dir) -> None:
    """Read suffix-less bytes and BinaryIO streaming sources into the same table."""
    ndjson_bytes = (input_data_dir / "streaming_small.ndjson").read_bytes()

    bytes_result = read_dataset(ndjson_bytes)
    dsjc_result = read_dataset(io.BytesIO(gzip.compress(ndjson_bytes, compresslevel=6)))

    assert bytes_result.to_pylist() == [
        {"USUBJID": "SUBJ-001", "AETERM": "HEADACHE"},
        {"USUBJID": "SUBJ-002", "AETERM": "NAUSEA"},
    ]
    assert bytes_result.to_pylist() == dsjc_result.to_pylist()


def test_read_dataset_rejects_records_mismatch(dataset_json_payload, input_data_dir, tmp_path) -> None:
    """Reject mismatched record counts during reads as well."""
    invalid_json = tmp_path / "invalid_records.json"
    invalid_payload = dict(dataset_json_payload)
    invalid_payload["records"] = len(dataset_json_payload["rows"]) + 1
    invalid_json.write_text(json.dumps(invalid_payload, ensure_ascii=False, indent=2), encoding="utf-8")

    for source in (invalid_json, input_data_dir / "streaming_records_mismatch.ndjson"):
        with pytest.raises(DataValidationError) as exc_info:
            read_dataset(source)

        assert exc_info.value.context["reason"] == "records_mismatch"


@pytest.mark.parametrize("dataset_format", ["json", "ndjson", "dsjc"])
def test_read_dataset_empty_to_null(dataset_format, tmp_path) -> None:
    """Replace empty strings with null by default, with an option to keep them."""
    payload = {
        "datasetJSONCreationDateTime": "2026-04-08T00:00:00Z",
        "datasetJSONVersion": "1.1",
        "itemGroupOID": "IG.ADSL",
        "name": "ADSL",
        "label": "Subject Level Analysis Dataset",
        "records": 2,
        "columns": [
            {"itemOID": "IT.ADSL.USUBJID", "name": "USUBJID", "label": "Unique Subject Identifier", "dataType": "string"},
            {"itemOID": "IT.ADSL.REFERENCE", "name": "REFERENCE", "label": "Reference", "dataType": "URI"},
        ],
        "rows": [["", ""], ["SUBJ-001", "https://example.com/1"]],
    }

    if dataset_format == "json":
        source = tmp_path / "empty-string.json"
        source.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    else:
        metadata = {key: value for key, value in payload.items() if key != "rows"}
        lines = [json.dumps(metadata, ensure_ascii=False, separators=(",", ":"))]
        lines.extend(json.dumps(row, ensure_ascii=False, separators=(",", ":")) for row in payload["rows"])
        ndjson = "\n".join(lines) + "\n"
        if dataset_format == "ndjson":
            source = tmp_path / "empty-string.ndjson"
            source.write_text(ndjson, encoding="utf-8")
        else:
            source = tmp_path / "empty-string.dsjc"
            source.write_bytes(gzip.compress(ndjson.encode("utf-8"), compresslevel=6))

    default_result = read_dataset(source)
    preserved_result = read_dataset(source, empty_to_null=False)

    assert default_result.to_pylist()[0] == {"USUBJID": None, "REFERENCE": None}
    assert preserved_result.to_pylist()[0] == {"USUBJID": "", "REFERENCE": ""}
