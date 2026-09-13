from __future__ import annotations

import gzip
import io
import zlib

import pyarrow as pa
import pytest

from dsjframe import read_dataset
from dsjframe.errors import DataValidationError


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


def test_read_dataset_metadata_only_ndjson(input_data_dir) -> None:
    """Return an empty table from NDJSON that contains only the metadata line."""
    result = read_dataset(input_data_dir / "streaming_metadata_only.ndjson")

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


def test_read_dataset_rejects_records_mismatch(input_data_dir) -> None:
    """Reject mismatched record counts during reads as well."""
    for source in (
        input_data_dir / "invalid_records_mismatch.json",
        input_data_dir / "streaming_records_mismatch.ndjson",
    ):
        with pytest.raises(DataValidationError) as exc_info:
            read_dataset(source)

        assert exc_info.value.context["reason"] == "records_mismatch"


def test_read_dataset_rejects_decimal_without_target_data_type(input_data_dir) -> None:
    """Require targetDataType for decimal columns when reading."""
    with pytest.raises(DataValidationError) as exc_info:
        read_dataset(input_data_dir / "invalid_decimal_missing_target.json")

    assert exc_info.value.message == "targetDataType is required for dataType decimal"
    assert exc_info.value.context["path"] == "columns.0.targetDataType"


def test_read_dataset_rejects_non_array_ndjson_row(input_data_dir) -> None:
    """Reject NDJSON rows that are neither arrays nor objects."""
    with pytest.raises(DataValidationError) as exc_info:
        read_dataset(input_data_dir / "streaming_row_not_array.ndjson")

    assert exc_info.value.message == "row does not match columns schema"
    assert exc_info.value.context["reason"] == "row_not_array"
    assert exc_info.value.context["row_index"] == 0
    assert exc_info.value.context["path"] == "rows.0"


@pytest.mark.parametrize("dataset_format", ["json", "ndjson", "dsjc"])
def test_read_dataset_empty_to_null(dataset_format, input_data_dir, tmp_path) -> None:
    """Replace empty strings with null by default, with an option to keep them."""
    if dataset_format == "dsjc":
        source = tmp_path / "empty-string.dsjc"
        source.write_bytes(
            gzip.compress(
                (input_data_dir / "empty_string_values.ndjson").read_bytes(),
                compresslevel=6,
            )
        )
    else:
        source = input_data_dir / f"empty_string_values.{dataset_format}"

    default_result = read_dataset(source)
    preserved_result = read_dataset(source, empty_to_null=False)

    assert default_result.to_pylist()[0] == {"USUBJID": None, "REFERENCE": None}
    assert preserved_result.to_pylist()[0] == {"USUBJID": "", "REFERENCE": ""}
