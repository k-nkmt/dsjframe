from __future__ import annotations

from decimal import Decimal
import gzip
import re
from types import SimpleNamespace

import pyarrow as pa
import pytest

from dsjframe.conversion import arrow_table_to_rows
from dsjframe import write_dataset
from dsjframe.errors import DataValidationError, DefineXmlError, UnsupportedTypeError
from tests.integration.helpers import canonicalize_dataset_payload, load_canonical_dataset_payload, load_dataset_payload, load_expected_json


def test_write_dataset_roundtrip_formats(
    dataset_table,
    tmp_path,
) -> None:
    """Round-trip all formats to the same canonical payload."""
    ndjson_destination = tmp_path / "mixed_types.ndjson"
    dsjc_destination = tmp_path / "mixed_types.dsjc"
    json_destination = tmp_path / "mixed_types.json"

    json_message = write_dataset(dataset_table, json_destination)
    write_dataset(dataset_table, ndjson_destination)
    write_dataset(dataset_table, dsjc_destination)

    json_document = load_dataset_payload(json_destination)
    json_payload = load_canonical_dataset_payload(json_destination)
    ndjson_payload = load_canonical_dataset_payload(ndjson_destination)
    dsjc_payload = load_canonical_dataset_payload(dsjc_destination)
    dsjc_bytes = dsjc_destination.read_bytes()

    assert json_destination.exists()
    assert "Wrote 2 records" in json_message
    assert json_document["records"] == 2
    assert list(json_document) == [
        "datasetJSONCreationDateTime",
        "datasetJSONVersion",
        "itemGroupOID",
        "name",
        "label",
        "records",
        "columns",
        "rows",
    ]
    assert re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$", json_document["datasetJSONCreationDateTime"])
    assert json_payload == ndjson_payload
    assert json_payload == dsjc_payload
    assert dsjc_bytes.startswith(b"\x1f\x8b\x08")
    assert gzip.decompress(dsjc_bytes)

    assert json_payload["rows"] == arrow_table_to_rows(dataset_table)


def test_write_dataset_dsjc_compression_level(sample_metadata: dict, tmp_path) -> None:
    """Reflect DSJC compression level differences in gzip output size."""
    repetitive_table = pa.table(
        {
            "USUBJID": [f"SUBJ-{index:05d}" for index in range(5000)],
            "REFERENCE": ["https://example.com/repeated" for _ in range(5000)],
        }
    )
    level_one_path = tmp_path / "level1.dsjc"
    level_nine_path = tmp_path / "level9.dsjc"

    write_dataset(repetitive_table, level_one_path, sample_metadata, compression_level=1)
    write_dataset(repetitive_table, level_nine_path, sample_metadata, compression_level=9)

    assert gzip.decompress(level_one_path.read_bytes())
    assert gzip.decompress(level_nine_path.read_bytes())
    assert level_nine_path.stat().st_size <= level_one_path.stat().st_size


def test_write_dataset_define_xml_metadata(
    arrow_table,
    partial_column_metadata,
    define_xml_file,
    tmp_path,
) -> None:
    """Fill metadata from Define-XML during export."""
    destination = tmp_path / "adsl.json"

    write_dataset(arrow_table, destination, partial_column_metadata, define_xml=define_xml_file)
    document = load_dataset_payload(destination)

    assert {key: document[key] for key in ("studyOID", "metaDataVersionOID")} == {
        "studyOID": "STUDY.001",
        "metaDataVersionOID": "MDV.001",
    }
    assert document["metaDataRef"] == "define.xml"
    assert document["columns"][0]["label"] == "Unique Subject Identifier"
    assert document["columns"][0]["keySequence"] == 1


def test_write_dataset_rejects_unsupported_type(sample_metadata: dict, tmp_path) -> None:
    """Raise the dedicated exception for unsupported Arrow types."""
    table = pa.table({"PAYLOAD": [b"abc"]})

    with pytest.raises(UnsupportedTypeError) as exc_info:
        write_dataset(table, tmp_path / "bad.json", sample_metadata | {"name": "BAD", "label": "Bad Dataset", "itemGroupOID": "IG.BAD"})

    assert exc_info.value.context["column_name"] == "PAYLOAD"


def test_write_dataset_define_xml_parse_error(
    arrow_table,
    partial_column_metadata,
    broken_define_xml_file,
    tmp_path,
) -> None:
    """Report malformed Define-XML as a parse_error."""
    with pytest.raises(DefineXmlError) as exc_info:
        write_dataset(arrow_table, tmp_path / "adsl.json", partial_column_metadata, define_xml=broken_define_xml_file)

    assert exc_info.value.context["reason"] == "parse_error"


def test_write_dataset_pandas_input(sample_metadata: dict, tmp_path) -> None:
    """Export from a pandas DataFrame input as well."""
    dataframe = pa.table(
        {
            "USUBJID": ["SUBJ-001", "SUBJ-002"],
            "AGE": [35, None],
            "REFERENCE": ["https://example.com/1", "https://example.com/2"],
        }
    ).to_pandas()
    destination = tmp_path / "adsl.json"

    message = write_dataset(dataframe, destination, sample_metadata)

    assert destination.exists()
    assert "adsl.json" in message


def test_write_dataset_json_compact_output(sample_metadata: dict, tmp_path) -> None:
    """Write compact one-line JSON when json_indent=None."""
    destination = tmp_path / "compact.json"
    table = pa.table({"USUBJID": ["SUBJ-001"], "AGE": [35]})

    write_dataset(table, destination, sample_metadata, json_indent=None)
    content = destination.read_text(encoding="utf-8")

    assert content.endswith("\n")
    assert content.count("\n") == 1


@pytest.mark.parametrize("output_suffix", [".json", ".ndjson", ".dsjc"])
def test_write_dataset_decimal_uses_length_for_output(tmp_path, output_suffix) -> None:
    """Use column length to preserve fixed decimals when the exact value fits."""
    table = pa.table(
        {
            "AVAL": [
                Decimal("12.34"),
                Decimal("35.100000000000000000"),
            ]
        },
        schema=pa.schema([pa.field("AVAL", pa.decimal128(38, 18))]),
    )
    destination = tmp_path / f"decimal{output_suffix}"
    metadata = {
        "datasetJSONVersion": "1.1",
        "itemGroupOID": "IG.AVAL",
        "name": "AVAL",
        "label": "Analysis Values",
        "columns": [
            {
                "itemOID": "IT.AVAL.AVAL",
                "name": "AVAL",
                "label": "Analysis Value",
                "dataType": "decimal",
                "length": 7,
            }
        ],
    }

    write_dataset(table, destination, metadata)
    payload = load_dataset_payload(destination)

    assert payload["rows"] == [["12.3400"], ["35.1000"]]


@pytest.mark.parametrize("output_suffix", [".json", ".ndjson", ".dsjc"])
def test_write_dataset_decimal_length_overflow_raises_error(tmp_path, output_suffix) -> None:
    """Reject decimal output that would require rounding to fit the configured length."""
    table = pa.table(
        {"AVAL": [Decimal("123.456789000000000000")]},
        schema=pa.schema([pa.field("AVAL", pa.decimal128(38, 18))]),
    )
    destination = tmp_path / f"decimal-overflow{output_suffix}"
    metadata = {
        "datasetJSONVersion": "1.1",
        "itemGroupOID": "IG.AVAL",
        "name": "AVAL",
        "label": "Analysis Values",
        "columns": [
            {
                "itemOID": "IT.AVAL.AVAL",
                "name": "AVAL",
                "label": "Analysis Value",
                "dataType": "decimal",
                "length": 7,
            }
        ],
    }

    with pytest.raises(DataValidationError) as exc_info:
        write_dataset(table, destination, metadata)

    assert exc_info.value.message == "decimal value exceeds configured length"
    assert exc_info.value.context["reason"] == "decimal_length_exceeded"


def test_write_dataset_arrow_schema_metadata(tmp_path) -> None:
    """Use embedded Arrow schema metadata when explicit metadata is absent."""
    schema = pa.schema(
        [
            pa.field(
                "USUBJID",
                pa.string(),
                metadata={
                    b"itemOID": b"IT.ADSL.USUBJID",
                    b"label": b"Unique Subject Identifier",
                    b"dataType": b"string",
                    b"length": b"20",
                    b"keySequence": b"1",
                },
            )
        ],
        metadata={
            b"name": b"ADSL",
            b"label": b"Subject Level Analysis Dataset",
            b"itemGroupOID": b"IG.ADSL",
            b"studyOID": b"STUDY.001",
            b"sourceSystem": b'{"name":"EDC","version":"2026.1"}',
        },
    )
    table = pa.Table.from_arrays([pa.array(["SUBJ-001"])], schema=schema)
    destination = tmp_path / "adsl.json"

    write_dataset(table, destination)
    assert canonicalize_dataset_payload(load_dataset_payload(destination)) == load_expected_json("expected_write_arrow_schema_metadata.json")


def test_write_dataset_preserves_temporal_metadata_for_string_column(tmp_path) -> None:
    """Keep logical date metadata for string-backed temporal values and validate partial dates."""
    table = pa.table({"AESTDTC": ["2012-12", "2012-12-02"]})
    destination = tmp_path / "ae.json"
    metadata = {
        "datasetJSONVersion": "1.1",
        "itemGroupOID": "IG.AE",
        "name": "AE",
        "label": "Adverse Events",
        "columns": [
            {
                "itemOID": "IT.AE.AESTDTC",
                "name": "AESTDTC",
                "label": "Start Date/Time of Adverse Event",
                "dataType": "date",
                "targetDataType": "integer",
            }
        ],
    }

    write_dataset(table, destination, metadata)
    payload = load_dataset_payload(destination)

    assert payload["columns"] == [
        {
            "itemOID": "IT.AE.AESTDTC",
            "name": "AESTDTC",
            "label": "Start Date/Time of Adverse Event",
            "dataType": "date",
        }
    ]
    assert payload["rows"] == [["2012-12"], ["2012-12-02"]]


def test_write_dataset_rejects_invalid_string_temporal_value(tmp_path) -> None:
    """Reject invalid ISO 8601 values when writing string-backed temporal columns."""
    table = pa.table({"AESTDTC": ["2012-13"]})
    destination = tmp_path / "ae-invalid.json"
    metadata = {
        "datasetJSONVersion": "1.1",
        "itemGroupOID": "IG.AE",
        "name": "AE",
        "label": "Adverse Events",
        "columns": [
            {
                "name": "AESTDTC",
                "label": "Start Date/Time of Adverse Event",
                "dataType": "date",
            }
        ],
    }

    with pytest.raises(DataValidationError) as exc_info:
        write_dataset(table, destination, metadata)

    assert exc_info.value.context["column_name"] == "AESTDTC"
    assert exc_info.value.context["reason"] == "value_conversion_error"


def test_write_dataset_uses_actual_column_type_over_embedded_metadata(tmp_path) -> None:
    """Write columns from actual table types and fill decimal targetDataType."""
    schema = pa.schema(
        [
            pa.field(
                "AVAL",
                pa.float32(),
                metadata={
                    b"itemOID": b"IT.FLOAT.AVAL",
                    b"label": b"Analysis Value",
                    b"dataType": b"string",
                    b"targetDataType": b"integer",
                    b"length": b"12",
                },
            ),
            pa.field(
                "CHG",
                pa.decimal128(38, 18),
                metadata={
                    b"itemOID": b"IT.DEC.CHG",
                    b"label": b"Change from Baseline",
                },
            ),
        ],
        metadata={
            b"name": b"ADLB",
            b"label": b"Lab Data",
            b"itemGroupOID": b"IG.ADLB",
        },
    )
    table = pa.Table.from_arrays(
        [
            pa.array([1.5], type=pa.float32()),
            pa.array([Decimal("2.500000000000000000")], type=pa.decimal128(38, 18)),
        ],
        schema=schema,
    )
    destination = tmp_path / "adlb.json"

    write_dataset(table, destination)
    payload = load_dataset_payload(destination)

    assert payload["columns"] == [
        {
            "itemOID": "IT.FLOAT.AVAL",
            "name": "AVAL",
            "label": "Analysis Value",
            "dataType": "float",
            "length": 12,
        },
        {
            "itemOID": "IT.DEC.CHG",
            "name": "CHG",
            "label": "Change from Baseline",
            "dataType": "decimal",
            "targetDataType": "decimal",
        },
    ]


def test_write_dataset_readstat_metadata(tmp_path) -> None:
    """Build export metadata from pandas input plus readstat metadata."""
    dataframe = pa.table({"USUBJID": ["SUBJ-001"]}).to_pandas()
    readstat_meta = SimpleNamespace(
        table_name="ADSL",
        file_label="Subject Level Analysis Dataset",
        column_names=["USUBJID"],
        column_names_to_labels={"USUBJID": "Unique Subject Identifier"},
        variable_storage_width={"USUBJID": 20},
    )
    destination = tmp_path / "adsl.json"
    write_dataset(
        dataframe,
        destination,
        {"itemGroupOID": "IG.ADSL"},
        readstat_meta=readstat_meta,
    )
    dataset_payload = canonicalize_dataset_payload(load_dataset_payload(destination))

    assert {key: dataset_payload[key] for key in ("name", "label", "itemGroupOID", "records")} == load_expected_json("expected_write_readstat_projection.json")


def test_write_dataset_metadata_precedence(define_xml_file, tmp_path) -> None:
    """Preserve Arrow, explicit, and Define-XML metadata precedence."""
    schema = pa.schema(
        [
            pa.field(
                "USUBJID",
                pa.string(),
                metadata={
                    b"itemOID": b"IT.ARROW.USUBJID",
                    b"label": b"Arrow Label",
                    b"dataType": b"string",
                    b"length": b"12",
                },
            )
        ],
        metadata={
            b"name": b"ARROW_NAME",
            b"studyOID": b"STUDY.ARROW",
        },
    )
    table = pa.Table.from_arrays([pa.array(["SUBJ-001"])], schema=schema)
    destination = tmp_path / "merged.json"

    write_dataset(
        table,
        destination,
        {
            "itemGroupOID": "IG.ADSL",
            "label": "Explicit Label",
            "columns": [{"name": "USUBJID", "length": 99}],
        },
        define_xml=define_xml_file,
    )
    document = load_dataset_payload(destination)

    expected_document = load_expected_json("expected_write_metadata_precedence.json")
    assert {key: document[key] for key in ("name", "label", "studyOID", "metaDataVersionOID", "metaDataRef")} == expected_document["metadata"]
    assert document["columns"] == expected_document["columns"]


def test_write_dataset_rejects_unknown_output_suffix(sample_metadata: dict, tmp_path) -> None:
    """Fail when the output format cannot be inferred from the destination."""
    table = pa.table({"USUBJID": ["SUBJ-001"]})

    with pytest.raises(DataValidationError) as exc_info:
        write_dataset(table, tmp_path / "adsl.unknown", sample_metadata)

    assert exc_info.value.message == "could not determine output format from destination"
    assert exc_info.value.context["destination"].endswith(".unknown")


def test_write_dataset_rejects_unsupported_output_format(sample_metadata: dict, tmp_path) -> None:
    """Fail when an explicit output format is not supported."""
    table = pa.table({"USUBJID": ["SUBJ-001"]})

    with pytest.raises(DataValidationError) as exc_info:
        write_dataset(table, tmp_path / "adsl.json", sample_metadata, output_format="xml")

    assert exc_info.value.message == "unsupported output format"
    assert exc_info.value.context["output_format"] == "xml"


def test_write_dataset_rejects_invalid_frame_type(sample_metadata: dict, tmp_path) -> None:
    """Fail when the frame is neither an Arrow table nor a pandas DataFrame."""
    with pytest.raises(DataValidationError) as exc_info:
        write_dataset(["SUBJ-001"], tmp_path / "adsl.json", sample_metadata)

    assert exc_info.value.message == "frame must be a pyarrow Table or pandas DataFrame"
    assert exc_info.value.context["frame_type"] == "list"
