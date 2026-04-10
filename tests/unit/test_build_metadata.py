from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa

from dsjframe import build_metadata


def _load_expected_json(name: str) -> dict | list:
    output_dir = Path(__file__).resolve().parents[1] / "data" / "output"
    return json.loads((output_dir / name).read_text(encoding="utf-8"))


def test_build_metadata_defaults_item_group_oid() -> None:
    """Fill itemGroupOID automatically from the dataset name when it is missing."""
    metadata = build_metadata(metadata={"name": "ADSL", "label": "Subject Level Analysis Dataset"})

    assert metadata["itemGroupOID"] == "IG.ADSL"


def test_build_metadata_precedence(define_xml_file) -> None:
    """Preserve metadata precedence at both field and column level."""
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
    readstat_meta = SimpleNamespace(
        table_name="READSTAT_NAME",
        file_label="Readstat Label",
        column_names=["USUBJID"],
        column_names_to_labels={"USUBJID": "Readstat Column Label"},
        variable_storage_width={"USUBJID": 20},
        original_variable_types={"USUBJID": "$20."},
    )

    metadata = build_metadata(
        frame=table,
        metadata={
            "itemGroupOID": "IG.ADSL",
            "label": "Explicit Label",
            "columns": [{"name": "USUBJID", "length": 99}],
        },
        define_xml=define_xml_file,
        readstat_meta=readstat_meta,
    )

    assert {key: metadata[key] for key in ("name", "label", "studyOID", "metaDataVersionOID")} == {
        "name": "ADSL",
        "label": "Explicit Label",
        "studyOID": "STUDY.001",
        "metaDataVersionOID": "MDV.001",
    }
    assert metadata["metaDataRef"] == "define.xml"
    assert metadata["columns"] == _load_expected_json("expected_build_metadata_precedence_columns.json")


def test_build_metadata_define_xml_resolves_item_group_oid_from_name(custom_define_item_group_oid_file) -> None:
    """Resolve itemGroupOID from the dataset name when Define-XML is provided."""
    table = pa.table({"USUBJID": ["SUBJ-001"]})

    metadata = build_metadata(
        frame=table,
        metadata={"name": "ADSL", "label": "Subject Level Analysis Dataset"},
        define_xml=custom_define_item_group_oid_file,
    )

    canonical = dict(metadata)
    canonical.pop("datasetJSONCreationDateTime", None)
    assert canonical == _load_expected_json("expected_build_metadata_custom_define_item_group_oid.json")


def test_build_metadata_saspy_schema_aliases() -> None:
    """Accept saspy-style schema metadata keys as Dataset-JSON metadata."""
    schema = pa.schema(
        [
            pa.field(
                "USUBJID",
                pa.string(),
                metadata={
                    b"label": b"Unique Subject Identifier",
                    b"sas_format": b"$CHAR20.",
                    b"length": b"20",
                    b"sortedby": b"1",
                },
            )
        ],
        metadata={
            b"name": b"ADSL",
            b"memlabel": b"Subject Level Analysis Dataset",
        },
    )
    table = pa.Table.from_arrays([pa.array(["SUBJ-001"])], schema=schema)

    metadata = build_metadata(frame=table)

    assert {key: metadata[key] for key in ("name", "label", "itemGroupOID")} == {
        "name": "ADSL",
        "label": "Subject Level Analysis Dataset",
        "itemGroupOID": "IG.ADSL",
    }
    assert metadata["columns"] == _load_expected_json("expected_build_metadata_saspy_columns.json")


def test_build_metadata_uses_actual_column_type_over_embedded_type_metadata() -> None:
    """Resolve export column types from the actual table schema and fill decimal targetDataType."""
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
                    b"dataType": b"float",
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

    metadata = build_metadata(frame=table)

    assert metadata["columns"] == [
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


def test_build_metadata_preserves_declared_temporal_type_for_string_column() -> None:
    """Keep declared logical date/time types when the physical export column is already string-backed."""
    schema = pa.schema(
        [
            pa.field(
                "AESTDTC",
                pa.string(),
                metadata={
                    b"itemOID": b"IT.AE.AESTDTC",
                    b"label": b"Start Date/Time of Adverse Event",
                    b"dataType": b"date",
                    b"targetDataType": b"integer",
                },
            )
        ],
        metadata={
            b"name": b"AE",
            b"label": b"Adverse Events",
            b"itemGroupOID": b"IG.AE",
        },
    )
    table = pa.Table.from_arrays([pa.array(["2012-12", "2012-12-02"])], schema=schema)

    metadata = build_metadata(frame=table)

    assert metadata["columns"] == [
        {
            "itemOID": "IT.AE.AESTDTC",
            "name": "AESTDTC",
            "label": "Start Date/Time of Adverse Event",
            "dataType": "date",
        }
    ]