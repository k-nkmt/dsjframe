from __future__ import annotations

import pyarrow as pa

from dsjframe.conversion import build_arrow_schema, resolve_empty_string_null_indexes, rows_to_arrow_table
from dsjframe.metadata import split_dataset


def test_build_arrow_schema_maps_dataset_json_types(dataset_json_payload) -> None:
    """Build representative Arrow types from Dataset-JSON column definitions."""
    dataset_metadata, columns = split_dataset(dataset_json_payload)

    schema = build_arrow_schema(columns, dataset_metadata)

    assert schema.field("DTC").type == pa.string()
    assert schema.field("ADT").type == pa.date32()
    assert schema.field("ATM").type == pa.time64("us")
    assert schema.field("ADTM").type == pa.timestamp("us")
    assert schema.field("AVAL").type == pa.decimal128(38, 18)
    assert schema.field("REF").type == pa.string()


def test_build_arrow_schema_maps_float_and_double_types() -> None:
    """Map float and double to distinct Arrow floating-point types."""
    schema = build_arrow_schema(
        [
            {"itemOID": "IT.FLOAT32", "name": "FLOAT32", "label": "Float32", "dataType": "float"},
            {"itemOID": "IT.FLOAT64", "name": "FLOAT64", "label": "Float64", "dataType": "double"},
        ],
        {},
    )

    assert schema.field("FLOAT32").type == pa.float32()
    assert schema.field("FLOAT64").type == pa.float64()


def test_rows_to_arrow_table_replaces_empty_strings_during_conversion() -> None:
    columns = [
        {"itemOID": "IT.TEXT", "name": "TEXT", "label": "Text", "dataType": "string"},
        {"itemOID": "IT.COUNT", "name": "COUNT", "label": "Count", "dataType": "integer"},
    ]
    schema = build_arrow_schema(columns, {})
    indexes = resolve_empty_string_null_indexes(columns, True)

    preserved = rows_to_arrow_table([["", 1], ["A", 2]], columns, schema)
    replaced = rows_to_arrow_table([["", 1], ["A", 2]], columns, schema, empty_string_null_indexes=indexes)

    assert preserved.to_pylist()[0] == {"TEXT": "", "COUNT": 1}
    assert replaced.to_pylist()[0] == {"TEXT": None, "COUNT": 1}


def test_resolve_empty_string_null_indexes_targets_all_string_columns_when_enabled() -> None:
    columns = [
        {"itemOID": "IT.TEXT", "name": "TEXT", "label": "Text", "dataType": "string"},
        {"itemOID": "IT.URI", "name": "URI", "label": "URI", "dataType": "URI"},
        {"itemOID": "IT.COUNT", "name": "COUNT", "label": "Count", "dataType": "integer"},
    ]

    assert resolve_empty_string_null_indexes(columns, True) == (0, 1)
    assert resolve_empty_string_null_indexes(columns, False) == ()