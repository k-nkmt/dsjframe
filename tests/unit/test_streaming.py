from __future__ import annotations

import gzip
import io

import pytest

from dsjframe.errors import DataValidationError
from dsjframe.streaming import iter_dataset_rows, load_streaming_metadata
from tests.integration.helpers import load_expected_json


def test_streaming_shared_rows(dataset_ndjson_file, tmp_path) -> None:
    """Share the same metadata and rows between NDJSON and DSJC."""
    dsjc_path = tmp_path / "adsl.dsjc"
    dsjc_path.write_bytes(gzip.compress(dataset_ndjson_file.read_bytes(), compresslevel=6))

    ndjson_metadata = load_streaming_metadata(dataset_ndjson_file, "ndjson")
    dsjc_metadata = load_streaming_metadata(dsjc_path, "dsjc")
    columns = [column["name"] for column in ndjson_metadata["columns"]]

    ndjson_rows = list(iter_dataset_rows(dataset_ndjson_file, "ndjson", columns))
    dsjc_rows = list(iter_dataset_rows(dsjc_path, "dsjc", columns))

    assert ndjson_metadata == dsjc_metadata
    assert ndjson_rows == dsjc_rows


def test_streaming_skips_blank_lines_and_normalizes_dict_rows(input_data_dir) -> None:
    """Skip blank lines and normalize dict rows into column-ordered arrays."""
    expected = load_expected_json("expected_load_streaming_small.json")
    ndjson_path = input_data_dir / "streaming_small.ndjson"

    metadata = load_streaming_metadata(ndjson_path, "ndjson")
    rows = list(iter_dataset_rows(ndjson_path, "ndjson", [column["name"] for column in metadata["columns"]]))

    assert metadata == {key: value for key, value in expected.items() if key != "rows"}
    assert rows == expected["rows"]


def test_streaming_reports_invalid_json_and_invalid_dsjc_payload(input_data_dir) -> None:
    """Distinguish metadata or row JSON errors from corrupted DSJC payloads."""
    with pytest.raises(DataValidationError) as metadata_exc:
        load_streaming_metadata(input_data_dir / "streaming_invalid_metadata.ndjson", "ndjson")

    with pytest.raises(DataValidationError) as row_exc:
        list(
            iter_dataset_rows(
                io.BytesIO(
                    b'{"datasetJSONCreationDateTime":"2026-03-25T00:00:00Z","datasetJSONVersion":"1.1","itemGroupOID":"IG.AE","name":"AE","label":"Adverse Events","columns":[{"itemOID":"IT.AE.USUBJID","name":"USUBJID","label":"Unique Subject Identifier","dataType":"string"}],"records":1}\nnot-json\n'
                ),
                "ndjson",
                ["USUBJID"],
            )
        )

    with pytest.raises(DataValidationError) as dsjc_exc:
        load_streaming_metadata(b"\x1f\x8b\x08broken", "dsjc")

    with pytest.raises(DataValidationError) as format_exc:
        load_streaming_metadata(input_data_dir / "streaming_small.ndjson", "json")

    assert metadata_exc.value.context["reason"] == "json_decode_error"
    assert row_exc.value.context["reason"] == "json_decode_error"
    assert row_exc.value.context["row_index"] == 0
    assert dsjc_exc.value.context["reason"] == "decompression_error"
    assert format_exc.value.context["dataset_format"] == "json"
