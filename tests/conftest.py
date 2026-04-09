from __future__ import annotations

import json
import gzip
from pathlib import Path

import pyarrow as pa
import pytest

from dsjframe import read_dataset


@pytest.fixture(scope="session")
def data_dir() -> Path:
    return Path(__file__).parent / "data"


@pytest.fixture(scope="session")
def input_data_dir(data_dir: Path) -> Path:
    return data_dir / "input"


@pytest.fixture(scope="session")
def official_example_dir(data_dir: Path) -> Path:
    return data_dir / "official_example"


@pytest.fixture(scope="session")
def dataset_json_payload() -> dict:
    path = Path(__file__).parent / "data" / "input" / "mixed_types.json"
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture
def dataset_json_file(input_data_dir: Path) -> Path:
    return input_data_dir / "mixed_types.json"


@pytest.fixture
def dataset_ndjson_file(tmp_path: Path, dataset_json_payload: dict) -> Path:
    path = tmp_path / "mixed_types.ndjson"
    metadata = {key: value for key, value in dataset_json_payload.items() if key != "rows"}
    lines = [json.dumps(metadata, separators=(",", ":"))]
    lines.extend(json.dumps(row, separators=(",", ":")) for row in dataset_json_payload["rows"])
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


@pytest.fixture
def dataset_dsjc_file(tmp_path: Path, dataset_ndjson_file: Path) -> Path:
    path = tmp_path / "mixed_types.dsjc"
    path.write_bytes(gzip.compress(dataset_ndjson_file.read_bytes(), compresslevel=6))
    return path


@pytest.fixture
def dataset_table(dataset_json_file: Path) -> pa.Table:
    table = read_dataset(dataset_json_file)
    assert isinstance(table, pa.Table)
    return table


@pytest.fixture
def dataset_metadata(dataset_json_payload: dict) -> dict:
    return {key: value for key, value in dataset_json_payload.items() if key != "rows"}


@pytest.fixture
def define_xml_file(input_data_dir: Path) -> Path:
    return input_data_dir / "define.xml"


@pytest.fixture(scope="session")
def official_example_define_xml_file(official_example_dir: Path) -> Path:
    return official_example_dir / "define.xml"


@pytest.fixture(scope="session")
def official_example_json_file(official_example_dir: Path) -> Path:
    return official_example_dir / "adsl.json"


@pytest.fixture(scope="session")
def official_example_ndjson_file(official_example_dir: Path) -> Path:
    return official_example_dir / "adsl.ndjson"


@pytest.fixture(scope="session")
def official_example_dsjc_file(official_example_dir: Path) -> Path:
    return official_example_dir / "adsl.dsjc"


@pytest.fixture
def arrow_table() -> pa.Table:
    return pa.table(
        {
            "USUBJID": ["SUBJ-001", "SUBJ-002"],
            "AGE": [35, None],
            "REFERENCE": ["https://example.com/1", "https://example.com/2"],
        }
    )


@pytest.fixture
def sample_metadata() -> dict:
    return {
        "datasetJSONCreationDateTime": "2026-03-25T00:00:00Z",
        "datasetJSONVersion": "1.1",
        "itemGroupOID": "IG.ADSL",
        "name": "ADSL",
        "label": "Subject Level Analysis Dataset",
    }


@pytest.fixture
def partial_column_metadata(sample_metadata: dict) -> dict:
    metadata = dict(sample_metadata)
    metadata["columns"] = [
        {"name": "USUBJID", "dataType": "string"},
        {"name": "AGE", "dataType": "integer"},
        {"name": "REFERENCE", "dataType": "URI"},
    ]
    return metadata


@pytest.fixture
def broken_define_xml_file(tmp_path: Path) -> Path:
    path = tmp_path / "broken.xml"
    path.write_text("<ODM>", encoding="utf-8")
    return path


@pytest.fixture(scope="session")
def custom_define_item_group_oid_file(input_data_dir: Path) -> Path:
    return input_data_dir / "custom_define_item_group_oid.xml"