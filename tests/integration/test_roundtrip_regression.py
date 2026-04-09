from __future__ import annotations

import pytest

from dsjframe import read_dataset, write_dataset
from tests.integration.helpers import load_canonical_dataset_payload, load_expected_roundtrip_payload


def _without_source_system(payload: dict) -> dict:
    normalized = dict(payload)
    normalized.pop("sourceSystem", None)
    return normalized


def test_fixture_payloads_match(
    dataset_json_file,
    dataset_ndjson_file,
    dataset_dsjc_file,
) -> None:
    """Match canonical payloads across formats for the shared fixture set."""
    assert load_canonical_dataset_payload(dataset_json_file) == load_canonical_dataset_payload(dataset_ndjson_file)
    assert load_canonical_dataset_payload(dataset_json_file) == load_canonical_dataset_payload(dataset_dsjc_file)


def test_official_example_payloads_match(
    official_example_json_file,
    official_example_ndjson_file,
    official_example_dsjc_file,
) -> None:
    """Match canonical payloads across formats for the bundled official example."""
    json_payload = load_canonical_dataset_payload(official_example_json_file)
    ndjson_payload = load_canonical_dataset_payload(official_example_ndjson_file)
    dsjc_payload = load_canonical_dataset_payload(official_example_dsjc_file)

    assert json_payload == ndjson_payload
    assert _without_source_system(json_payload) == _without_source_system(dsjc_payload)


@pytest.mark.parametrize(
    "source_fixture_name",
    [
        "dataset_json_file",
        "dataset_ndjson_file",
        "dataset_dsjc_file",
        "official_example_json_file",
        "official_example_ndjson_file",
        "official_example_dsjc_file",
    ],
)
def test_fixture_roundtrip(source_fixture_name, request, tmp_path) -> None:
    """Round-trip every source format through every output format."""
    source_path = request.getfixturevalue(source_fixture_name)
    source_table = read_dataset(source_path)
    expected_payload = load_expected_roundtrip_payload(source_path)

    for output_suffix in (".json", ".ndjson", ".dsjc"):
        destination = tmp_path / f"roundtrip{output_suffix}"
        write_dataset(source_table, destination)

        assert read_dataset(destination).to_pylist() == source_table.to_pylist()
        assert load_canonical_dataset_payload(destination) == expected_payload