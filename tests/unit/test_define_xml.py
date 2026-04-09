from __future__ import annotations

import json
from pathlib import Path

from dsjframe.metadata import load_define_xml_dataset_metadata, load_define_xml_map


def _load_expected_json(name: str) -> dict:
    output_dir = Path(__file__).resolve().parents[1] / "data" / "output"
    return json.loads((output_dir / name).read_text(encoding="utf-8"))


def test_define_xml_dataset_metadata(define_xml_file) -> None:
    """Load dataset-level metadata from Define-XML."""
    metadata = load_define_xml_dataset_metadata(define_xml_file, "IG.ADSL")

    assert metadata == _load_expected_json("expected_define_xml_dataset_metadata.json")


def test_define_xml_column_metadata(define_xml_file) -> None:
    """Load column-level metadata from Define-XML."""
    column_map = load_define_xml_map(define_xml_file, "IG.ADSL")

    assert column_map == _load_expected_json("expected_define_xml_column_map.json")


def test_define_xml_column_metadata_with_types(official_example_define_xml_file) -> None:
    """Load dataType and length from the official example Define-XML."""
    column_map = load_define_xml_map(official_example_define_xml_file, "IG.ADSL")

    assert column_map["STUDYID"] == _load_expected_json("expected_define_xml_official_example_studyid.json")