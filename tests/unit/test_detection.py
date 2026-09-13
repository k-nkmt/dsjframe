from __future__ import annotations

import io

from dsjframe.detection import detect_source_format


def test_detect_source_format_reports_info(dataset_json_file, input_data_dir, official_example_dsjc_file) -> None:
    """Report each supported format and detect empty input."""
    json_report = detect_source_format(dataset_json_file)
    ndjson_report = detect_source_format(input_data_dir / "adsl.ndjson")
    dsjc_report = detect_source_format(official_example_dsjc_file)
    empty_report = detect_source_format(input_data_dir / "empty.json")

    assert json_report["ok"] is True
    assert json_report["format"] == "json"
    assert "compression" not in json_report

    assert ndjson_report["ok"] is True
    assert ndjson_report["format"] == "ndjson"
    assert "compression" not in ndjson_report

    assert dsjc_report["ok"] is True
    assert dsjc_report["format"] == "dsjc"
    assert dsjc_report["content_hint"] == "dsjc"
    assert "compression" not in dsjc_report

    assert empty_report["ok"] is False
    assert empty_report["is_empty"] is True
    assert empty_report["issue_code"] == "empty_input"


def test_detect_source_format_reports_suffix_content_mismatch(input_data_dir) -> None:
    """Report a mismatch when the suffix and content disagree."""
    report = detect_source_format(input_data_dir / "format_mismatch.json")

    assert report["ok"] is False
    assert report["format"] == "ndjson"
    assert report["suffix_hint"] == "json"
    assert report["content_hint"] == "ndjson"
    assert report["issue_code"] == "format_mismatch"


def test_detect_source_format_uses_binary_io_content_hint(input_data_dir) -> None:
    """Use the content hint instead of a suffix for BinaryIO input."""
    payload = (input_data_dir / "streaming_small.ndjson").read_bytes()

    report = detect_source_format(io.BytesIO(payload))

    assert report == {
        "ok": True,
        "format": "ndjson",
        "is_empty": False,
        "suffix_hint": None,
        "content_hint": "ndjson",
        "issue_code": None,
        "message": None,
    }


def test_detect_source_format_accepts_metadata_only_ndjson_suffix(input_data_dir) -> None:
    """Treat a single metadata line as NDJSON when the suffix is .ndjson."""
    report = detect_source_format(input_data_dir / "streaming_metadata_only.ndjson")

    assert report == {
        "ok": True,
        "format": "ndjson",
        "is_empty": False,
        "suffix_hint": "ndjson",
        "content_hint": "ndjson",
        "issue_code": None,
        "message": None,
    }


def test_detect_source_format_keeps_ndjson_for_invalid_scalar_row(input_data_dir) -> None:
    """Leave malformed row-shape diagnosis to validation after format detection."""
    report = detect_source_format(input_data_dir / "streaming_row_not_array.ndjson")

    assert report == {
        "ok": True,
        "format": "ndjson",
        "is_empty": False,
        "suffix_hint": "ndjson",
        "content_hint": "ndjson",
        "issue_code": None,
        "message": None,
    }


def test_detect_source_format_does_not_treat_json_garbage_as_ndjson(input_data_dir) -> None:
    """Do not infer NDJSON merely because a complete JSON object has another line."""
    report = detect_source_format(input_data_dir / "invalid_trailing_text.json")

    assert report["ok"] is True
    assert report["format"] == "json"
    assert report["suffix_hint"] == "json"
    assert report["content_hint"] == "json"


def test_detect_source_format_handles_large_ndjson_metadata_line(tmp_path) -> None:
    """Detect NDJSON even when the metadata line is much larger than 8192 bytes."""
    large_label = "X" * 12000
    ndjson_file = tmp_path / "large-metadata.ndjson"
    ndjson_file.write_text(
        '{"name":"META","label":"' + large_label + '","columns":[]}\n[]\n',
        encoding="utf-8",
    )

    report = detect_source_format(ndjson_file)

    assert report == {
        "ok": True,
        "format": "ndjson",
        "is_empty": False,
        "suffix_hint": "ndjson",
        "content_hint": "ndjson",
        "issue_code": None,
        "message": None,
    }


def test_detect_source_format_reports_unknown_binary_io_payload(input_data_dir) -> None:
    """Return unknown_format for BinaryIO input with no suffix or content hint."""
    payload = (input_data_dir / "unknown_format.txt").read_bytes()

    report = detect_source_format(io.BytesIO(payload))

    assert report == {
        "ok": False,
        "format": "unknown",
        "is_empty": False,
        "suffix_hint": None,
        "content_hint": None,
        "issue_code": "unknown_format",
        "message": "could not determine dataset format",
    }
