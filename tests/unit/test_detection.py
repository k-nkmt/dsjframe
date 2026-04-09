from __future__ import annotations

import io

from dsjframe.detection import detect_source_format


def test_detect_source_format_reports_info(dataset_json_file, dataset_ndjson_file, dataset_dsjc_file, tmp_path) -> None:
    """Report each supported format and detect empty input."""
    empty_file = tmp_path / "empty.json"
    empty_file.write_text("\n", encoding="utf-8")

    json_report = detect_source_format(dataset_json_file)
    ndjson_report = detect_source_format(dataset_ndjson_file)
    dsjc_report = detect_source_format(dataset_dsjc_file)
    empty_report = detect_source_format(empty_file)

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


def test_detect_source_format_reports_suffix_content_mismatch(tmp_path) -> None:
    """Report a mismatch when the suffix and content disagree."""
    mismatched_file = tmp_path / "mismatch.json"
    mismatched_file.write_text('{"name":"META","columns":[]}\n[]\n', encoding="utf-8")

    report = detect_source_format(mismatched_file)

    assert report["ok"] is False
    assert report["format"] == "ndjson"
    assert report["suffix_hint"] == "json"
    assert report["content_hint"] == "ndjson"
    assert report["issue_code"] == "format_mismatch"


def test_detect_source_format_uses_binary_io_content_hint() -> None:
    """Use the content hint instead of a suffix for BinaryIO input."""
    report = detect_source_format(io.BytesIO(b'{"name":"META","columns":[]}\n["SUBJ-001"]\n'))

    assert report == {
        "ok": True,
        "format": "ndjson",
        "is_empty": False,
        "suffix_hint": None,
        "content_hint": "ndjson",
        "issue_code": None,
        "message": None,
    }


def test_detect_source_format_accepts_metadata_only_ndjson_suffix(tmp_path) -> None:
    """Treat a single metadata line as NDJSON when the suffix is .ndjson."""
    metadata_only_file = tmp_path / "metadata-only.ndjson"
    metadata_only_file.write_text('{"name":"META","columns":[]}\n', encoding="utf-8")

    report = detect_source_format(metadata_only_file)

    assert report == {
        "ok": True,
        "format": "ndjson",
        "is_empty": False,
        "suffix_hint": "ndjson",
        "content_hint": "ndjson",
        "issue_code": None,
        "message": None,
    }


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


def test_detect_source_format_reports_unknown_binary_io_payload() -> None:
    """Return unknown_format for BinaryIO input with no suffix or content hint."""
    report = detect_source_format(io.BytesIO(b"plain text payload"))

    assert report == {
        "ok": False,
        "format": "unknown",
        "is_empty": False,
        "suffix_hint": None,
        "content_hint": None,
        "issue_code": "unknown_format",
        "message": "could not determine dataset format",
    }
