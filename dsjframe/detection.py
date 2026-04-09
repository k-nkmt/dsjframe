"""
Lightweight format detection for Dataset-JSON family sources.
"""

from __future__ import annotations
from pathlib import Path
from typing import BinaryIO

from .errors import DataValidationError


_GZIP_HEADER = b"\x1f\x8b\x08"


def detect_payload_format(payload: bytes, suffix: str | None = None) -> str:
    suffix_hint = _suffix_to_format(suffix)
    if suffix_hint is not None:
        return suffix_hint

    content_hint = _detect_content_hint(payload)
    if content_hint is not None:
        return content_hint
    raise DataValidationError("could not determine dataset format")


def detect_source_format(source: str | Path | bytes | BinaryIO) -> dict[str, object | None]:
    suffix: str | None = None
    try:
        payload, suffix = _read_source_preview(source)
    except DataValidationError:
        return {
            "ok": False,
            "format": "unknown",
            "is_empty": False,
            "suffix_hint": None,
            "content_hint": None,
            "issue_code": "unsupported_input_source",
            "message": "unsupported input source",
        }

    if not payload.strip():
        return {
            "ok": False,
            "format": _suffix_to_format(suffix) or "unknown",
            "is_empty": True,
            "suffix_hint": _suffix_to_format(suffix),
            "content_hint": None,
            "issue_code": "empty_input",
            "message": "empty input payload",
        }

    suffix_hint = _suffix_to_format(suffix)
    content_hint = _detect_content_hint(payload, suffix_hint=suffix_hint)
    if suffix_hint is None and content_hint is None:
        return {
            "ok": False,
            "format": "unknown",
            "is_empty": False,
            "suffix_hint": None,
            "content_hint": None,
            "issue_code": "unknown_format",
            "message": "could not determine dataset format",
        }

    if suffix_hint is not None and content_hint is not None and suffix_hint != content_hint:
        return {
            "ok": False,
            "format": content_hint,
            "is_empty": False,
            "suffix_hint": suffix_hint,
            "content_hint": content_hint,
            "issue_code": "format_mismatch",
            "message": f"file suffix indicates {suffix_hint} but content looks like {content_hint}",
        }

    detected_format = suffix_hint or content_hint or "unknown"
    return {
        "ok": True,
        "format": detected_format,
        "is_empty": False,
        "suffix_hint": suffix_hint,
        "content_hint": content_hint,
        "issue_code": None,
        "message": None,
    }


def _read_source_preview(source: str | Path | bytes | BinaryIO) -> tuple[bytes, str | None]:
    if isinstance(source, bytes):
        return source, None
    if isinstance(source, (str, Path)):
        path = Path(source)
        with path.open("rb") as handle:
            return _read_handle_preview(handle, path.suffix.lower()), path.suffix.lower()
    if hasattr(source, "read"):
        position = source.tell() if hasattr(source, "tell") and hasattr(source, "seek") else None
        payload = _read_handle_preview(source)
        if position is not None:
            source.seek(position)
        return payload, None
    raise DataValidationError("unsupported input source", source_type=type(source).__name__)


def _read_handle_preview(handle: BinaryIO, suffix: str | None = None) -> bytes:
    start_position = handle.tell() if hasattr(handle, "tell") and hasattr(handle, "seek") else None
    header = _to_bytes(handle.read(len(_GZIP_HEADER)))
    if header.startswith(_GZIP_HEADER):
        return header

    if suffix == ".dsjc":
        return header

    if start_position is not None:
        handle.seek(start_position)
        return _read_text_preview(handle)

    return _read_text_preview(handle, initial=header)


def _read_text_preview(handle: BinaryIO, *, initial: bytes = b"", max_non_empty_lines: int = 2) -> bytes:
    preview = bytearray()
    non_empty_lines = 0
    pending = initial

    while non_empty_lines < max_non_empty_lines:
        line = _to_bytes(handle.readline())
        if pending:
            line = pending + line
            pending = b""
        if not line:
            break
        preview.extend(line)
        if line.strip():
            non_empty_lines += 1

    return bytes(preview)


def _to_bytes(value: bytes | str) -> bytes:
    if isinstance(value, bytes):
        return value
    return value.encode("utf-8")


def _suffix_to_format(suffix: str | None) -> str | None:
    if suffix == ".json":
        return "json"
    if suffix == ".ndjson":
        return "ndjson"
    if suffix == ".dsjc":
        return "dsjc"
    return None


def _detect_content_hint(payload: bytes, *, suffix_hint: str | None = None) -> str | None:
    if payload.startswith(_GZIP_HEADER):
        return "dsjc"

    lines, has_line_break = _read_non_empty_prefix_lines(payload.lstrip(), max_lines=2)
    if len(lines) >= 2 and lines[0].startswith(b"{") and lines[1][:1] in {b"[", b"{"}:
        return "ndjson"
    if suffix_hint == "ndjson" and len(lines) == 1 and lines[0].startswith(b"{") and has_line_break:
        return "ndjson"
    if lines and lines[0].startswith(b"{"):
        return "json"
    return None


def _read_non_empty_prefix_lines(payload: bytes, *, max_lines: int) -> tuple[list[bytes], bool]:
    lines: list[bytes] = []
    start = 0
    has_line_break = False
    while start < len(payload) and len(lines) < max_lines:
        newline_index = payload.find(b"\n", start)
        if newline_index == -1:
            raw_line = payload[start:]
            start = len(payload)
        else:
            has_line_break = True
            raw_line = payload[start:newline_index]
            start = newline_index + 1
        if not raw_line.strip():
            continue
        lines.append(raw_line.lstrip())
    return lines, has_line_break
