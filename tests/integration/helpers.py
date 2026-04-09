from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any

from dsjframe import build_metadata, read_dataset
from dsjframe.conversion import arrow_table_to_rows


_OUTPUT_DATA_DIR = Path(__file__).resolve().parents[1] / "data" / "output"
_VALIDATION_DATA_DIR = Path(__file__).resolve().parents[1] / "data" / "validation"


def load_dataset_payload(path: Path) -> dict[str, Any]:
    if path.suffix == ".json":
        payload = json.loads(path.read_text(encoding="utf-8"))
    else:
        if path.suffix == ".ndjson":
            text = path.read_text(encoding="utf-8")
        else:
            text = gzip.decompress(path.read_bytes()).decode("utf-8")
        lines = [line for line in text.splitlines() if line.strip()]
        payload = json.loads(lines[0])
        payload["rows"] = [json.loads(line) for line in lines[1:]]

    payload.setdefault("records", len(payload.get("rows", [])))
    return payload


def canonicalize_dataset_payload(payload: dict[str, Any]) -> dict[str, Any]:
    canonical = dict(payload)
    canonical.pop("datasetJSONCreationDateTime", None)
    canonical.setdefault("records", len(canonical.get("rows", [])))
    return canonical


def canonicalize_metadata(metadata: dict[str, Any]) -> dict[str, Any]:
    canonical = dict(metadata)
    canonical.pop("datasetJSONCreationDateTime", None)
    return canonical


def load_canonical_dataset_payload(path: Path) -> dict[str, Any]:
    return canonicalize_dataset_payload(load_dataset_payload(path))


def load_expected_roundtrip_payload(path: Path) -> dict[str, Any]:
    payload = load_canonical_dataset_payload(path)
    table = read_dataset(path)
    metadata = build_metadata(
        frame=table,
        metadata={key: value for key, value in payload.items() if key not in {"rows", "records"}},
    )
    metadata["rows"] = arrow_table_to_rows(table)
    metadata["records"] = table.num_rows
    return canonicalize_dataset_payload(metadata)


def load_expected_json(name: str) -> dict[str, Any]:
    return json.loads((_OUTPUT_DATA_DIR / name).read_text(encoding="utf-8"))


def load_expected_validation_json(name: str) -> dict[str, Any]:
    return json.loads((_VALIDATION_DATA_DIR / name).read_text(encoding="utf-8"))