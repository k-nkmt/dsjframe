from __future__ import annotations

import gzip
import io

from dsjframe.read import load_dataset_source
from tests.integration.helpers import load_expected_json


def test_load_dataset_source_normalizes_streaming_inputs(input_data_dir) -> None:
    """Normalize suffix-less streaming inputs to the same full payload shape."""
    expected = load_expected_json("expected_load_streaming_small.json")
    ndjson_bytes = (input_data_dir / "streaming_small.ndjson").read_bytes()

    ndjson_format, ndjson_payload = load_dataset_source(ndjson_bytes)
    dsjc_format, dsjc_payload = load_dataset_source(io.BytesIO(gzip.compress(ndjson_bytes, compresslevel=6)))

    assert ndjson_format == "ndjson"
    assert ndjson_payload == expected
    assert dsjc_format == "dsjc"
    assert dsjc_payload == expected