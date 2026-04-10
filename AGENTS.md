# AGENTS.md
Technical information for developers and AI agents. For end-user information, see [README.md](README.md).

## Purpose
This repository provides a Python library for reading, writing, and validating Dataset-JSON with Apache Arrow.
It is designed around data frames and tables rather than file-to-file conversion, with an emphasis on type-aware conversion and validation.

Conversion to and from formats such as CSV or XPT is intentionally handled through other libraries. The package is designed to integrate cleanly with tools such as `pyreadstat` and `saspy`.

## Development Environment
This project uses `uv`.

Install the environment:

```bash
uv sync
```

Run the test suite:

```bash
uv run pytest
```

## Architecture Notes

### Built Around Tables

`dsjframe` is not a file-to-file conversion tool.
The main use cases are reading Dataset-JSON into a table for downstream processing, or exporting a table that has already been prepared in python, R or Arrow-compatible tools as Dataset-JSON.

Arrow is a strong fit here because it preserves types explicitly and interoperates well with tools such as pandas, polars, and R.

### Integration With Existing Tools

`dsjframe` does not directly read or write formats such as CSV or XPT.
Those conversions are expected to happen through existing libraries.

`pyreadstat` metadata can be passed into `dsjframe` during export, and `read_dataset(..., out_metadata=True)` can return metadata shaped like a `pyreadstat` metadata object.
This makes it easier to fit the library into existing SAS-related workflows.

The library can also read metadata from `define.xml`, and it can reuse Arrow schema metadata produced by `saspy`.

### Performance
The library should scale to large datasets.
Plain JSON is read as a full document. Large datasets are expected to use NDJSON or DSJC, where streaming is used instead. Streaming behavior should rely on Arrow-backed processing wherever practical.

### Validation Scope
Validation matters because JSON, unlike XPT and other binary formats, does not provide integrity by itself.
For that reason, the library performs as many checks as practical in addition to JSON Schema validation.
One thing it does not try to validate is whether `datasetJSONCreationDateTime` matches the file modification time.
File timestamps can change for reasons unrelated to the dataset content, including normal Git operations, so checksums or similar mechanisms are a better fit for tamper detection and integrity verification.

String-backed temporal values are validated as ISO 8601 text during row conversion.
The implementation accepts reduced-precision partial dates such as `YYYY` and `YYYY-MM` for temporal text values, while still rejecting malformed values.

### Text-Backed Temporal Columns
Dataset-JSON can represent temporal variables with numeric targets, but `dsjframe` keeps a stricter export rule for text-backed temporal columns.
If a source frame column is physically string-backed and metadata declares it as `date`, `time`, or `datetime`, the logical temporal `dataType` is preserved for export metadata, but `targetDataType: "integer"` is not emitted.
The Dataset-JSON data model can represent numeric temporal targets, but this library intentionally keeps text-backed temporal variables text-backed because those columns may carry partial dates or other ISO 8601 text that should not be reinterpreted as numeric temporal values.

### Decimal Handling
Dataset-JSON stores decimal values as strings, but `dsjframe` keeps them as Arrow decimal values in memory.
Arrow requires both precision and scale, and the library currently uses precision 38 with scale 18.
That maps to `decimal128`, which is large enough for the common cases this project targets, so truncation is rarely necessary during reads.
When writing, values become Python `Decimal` objects again. If `length` is specified, the output is formatted to fit that width while preserving fixed-point decimal output when possible.

### Length Handling
Arrow supports variable-length values, so the library does not enforce fixed-width reads from `length` or truncate values to match it.
This avoids accidental data loss when `length` is missing or configured incorrectly.
`length` is only used during decimal export, where it is treated as a write-time constraint.
If the exact decimal value would not fit within the configured width, writing fails with an error instead of rounding the value.

### Missing Values
The specification says:  
> Missing values are represented by null. Empty strings are represented by "".
In practice, though, character missing values are still often represented as `""`, similar to SAS workflows.
Because Arrow is better aligned with null for missing data, reads convert empty strings in string-like columns to null by default.

### DSJC Policy
- Treat DSJC as gzip-compressed NDJSON.
- Reject `.dsjc` payloads without a valid gzip header as `invalid DSJC payload`.

Compressed Dataset-JSON v1.1 still has open specification issues and may be revised.
The current DSJC implementation follows the available examples ahead of the final specification, so future spec updates may require behavior changes.

Reference:
https://github.com/cdisc-org/DataExchange-DatasetJson/blob/master/doc/compressed-dataset-json1-1.md

Related issue:
https://github.com/cdisc-org/DataExchange-DatasetJson/issues/43

## Processing Flow

Read
1. Detect the source format and parse the input.
2. Load the dataset metadata section.
3. Validate the dataset structure with JSON Schema.
4. Build an Arrow schema from the column definitions.
5. Convert rows while validating row shape and value types.
6. Verify that `records`, when present, matches the actual row count.
7. Build `pyreadstat`-compatible metadata.

Write
1. Merge metadata from explicit input, Define-XML, embedded Arrow metadata, and `readstat` metadata.
2. Apply defaults and resolve column metadata.
3. Validate the export metadata.
4. Serialize and write JSON, NDJSON, or DSJC output.

Validate
1. Detect the source format and parse the input.
2. Validate the dataset structure with JSON Schema.
3. Build an Arrow schema from the column definitions.
4. Validate row shape and value types through Arrow-based conversion.
5. Verify that `records`, when present, matches the actual row count.

## Module Layout

| Module | Responsibility |
| --- | --- |
| `dsjframe/api.py` | Public API |
| `dsjframe/detection.py` | Format detection |
| `dsjframe/streaming.py` | Shared NDJSON and DSJC line streaming |
| `dsjframe/read.py` | Read orchestration |
| `dsjframe/write.py` | Write orchestration |
| `dsjframe/validation.py` | Schema-first metadata validation, temporal text validation, and result assembly |
| `dsjframe/metadata.py` | Metadata merging, Define-XML handling, and readstat integration |
| `dsjframe/conversion.py` | Arrow schema construction and row conversion |

- Internal functions that are tested directly should use normal names and document their responsibility in the module docstring.

## Test Coverage Map

| Test | Main Target |
| --- | --- |
| `tests/unit/test_detection.py` | `dsjframe/detection.py` |
| `tests/unit/test_streaming.py` | `dsjframe/streaming.py` |
| `tests/unit/test_validation.py` | `dsjframe/validation.py` |
| `tests/unit/test_define_xml.py` | `dsjframe/metadata.py` |
| `tests/integration/test_api_read.py` | `read_dataset` |
| `tests/integration/test_api_write.py` | `write_dataset` |
| `tests/integration/test_api_utility.py` | `detect_format`, `validate_dataset`, `build_metadata`, `build_schema` |
| `tests/integration/test_roundtrip_regression.py` | Regression coverage using shared fixtures and official examples |

## License
AGPL

Code from this repository that is provided to an AI system, and code produced from that input, is treated as a derivative work.
Redistributing an AI-based reimplementation without preserving this license is considered copyright infringement.
Verify the project license and purpose as needed and ensure compliance.

`tests/data/official_example` and `dsjframe/schema` are taken from https://github.com/cdisc-org/DataExchange-DatasetJson under the MIT license.