# Changelog

All notable changes to this project are documented in this file.

## v0.9.2

### Added
- Add `read_dataset(..., partial_as_null=True)` to replace valid `YYYY` and `YYYY-MM` values with null for date and datetime columns with `targetDataType: "integer"`.
- Expand the public error reference and developer testing guidance.
- Add regression coverage for format detection, input validation diagnostics, output errors, and utility API misuse.

### Fixed
- Preserve the NDJSON format hint when a `.ndjson` metadata line is followed by an invalid scalar row, allowing validation to report the row-shape error.
- Use a dedicated NDJSON metadata schema when validating NDJSON and DSJC input.
- Validate complete integer-target date strings instead of silently ignoring content after the first ten characters.

## v0.9.1

### Fixed
- Preserve declared `date`, `time`, and `datetime` metadata for text-backed temporal columns during export.

### Added
- Validate string-backed temporal values as ISO 8601 text, including reduced-precision partial dates such as `YYYY` and `YYYY-MM`.
- Ignore `targetDataType: "integer"` for text-backed temporal columns so partial dates and other ISO 8601 text values remain text-backed.

## v0.9.0

### Added

- Initial release.
