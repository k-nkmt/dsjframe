# Changelog

All notable changes to this project are documented in this file.

## v0.9.1

### Fixed
- Preserve declared `date`, `time`, and `datetime` metadata for text-backed temporal columns during export.

### Added
- Validate string-backed temporal values as ISO 8601 text, including reduced-precision partial dates such as `YYYY` and `YYYY-MM`.
- Ignore `targetDataType: "integer"` for text-backed temporal columns so partial dates and other ISO 8601 text values remain text-backed.

## v0.9.0

### Added

- Initial release.
