from __future__ import annotations

from pathlib import Path
from typing import BinaryIO

from .detection import detect_source_format
from .read import load_dataset_source, read_dataset_table, validate_streaming_dataset
from .write import write_dataset_file
from .conversion import build_arrow_schema as _build_arrow_schema, normalize_frame_to_table, validate_rows_against_schema
from .errors import MissingDependencyError
from .metadata import apply_export_defaults, enrich_export_metadata, extract_embedded_metadata, extract_readstat_metadata, merge_metadata_layers, resolve_define_xml_columns, resolve_export_columns, split_dataset
from .validation import build_validation_result, issue_from_exception, validate_dataset_structure, validate_export_metadata, validate_records_count

try:
    import pandas as pd  

    _HAS_PANDAS = True
except ImportError:  
    pd = None
    _HAS_PANDAS = False


def read_dataset(
    source: str | Path | bytes | BinaryIO,
    *,
    as_pandas: bool = False,
    out_metadata: bool = False,
    empty_to_null: bool = True,
    partial_as_null: bool = False,
) -> object:
    """Read a Dataset-JSON-family source and return tabular data.

    Parameters
    ----------
    source:
        Path, bytes, or file-like object containing Dataset-JSON, Dataset-NDJSON,
        or DSJC content.
    as_pandas:
        When ``True``, return a pandas DataFrame. Otherwise return a pyarrow Table.
    out_metadata:
        When ``True``, return a second value containing metadata shaped like a
        ``pyreadstat`` metadata object. For pandas output this allows
        ``frame, meta = read_dataset(..., as_pandas=True, out_metadata=True)``.
    empty_to_null:
        When ``True``, replace empty strings in string-like columns with nulls
        during row conversion. This is enabled by default.
    partial_as_null:
        When ``True``, replace valid reduced-precision ``YYYY`` and ``YYYY-MM``
        values with nulls for date or datetime columns whose ``targetDataType``
        is ``integer``. Defaults to ``False``.

    Returns
    -------
    pyarrow.Table | tuple[pyarrow.Table, object] | pandas.DataFrame | tuple[pandas.DataFrame, object]
        Parsed tabular data. Arrow output preserves dataset-level metadata in
        schema metadata. When ``out_metadata`` is ``True``, a second object
        with ``pyreadstat``-like attributes is returned.
    """
    table, readstat_meta = read_dataset_table(
        source,
        empty_to_null=empty_to_null,
        partial_as_null=partial_as_null,
    )
    if as_pandas:
        if not _HAS_PANDAS:
            raise MissingDependencyError("pandas support is not installed", dependency="pandas")
        frame = table.to_pandas()
        frame.attrs["readstat_meta"] = readstat_meta
        if out_metadata:
            return frame, readstat_meta
        return frame
    if out_metadata:
        return table, readstat_meta
    return table


def detect_format(source: str | Path | bytes | BinaryIO) -> dict[str, object | None]:
    """Detect dataset file format without fully converting the payload.

    Parameters
    ----------
    source:
        Path, bytes, or file-like object to inspect.

    Returns
    -------
    dict
        Lightweight report describing the detected format and basic source hints.

        Returned keys:
        - ``ok``: ``True`` when suffix and content hints are usable and consistent.
        - ``format``: detected format name such as ``json``, ``ndjson``, or ``dsjc``.
        - ``is_empty``: ``True`` when the input payload is empty.
        - ``suffix_hint``: file suffix hint when available.
        - ``content_hint``: content-based format hint when available.
        - ``issue_code``: short error code when detection failed or hints disagree.
        - ``message``: human-readable failure message when detection failed or hints disagree.
    """
    return detect_source_format(source)


def validate_dataset(
    source: str | Path | bytes | BinaryIO,
    *,
    validate_metadata: bool = True,
    validate_data: bool = True,
) -> dict[str, object | None]:
    """Validate a dataset payload and return a diagnostic report.

    Parameters
    ----------
    source:
        Path, bytes, or file-like object containing Dataset-JSON-family content.
    validate_metadata:
        When ``True``, validate dataset-level metadata and column definitions
        without traversing row values.
    validate_data:
        When ``True``, validate row arrays and value types against the declared
        columns via Arrow conversion, and verify that ``records`` matches the
        actual row count when present.

    Returns
    -------
    dict
        Validation result with metadata and data status flags.

        Returned keys:
        - ``ok``: overall validation result.
        - ``format``: detected input format.
        - ``metadata_valid``: whether metadata validation passed. ``None`` when skipped.
        - ``data_valid``: whether row/value validation passed. ``None`` when skipped.
        - ``issue_code``: short error code when validation failed.
        - ``message``: human-readable failure message when validation failed.
    """
    format_info = detect_source_format(source)
    if not bool(format_info["ok"]):
        return build_validation_result(
            False,
            str(format_info["format"]),
            False,
            False,
            {"code": format_info["issue_code"], "message": format_info["message"]},
        )

    if str(format_info["format"]) in {"ndjson", "dsjc"}:
        return validate_streaming_dataset(
            source,
            format_info,
            validate_metadata=validate_metadata,
            validate_data=validate_data,
        )

    try:
        source_format, dataset = load_dataset_source(source)
    except Exception as exc:
        return build_validation_result(False, str(format_info["format"]), False, False, issue_from_exception(exc, default_code="load_error"))

    dataset_metadata, columns = split_dataset(dataset)
    metadata_section = dict(dataset_metadata)
    metadata_section["columns"] = columns
    rows = dataset.get("rows", [])

    if validate_metadata:
        try:
            validate_dataset_structure(metadata_section)
        except Exception as exc:
            return build_validation_result(
                False,
                source_format,
                False,
                None if not validate_data else None,
                issue_from_exception(exc, default_code="schema_error"),
            )

    if validate_data:
        try:
            schema = _build_arrow_schema(columns, dataset_metadata)
            row_count = validate_rows_against_schema(rows, columns, schema)
            validate_records_count(dataset_metadata.get("records"), row_count)
        except Exception as exc:
            return build_validation_result(
                False,
                source_format,
                True if validate_metadata else None,
                False,
                issue_from_exception(exc, default_code="type_error"),
            )

    return build_validation_result(
        True,
        source_format,
        True if validate_metadata else None,
        True if validate_data else None,
    )


def build_schema(source_or_dataset: str | Path | bytes | BinaryIO | dict) -> object:
    """Build an Arrow schema from a Dataset-JSON source or dataset.

    Parameters
    ----------
    source_or_dataset:
        Dataset-JSON dict or a Dataset-JSON-family input source.

    Returns
    -------
    pyarrow.Schema
        Arrow schema derived from Dataset-JSON column metadata.
    """
    if isinstance(source_or_dataset, dict):
        dataset_metadata, columns = split_dataset(source_or_dataset)
        return _build_arrow_schema(columns, dataset_metadata)

    if isinstance(source_or_dataset, list):
        raise TypeError("build_schema() expects a Dataset-JSON document dict, not a columns list")

    _, dataset = load_dataset_source(source_or_dataset)
    dataset_metadata, columns = split_dataset(dataset)
    return _build_arrow_schema(columns, dataset_metadata)


def build_metadata(
    *,
    frame=None,
    metadata: dict | None = None,
    define_xml: str | Path | None = None,
    readstat_meta=None,
) -> dict:
    """Build validated Dataset-JSON metadata without writing output rows.

    Parameters
    ----------
    frame:
        Optional pyarrow Table or pandas DataFrame used to infer column metadata.
    metadata:
        Explicit Dataset-JSON metadata that takes precedence over embedded and
        derived metadata.
    define_xml:
        Optional Define-XML path used to supplement dataset-level and column-level
        metadata.
    readstat_meta:
        Optional ``pyreadstat`` metadata object merged into the generated
        Dataset-JSON metadata.

    Returns
    -------
    dict
        Dataset-JSON metadata including validated column metadata.
    """
    embedded_metadata = extract_embedded_metadata(frame) if frame is not None else {}
    readstat_metadata = extract_readstat_metadata(readstat_meta)
    explicit_metadata = metadata or {}
    lower_priority_metadata = merge_metadata_layers(readstat_metadata, embedded_metadata)
    if frame is not None:
        table = normalize_frame_to_table(frame)
        lookup_metadata = merge_metadata_layers(lower_priority_metadata, explicit_metadata)
        lookup_item_group_oid = lookup_metadata.get("itemGroupOID")
        lookup_name = lookup_metadata.get("name")
        lower_priority_metadata = enrich_export_metadata(
            lower_priority_metadata,
            define_xml,
            item_group_oid=lookup_item_group_oid if isinstance(lookup_item_group_oid, str) else None,
            dataset_name=lookup_name if isinstance(lookup_name, str) else None,
        )
        resolved_metadata = merge_metadata_layers(lower_priority_metadata, explicit_metadata)
        resolved_metadata = apply_export_defaults(resolved_metadata, table)
        resolved_metadata["columns"] = resolve_export_columns(
            resolved_metadata,
            table,
            define_xml,
            explicit_columns=explicit_metadata.get("columns") if isinstance(explicit_metadata.get("columns"), list) else None,
            item_group_oid=resolved_metadata.get("itemGroupOID") if isinstance(resolved_metadata.get("itemGroupOID"), str) else None,
        )
    else:
        lookup_metadata = merge_metadata_layers(lower_priority_metadata, explicit_metadata)
        lookup_item_group_oid = lookup_metadata.get("itemGroupOID")
        lookup_name = lookup_metadata.get("name")
        lower_priority_metadata = enrich_export_metadata(
            lower_priority_metadata,
            define_xml,
            item_group_oid=lookup_item_group_oid if isinstance(lookup_item_group_oid, str) else None,
            dataset_name=lookup_name if isinstance(lookup_name, str) else None,
        )
        resolved_metadata = merge_metadata_layers(lower_priority_metadata, explicit_metadata)
        resolved_metadata = apply_export_defaults(resolved_metadata, frame)
        if define_xml:
            resolved_metadata["columns"] = resolve_define_xml_columns(
                resolved_metadata,
                define_xml,
                explicit_columns=explicit_metadata.get("columns") if isinstance(explicit_metadata.get("columns"), list) else None,
                item_group_oid=resolved_metadata.get("itemGroupOID") if isinstance(resolved_metadata.get("itemGroupOID"), str) else None,
            )
    validate_export_metadata(resolved_metadata)
    return resolved_metadata


def write_dataset(
    frame,
    destination: str | Path,
    metadata: dict | None = None,
    *,
    output_format: str | None = None,
    define_xml: str | Path | None = None,
    readstat_meta=None,
    compression_level: int = 6,
    json_indent: int | None = 2,
) -> str:
    """Write a table object as Dataset-JSON, NDJSON, or DSJC.

    Parameters
    ----------
    frame:
        A pyarrow Table or pandas DataFrame to serialize.
    destination:
        Output file path. The suffix is used to infer the output format when
        ``output_format`` is omitted.
    metadata:
        Optional dataset metadata used to build the output payload. When omitted,
        the library derives values from Arrow schema metadata, ``readstat_meta``,
        and defaults via ``build_metadata``.
    output_format:
        Optional explicit format override. Allowed values are ``json``,
        ``ndjson``, and ``dsjc``.
    define_xml:
        Optional Define-XML file used to supplement dataset and column metadata.
    readstat_meta:
        Optional ``pyreadstat`` metadata object merged before explicit metadata
        and before Define-XML enrichment.
    compression_level:
        Compression level used for DSJC output. Ignored for ``json`` and
        ``ndjson`` output.
    json_indent:
        JSON output indentation. Use ``None`` to emit compact one-line JSON.
        Ignored for ``ndjson`` and ``dsjc`` output.

    Returns
    -------
    str
        Human-readable success message including the written path and format.
    """
    enriched_metadata = build_metadata(
        frame=frame,
        metadata=metadata,
        define_xml=define_xml,
        readstat_meta=readstat_meta,
    )
    return write_dataset_file(
        frame,
        enriched_metadata,
        destination,
        output_format=output_format,
        define_xml=define_xml,
        compression_level=compression_level,
        json_indent=json_indent,
    )