from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from xml.etree import ElementTree

import pyarrow as pa

from .errors import DefineXmlError, UnsupportedTypeError
from .validation import ensure_supported_column_types

_IGNORED_SCHEMA_METADATA_KEYS = {"pandas"}
_JSON_DATASET_FIELDS = {"sourceSystem"}
_INTEGER_COLUMN_FIELDS = {"length", "keySequence"}
_DATASET_FIELD_ORDER = (
    "datasetJSONCreationDateTime",
    "datasetJSONVersion",
    "fileOID",
    "dbLastModifiedDateTime",
    "originator",
    "sourceSystem",
    "studyOID",
    "metaDataVersionOID",
    "metaDataRef",
    "itemGroupOID",
    "name",
    "label",
    "records",
    "columns",
    "rows",
)
_COLUMN_FIELD_ORDER = (
    "itemOID",
    "name",
    "label",
    "dataType",
    "targetDataType",
    "length",
    "displayFormat",
    "keySequence",
)
_DATASET_SCHEMA_METADATA_KEYS = {
    "datasetJSONCreationDateTime",
    "datasetJSONVersion",
    "fileOID",
    "dbLastModifiedDateTime",
    "originator",
    "sourceSystem",
    "studyOID",
    "metaDataVersionOID",
    "metaDataRef",
    "itemGroupOID",
    "name",
    "label",
}
_TABLE_SCHEMA_METADATA_ALIASES = {
    "memlabel": "label",
}
_FIELD_METADATA_ALIASES = {
    "sas_format": "displayFormat",
    "sortedby": "keySequence",
}
_DEFINE_XML_DATA_TYPE_MAP = {
    "text": "string",
    "string": "string",
    "integer": "integer",
    "float": "float",
    "double": "double",
    "boolean": "boolean",
    "date": "date",
    "time": "time",
    "datetime": "datetime",
}
_TEMPORAL_DATA_TYPES = {"date", "time", "datetime"}


def split_dataset(dataset: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    columns = list(dataset.get("columns", []))
    dataset_metadata = {key: value for key, value in dataset.items() if key not in {"columns", "rows"}}
    return dataset_metadata, columns


def extract_embedded_metadata(frame: Any) -> dict[str, Any]:
    if isinstance(frame, pa.Table):
        metadata = _decode_schema_metadata(frame.schema.metadata)
        columns = []
        for field in frame.schema:
            column_metadata = _decode_field_metadata(field)
            if column_metadata:
                columns.append(column_metadata)
        if columns:
            metadata["columns"] = [order_column_metadata(column) for column in columns]
        return order_dataset_metadata(metadata)
    return {}


def merge_metadata_layers(*layers: dict[str, Any]) -> dict[str, Any]:
    merged: dict[str, Any] = {}
    column_layers: list[list[dict[str, Any]]] = []
    for layer in layers:
        if not layer:
            continue
        for key, value in layer.items():
            if value is None:
                continue
            if key == "columns":
                if isinstance(value, list):
                    column_layers.append(value)
                continue
            merged[key] = value

    merged_columns = merge_column_metadata_layers(*column_layers)
    if merged_columns:
        merged["columns"] = [order_column_metadata(column) for column in merged_columns]
    return order_dataset_metadata(merged)


def merge_column_metadata_layers(*column_layers: list[dict[str, Any]]) -> list[dict[str, Any]]:
    merged: dict[str, dict[str, Any]] = {}
    ordered_names: list[str] = []
    for columns in column_layers:
        for column in columns:
            name = column.get("name")
            if not isinstance(name, str) or not name:
                continue
            if name not in merged:
                merged[name] = {}
                ordered_names.append(name)
            merged[name].update({key: value for key, value in column.items() if value is not None})
    return [order_column_metadata(merged[name]) for name in ordered_names]


def apply_export_defaults(metadata: dict[str, Any], frame: Any) -> dict[str, Any]:
    resolved = dict(metadata)
    resolved["datasetJSONCreationDateTime"] = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    resolved.setdefault("datasetJSONVersion", "1.1")

    current_name = resolved.get("name")
    if isinstance(current_name, str) and current_name:
        resolved.setdefault("name", current_name)
        resolved.setdefault("itemGroupOID", f"IG.{current_name}")
    return order_dataset_metadata(resolved)


def resolve_export_columns(
    metadata: dict[str, Any],
    table: pa.Table,
    define_xml: str | Path | None,
    *,
    explicit_columns: list[dict[str, Any]] | None = None,
    item_group_oid: str | None = None,
) -> list[dict[str, Any]]:
    user_columns = {column["name"]: dict(column) for column in metadata.get("columns", [])}
    explicit_column_map = {column["name"]: dict(column) for column in explicit_columns or []}
    resolved = []
    inferred = infer_columns_from_table(table)
    dataset_name = metadata.get("name") if isinstance(metadata.get("name"), str) else None
    define_map = load_define_xml_map(
        define_xml,
        item_group_oid or metadata.get("itemGroupOID"),
        dataset_name=dataset_name,
    ) if define_xml else {}
    for column in inferred:
        merged = dict(column)
        merged.update(user_columns.get(column["name"], {}))
        if column["name"] in define_map:
            merged.update(define_map[column["name"]])
        merged.update(explicit_column_map.get(column["name"], {}))
        merged = _align_export_column_types(merged, column)
        merged.setdefault("itemOID", f"IT.{merged['name']}")
        merged.setdefault("label", merged["name"])
        resolved.append(order_column_metadata(merged))
    ensure_supported_column_types(resolved)
    return resolved


def _align_export_column_types(column: dict[str, Any], inferred_column: dict[str, Any]) -> dict[str, Any]:
    normalized = dict(column)
    normalized["name"] = inferred_column["name"]
    inferred_data_type = inferred_column["dataType"]
    declared_data_type = normalized.get("dataType")
    if inferred_data_type == "string" and declared_data_type in _TEMPORAL_DATA_TYPES:
        normalized["dataType"] = declared_data_type
    else:
        normalized["dataType"] = inferred_data_type

    data_type = normalized["dataType"]
    existing_target_data_type = normalized.get("targetDataType")
    if data_type == "decimal":
        normalized["targetDataType"] = "decimal"
    elif data_type in _TEMPORAL_DATA_TYPES:
        if inferred_data_type == "string":
            normalized.pop("targetDataType", None)
        elif existing_target_data_type == "integer":
            normalized["targetDataType"] = "integer"
        else:
            normalized.pop("targetDataType", None)
    else:
        normalized.pop("targetDataType", None)

    return normalized


def resolve_define_xml_columns(
    metadata: dict[str, Any],
    define_xml: str | Path,
    *,
    explicit_columns: list[dict[str, Any]] | None = None,
    item_group_oid: str | None = None,
) -> list[dict[str, Any]]:
    dataset_name = metadata.get("name") if isinstance(metadata.get("name"), str) else None
    define_columns = list(
        load_define_xml_map(
            define_xml,
            item_group_oid or metadata.get("itemGroupOID"),
            dataset_name=dataset_name,
        ).values()
    )
    merged_columns = merge_column_metadata_layers(
        define_columns,
        metadata.get("columns", []) if isinstance(metadata.get("columns"), list) else [],
        explicit_columns or [],
    )
    ensure_supported_column_types(merged_columns)
    return merged_columns


def enrich_export_metadata(
    metadata: dict[str, Any],
    define_xml: str | Path | None,
    *,
    item_group_oid: str | None = None,
    dataset_name: str | None = None,
) -> dict[str, Any]:
    enriched = dict(metadata)
    if not define_xml:
        return enriched

    resolved_dataset_name = dataset_name
    if resolved_dataset_name is None and isinstance(enriched.get("name"), str):
        resolved_dataset_name = enriched.get("name")
    dataset_metadata = load_define_xml_dataset_metadata(
        define_xml,
        item_group_oid or enriched.get("itemGroupOID"),
        dataset_name=resolved_dataset_name,
    )
    for key, value in dataset_metadata.items():
        enriched[key] = value
    enriched["metaDataRef"] = "define.xml"
    return order_dataset_metadata(enriched)


def order_dataset_metadata(metadata: dict[str, Any]) -> dict[str, Any]:
    ordered: dict[str, Any] = {}
    for key in _DATASET_FIELD_ORDER:
        if key not in metadata:
            continue
        value = metadata[key]
        if key == "columns" and isinstance(value, list):
            ordered[key] = [order_column_metadata(column) for column in value]
        else:
            ordered[key] = value
    for key, value in metadata.items():
        if key not in ordered:
            ordered[key] = value
    return ordered


def order_column_metadata(column: dict[str, Any]) -> dict[str, Any]:
    ordered: dict[str, Any] = {}
    for key in _COLUMN_FIELD_ORDER:
        if key in column:
            ordered[key] = column[key]
    for key, value in column.items():
        if key not in ordered:
            ordered[key] = value
    return ordered


def _decode_schema_metadata(schema_metadata: dict[bytes, bytes] | None) -> dict[str, Any]:
    decoded: dict[str, Any] = {}
    if not schema_metadata:
        return decoded

    for raw_key, raw_value in schema_metadata.items():
        key = raw_key.decode("utf-8")
        value = raw_value.decode("utf-8")
        if key in _IGNORED_SCHEMA_METADATA_KEYS:
            continue
        key = _TABLE_SCHEMA_METADATA_ALIASES.get(key, key)
        if key not in _DATASET_SCHEMA_METADATA_KEYS:
            continue
        decoded[key] = _decode_dataset_metadata_value(key, value)
    return order_dataset_metadata(decoded)


def _decode_field_metadata(field: pa.Field) -> dict[str, Any]:
    if not field.metadata:
        return {}

    metadata = {"name": field.name}
    for raw_key, raw_value in field.metadata.items():
        key = raw_key.decode("utf-8")
        key = _FIELD_METADATA_ALIASES.get(key, key)
        value = raw_value.decode("utf-8")
        metadata[key] = _decode_column_metadata_value(key, value)
    return order_column_metadata(metadata)


def _decode_dataset_metadata_value(key: str, value: str) -> Any:
    if key in _JSON_DATASET_FIELDS:
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


def _decode_column_metadata_value(key: str, value: str) -> Any:
    if key in _INTEGER_COLUMN_FIELDS:
        try:
            return int(value)
        except ValueError:
            return value
    return value


def extract_readstat_metadata(readstat_meta: Any | None) -> dict[str, Any]:
    if readstat_meta is None:
        return {}

    metadata: dict[str, Any] = {}
    table_name = getattr(readstat_meta, "table_name", None)
    file_label = getattr(readstat_meta, "file_label", None)
    if table_name:
        metadata["name"] = table_name
    if file_label:
        metadata["label"] = file_label

    column_names = list(getattr(readstat_meta, "column_names", []) or [])
    labels = dict(getattr(readstat_meta, "column_names_to_labels", {}) or {})
    storage_widths = dict(getattr(readstat_meta, "variable_storage_width", {}) or {})
    inferred_types = dict(getattr(readstat_meta, "readstat_variable_types", {}) or {})
    original_types = dict(getattr(readstat_meta, "original_variable_types", {}) or {})

    columns = []
    for name in column_names:
        column = {
            "name": name,
            "label": labels.get(name, name),
        }
        if name in storage_widths and storage_widths[name]:
            column["length"] = int(storage_widths[name])
        columns.append(column)

        original_type = str(original_types.get(name, "")).upper()
        readstat_type = str(inferred_types.get(name, "")).lower()
        if "DATE" in original_type:
            column["dataType"] = "date"
            column["targetDataType"] = "integer"
        elif "TIME" in original_type and "DATETIME" not in original_type:
            column["dataType"] = "time"
            column["targetDataType"] = "integer"
        elif "DATETIME" in original_type:
            column["dataType"] = "datetime"
            column["targetDataType"] = "integer"
        elif readstat_type == "double":
            column["dataType"] = "double"
        elif readstat_type == "string":
            column["dataType"] = "string"

    if columns:
        metadata["columns"] = columns
    return metadata


def build_readstat_metadata(dataset_metadata: dict[str, Any], columns: list[dict[str, Any]]) -> SimpleNamespace:
    column_names = [column["name"] for column in columns if isinstance(column.get("name"), str)]
    column_names_to_labels = {
        column["name"]: column.get("label", column["name"])
        for column in columns
        if isinstance(column.get("name"), str)
    }
    column_labels = [column_names_to_labels[name] for name in column_names]
    storage_widths = {
        column["name"]: int(column["length"])
        for column in columns
        if isinstance(column.get("name"), str) and isinstance(column.get("length"), int)
    }
    readstat_variable_types = {
        column["name"]: _infer_readstat_variable_type(column)
        for column in columns
        if isinstance(column.get("name"), str)
    }
    return SimpleNamespace(
        table_name=dataset_metadata.get("name"),
        file_label=dataset_metadata.get("label"),
        column_names=column_names,
        column_labels=column_labels,
        column_names_to_labels=column_names_to_labels,
        variable_storage_width=storage_widths,
        readstat_variable_types=readstat_variable_types,
        number_columns=len(column_names),
        number_rows=dataset_metadata.get("records"),
    )


def _infer_readstat_variable_type(column: dict[str, Any]) -> str:
    data_type = column.get("dataType")
    if data_type in {"string", "URI"}:
        return "string"
    if data_type == "boolean":
        return "int8"
    if data_type == "integer":
        return "int64"
    if data_type in {"decimal", "float", "double", "date", "time", "datetime"}:
        return "double"
    return "string"


def infer_columns_from_table(table: pa.Table) -> list[dict[str, Any]]:
    from .conversion import infer_dataset_columns

    try:
        return infer_dataset_columns(table)
    except UnsupportedTypeError as exc:
        if exc.context.get("column_name") is not None:
            raise
        raise UnsupportedTypeError(exc.message, column_name=None, data_type=exc.context.get("data_type")) from exc


def load_define_xml_map(
    define_xml: str | Path,
    item_group_oid: str | None,
    *,
    dataset_name: str | None = None,
) -> dict[str, dict[str, Any]]:
    root = _parse_define_xml(define_xml)
    item_defs = _load_define_xml_item_definitions(root)

    target_group = _resolve_item_group_def(root, item_group_oid, dataset_name)

    if target_group is None:
        raise DefineXmlError(
            "itemGroupOID not found in define.xml",
            reason="metadata_missing",
            item_group_oid=item_group_oid,
            dataset_name=dataset_name,
        )

    resolved = {}
    for node in target_group:
        if node.tag.rsplit("}", 1)[-1] != "ItemRef":
            continue
        item_oid = node.attrib.get("ItemOID")
        definition = item_defs.get(item_oid, {}).copy()
        if not definition:
            continue
        if "KeySequence" in node.attrib:
            definition["keySequence"] = int(node.attrib["KeySequence"])
        resolved[definition["name"]] = definition
    return resolved


def load_define_xml_dataset_metadata(
    define_xml: str | Path,
    item_group_oid: str | None,
    *,
    dataset_name: str | None = None,
) -> dict[str, Any]:
    root = _parse_define_xml(define_xml)

    dataset_metadata: dict[str, Any] = {}
    if root.attrib.get("Originator"):
        dataset_metadata["originator"] = root.attrib.get("Originator")
    if root.attrib.get("FileOID"):
        dataset_metadata["fileOID"] = root.attrib.get("FileOID")
        
    target_group = _resolve_item_group_def(root, item_group_oid, dataset_name)

    for node in root.iter():
        local_name = node.tag.rsplit("}", 1)[-1]
        if local_name == "Study" and node.attrib.get("OID"):
            dataset_metadata.setdefault("studyOID", node.attrib["OID"])
        elif local_name == "MetaDataVersion" and node.attrib.get("OID"):
            dataset_metadata.setdefault("metaDataVersionOID", node.attrib["OID"])
        elif local_name == "ItemGroupDef" and target_group is not None and node is target_group:
            if node.attrib.get("OID"):
                dataset_metadata.setdefault("itemGroupOID", node.attrib["OID"])
            if node.attrib.get("Name"):
                dataset_metadata.setdefault("name", node.attrib["Name"])
            if node.attrib.get("Label"):
                dataset_metadata.setdefault("label", node.attrib["Label"])
            if "label" not in dataset_metadata:
                description_label = _extract_translated_text(node)
                if description_label:
                    dataset_metadata.setdefault("label", description_label)
            break

    if target_group is None:
        raise DefineXmlError(
            "itemGroupOID not found in define.xml",
            reason="metadata_missing",
            item_group_oid=item_group_oid,
            dataset_name=dataset_name,
        )
    return dataset_metadata


def _resolve_item_group_def(
    root: ElementTree.Element,
    item_group_oid: str | None,
    dataset_name: str | None,
) -> ElementTree.Element | None:
    name_match = None

    for node in root.iter():
        if node.tag.rsplit("}", 1)[-1] != "ItemGroupDef":
            continue
        if item_group_oid and node.attrib.get("OID") == item_group_oid:
            return node
        if dataset_name and node.attrib.get("Name") == dataset_name and name_match is None:
            name_match = node

    if name_match is not None:
        return name_match
    return None


def _load_define_xml_item_definitions(root: ElementTree.Element) -> dict[str, dict[str, Any]]:
    item_definitions: dict[str, dict[str, Any]] = {}
    for node in root.iter():
        if node.tag.rsplit("}", 1)[-1] != "ItemDef":
            continue
        name = node.attrib.get("Name")
        item_oid = node.attrib.get("OID")
        if not name or not item_oid:
            continue

        column_definition: dict[str, Any] = {
            "name": name,
            "itemOID": item_oid,
            "label": _extract_translated_text(node) or name,
        }
        data_type = _map_define_xml_data_type(node.attrib.get("DataType"))
        if data_type is not None:
            column_definition["dataType"] = data_type
        if node.attrib.get("Length"):
            try:
                column_definition["length"] = int(node.attrib["Length"])
            except ValueError:
                pass
        item_definitions[item_oid] = column_definition
    return item_definitions


def _map_define_xml_data_type(data_type: str | None) -> str | None:
    if data_type is None:
        return None
    return _DEFINE_XML_DATA_TYPE_MAP.get(data_type.lower())


def _extract_translated_text(node: ElementTree.Element) -> str | None:
    for descendant in node.iter():
        if descendant.tag.rsplit("}", 1)[-1] == "TranslatedText" and descendant.text:
            return descendant.text.strip()
    return None


def _parse_define_xml(define_xml: str | Path) -> ElementTree.Element:
    try:
        return ElementTree.parse(str(define_xml)).getroot()
    except ElementTree.ParseError as exc:
        raise DefineXmlError("failed to parse define.xml", reason="parse_error", path=str(define_xml)) from exc