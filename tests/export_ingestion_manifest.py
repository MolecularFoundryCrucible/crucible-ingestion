"""Export the registered test data files as a manifest for end-to-end ingestion tests.

Each entry names a data file in gs://crucible-ingestion-test-data, the ingestor that
should claim it, and the key paths and types its packet has (from tests/schemas), so a
suite that uploads the file to a live Crucible can check what ingestion wrote without
depending on jsonschema. Paths are lists of keys; values are not included.

dataset_fields lists only the fields push_packet() writes to the record. companions are
files the ingestor reads alongside the file, to upload to the same dataset. requires says
what Crucible must already hold for a file's ingestor to produce everything its schema
has. The default tier keeps the smallest file of each ingestor that is under
DEFAULT_MAX_BYTES and requires nothing. Files listed in the registry but absent from
tests/data are marked missing.

    uv run python tests/export_ingestion_manifest.py > manifest.json
"""

import json
import sys
import xml.etree.ElementTree as ET
from pathlib import PurePosixPath

from make_schemas import DATA_DIR, REGISTRY, SCHEMA_DIR

from crucible_ingestion.data_ingestion import PATCHABLE_DATASET_FIELDS

BUCKET = "gs://crucible-ingestion-test-data"
DEFAULT_MAX_BYTES = 25 * 1024 * 1024
REQUIRES = {
    "SpinRunIngestor_10kLegacy": [
        "creates or reuses samples with fixed MFIDs from the file",
        "links samples to precursors by MFID or name"],
    "NirvanaMultiPosLineScanIngestor": [
        "creates or reuses samples with fixed MFIDs from the file",
        "links samples to precursors by MFID"],
    "RgaTeyBatchIngestor": ["samples in project 10k_perovskites"],
}


def key_paths(schema, prefix=()):
    """[path, type] for every key a schema object requires, typed ones only."""
    out = []
    properties = schema.get("properties", {})
    for key in schema.get("required", []):
        node = properties.get(key, {})
        kind = node.get("type")
        if kind is None:
            continue  # None when the schema was made: not pinned, may be absent
        path = prefix + (key,)
        out.append([list(path), kind])
        if kind == "object":
            out.extend(key_paths(node, path))
    return out


def companions(name, ingestor):
    """Files the ingestor reads alongside this one; upload them to the same dataset."""
    path = PurePosixPath(name)
    if ingestor == "SerIngestor":
        found = [path.stem[:-2] + ".emi"]
    elif ingestor == "AttolightCLIngestor":
        files = ET.parse(DATA_DIR / name).getroot().find("Files")
        found = [child.text for child in files if child.text != path.name]
    else:
        return []
    return [str(path.with_name(f)) for f in found if (DATA_DIR / path.with_name(f)).is_file()]


def array_size(schema, key):
    node = schema["properties"].get(key, {})
    return node.get("minItems", 0)


def main():
    registry = json.loads(REGISTRY.read_text())
    entries = []
    for sha256, entry in sorted(registry.items(), key=lambda item: item[1]["file"]):
        path = DATA_DIR / entry["file"]
        schema = json.loads((SCHEMA_DIR / entry["schema"]).read_text())
        entries.append({
            "name": entry["file"],
            "uri": f"{BUCKET}/{entry['file']}",
            "sha256": sha256,
            "size": path.stat().st_size if path.is_file() else None,
            "missing": not path.is_file(),
            "ingestor": entry["ingestor"],
            "requires": REQUIRES.get(entry["ingestor"], []),
            "companions": companions(entry["file"], entry["ingestor"]) if path.is_file() else [],
            "key_paths": {
                "dataset_fields": [p for p in key_paths(schema["properties"]["dataset_fields"])
                                   if p[0][0] in PATCHABLE_DATASET_FIELDS],
                "scientific_metadata": key_paths(schema["properties"]["scientific_metadata"]),
            },
            "counts": {key: array_size(schema, key)
                       for key in ("keywords", "samples", "children", "thumbnails")},
        })

    smallest = {}
    for e in entries:
        eligible = not e["missing"] and not e["requires"] and e["size"] <= DEFAULT_MAX_BYTES
        if eligible and (e["ingestor"] not in smallest or e["size"] < smallest[e["ingestor"]]["size"]):
            smallest[e["ingestor"]] = e
    for e in entries:
        e["tier"] = "default" if smallest.get(e["ingestor"]) is e else "full"

    json.dump({"bucket": BUCKET, "files": entries}, sys.stdout, indent=2)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
