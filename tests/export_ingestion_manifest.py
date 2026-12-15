"""Export the registered test data files as a manifest for end-to-end ingestion tests.

Each entry names a data file in gs://crucible-ingestion-test-data, the ingestor that
should claim it, and the key paths and types its packet has (from tests/schemas), so a
suite that uploads the file to a live Crucible can check what ingestion wrote without
depending on jsonschema. Paths are lists of keys; values are not included.

The default tier keeps the smallest file of each ingestor, if it is under
DEFAULT_MAX_BYTES. Files listed in the registry but absent from tests/data are marked
missing. dataset_fields leaves out unique_id and public, which the test's own dataset
creation sets.

    uv run python tests/export_ingestion_manifest.py > manifest.json
"""

import json
import sys

from make_schemas import DATA_DIR, REGISTRY, SCHEMA_DIR

BUCKET = "gs://crucible-ingestion-test-data"
SECTIONS = ("dataset_fields", "scientific_metadata")
DEFAULT_MAX_BYTES = 25 * 1024 * 1024
SET_AT_CREATION = {"unique_id", "public"}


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
            "key_paths": {section: [p for p in key_paths(schema["properties"][section])
                                    if p[0][0] not in SET_AT_CREATION]
                          for section in SECTIONS},
            "counts": {key: array_size(schema, key)
                       for key in ("keywords", "samples", "children", "thumbnails")},
        })

    smallest = {}
    for e in entries:
        if not e["missing"] and e["size"] <= DEFAULT_MAX_BYTES and (e["ingestor"] not in smallest
                                 or e["size"] < smallest[e["ingestor"]]["size"]):
            smallest[e["ingestor"]] = e
    for e in entries:
        e["tier"] = "default" if smallest.get(e["ingestor"]) is e else "full"

    json.dump({"bucket": BUCKET, "files": entries}, sys.stdout, indent=2)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
