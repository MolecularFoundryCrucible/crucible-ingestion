import json
from dataclasses import dataclass, field, asdict
from typing import Optional

from .utils import EnhancedJSONEncoder


@dataclass
class IngestionPacket:
    unique_id: str
    ingestion_class: str
    file_to_upload: Optional[str] = None
    dataset_fields: dict = field(default_factory=dict)
    scientific_metadata: dict = field(default_factory=dict)
    keywords: list = field(default_factory=list)
    samples: list = field(default_factory=list)
    children: list = field(default_factory=list)
    thumbnails: list = field(default_factory=list)
    extra_files: list = field(default_factory=list)
    owned_metadata_paths: list = field(default_factory=list)

    def to_dict(self):
        return asdict(self)

    def to_json(self, path):
        with open(path, "w") as f:
            json.dump(self.to_dict(), f, cls=EnhancedJSONEncoder, indent=4)
        return path
