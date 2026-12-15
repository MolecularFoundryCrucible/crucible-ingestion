"""prefer_parsed: precedence for metadata an ingestor owns (fresh parse wins)."""
import copy
from types import SimpleNamespace

import requests

from crucible_ingestion.client import set_client
from crucible_ingestion.data_ingestion import replace_scientific_metadata
from crucible_ingestion.packet import IngestionPacket
from crucible_ingestion.utils import get_path, prefer_parsed, set_path


def test_parsed_values_and_lists_win():
    assert prefer_parsed({"n": 3, "runs": [1, 2, 3]}, {"n": 2, "runs": [1, 2]}) == {"n": 3, "runs": [1, 2, 3]}


def test_empty_parsed_values_keep_existing_ones():
    assert prefer_parsed({"gas": None, "note": ""}, {"gas": "Ar", "note": "x"}) == {"gas": "Ar", "note": "x"}


def test_keys_only_in_existing_are_dropped():
    assert prefer_parsed({"a": 1}, {"a": 0, "stale": 5}) == {"a": 1}


def test_nested_dicts_recurse():
    assert prefer_parsed({"x": {"a": 1, "b": None}}, {"x": {"a": 0, "b": 7, "c": 9}}) == {"x": {"a": 1, "b": 7}}


def test_paths():
    data = {}
    set_path(data, ("a", "b"), 1)
    assert data == {"a": {"b": 1}}
    assert get_path(data, ("a", "b")) == 1
    assert get_path(data, ("a", "missing")) is None
    assert get_path({"a": 1}, ("a", "b")) is None


class MetadataStore:
    """The API's metadata routes: replace honours If-Match, and one other write lands
    between the first read and the first replace."""

    def __init__(self, document, concurrent_edit):
        self.document = document
        self.version = 0
        self.concurrent_edit = concurrent_edit

    def get_scientific_metadata(self, dsid):
        return {"scientific_metadata": copy.deepcopy(self.document), "etag": str(self.version)}

    def replace_scientific_metadata(self, dsid, document, etag=None):
        if self.concurrent_edit:
            self.concurrent_edit(self.document)
            self.concurrent_edit = None
            self.version += 1
        if etag != str(self.version):
            response = requests.Response()
            response.status_code = 412
            raise requests.exceptions.HTTPError(response=response)
        self.document = document
        self.version += 1
        return {"scientific_metadata": document, "etag": str(self.version)}


def test_push_replaces_owned_blocks_and_keeps_concurrent_edits():
    stored = {"FID": {"log_file": "set_FID.LOG", "compounds": {"CH4": [1]}, "note": "hand"},
              "TCD": {"injection_count": 5}}
    store = MetadataStore(stored, lambda doc: doc.update(comment="added meanwhile"))
    set_client(SimpleNamespace(datasets=store))
    try:
        packet = IngestionPacket(unique_id="dsid", ingestion_class="GCLogIngestor",
                                 scientific_metadata={"FID": {"log_file": "set_FID.LOG",
                                                              "injection_count": 3}},
                                 owned_metadata_paths=[["FID"]])
        replace_scientific_metadata(packet)
    finally:
        set_client(None)

    assert store.document == {"FID": {"log_file": "set_FID.LOG", "injection_count": 3},
                              "TCD": {"injection_count": 5},
                              "comment": "added meanwhile"}
