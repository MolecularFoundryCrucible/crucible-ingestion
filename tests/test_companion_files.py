"""Companion files (a .ser's .emi, an Attolight workspace's .txt and .sur files) are
downloaded from the dataset when they are not beside the file, as in the worker, which
fetches only the requested file under an opaque name."""
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest

from crucible_ingestion.client import set_client
from crucible_ingestion.data_ingestion import parse

DATA = Path(__file__).resolve().parent / "data"
DSID = "06h7qhsrynr21d7fqqkznqgrnr"
SER = DATA / "team05" / "STEM_diffraction_non-pixelated_1.ser"
WORKSPACE = DATA / "particle2_CL_workspace.xml"


class DatasetFiles:
    """The files of one dataset: list_files names them, download copies them out."""

    def __init__(self, *paths):
        self.by_mfid = {f"file{i}": p for i, p in enumerate(paths)}

    def list_files(self, dsid):
        return [{"mfid": mfid, "filename": p.name} for mfid, p in self.by_mfid.items()]

    def get(self, dsid, include_metadata=True):
        return None

    def download(self, mfid, output_dir="."):
        return shutil.copy(self.by_mfid[mfid], output_dir)


def alone(tmp_path, path):
    """The file by itself under an opaque name, as the worker stages it."""
    staged = tmp_path / "f3a9c1e0"
    shutil.copy(path, staged)
    return str(staged)


@pytest.fixture
def dataset():
    def install(*paths):
        files = DatasetFiles(*paths)
        set_client(SimpleNamespace(datasets=files, files=files))
    yield install
    set_client(None)


@pytest.mark.skipif(not SER.exists(), reason="team05 fixtures not synced")
def test_ser_reads_the_emi_from_the_dataset(tmp_path, dataset):
    dataset(SER, SER.with_name("STEM_diffraction_non-pixelated.emi"))
    packet = parse(alone(tmp_path, SER), DSID, "SerIngestor", file_name=SER.name)
    assert packet.dataset_fields["measurement"].strip() == "STEM nP SA Zoom Diffraction"
    assert "Mode []" in packet.scientific_metadata


@pytest.mark.skipif(not WORKSPACE.exists(), reason="Attolight fixtures not synced")
def test_attolight_reads_its_txt_and_sur_files_from_the_dataset(tmp_path, dataset):
    names = ["particle2_CL_microscopeStatus.txt", "particle2_CL_HYPCard.sur",
             "particle2_CL_HAADF.sur", "particle2_CL_ROI.sur"]
    dataset(WORKSPACE, *(DATA / n for n in names))
    packet = parse(alone(tmp_path, WORKSPACE), DSID, "AttolightCLIngestor", file_name=WORKSPACE.name)
    assert packet.scientific_metadata
    assert sorted(c["dataset"]["dataset_name"] for c in packet.children) == sorted(names[1:])
