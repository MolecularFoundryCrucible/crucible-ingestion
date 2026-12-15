"""JascoCdIngestor (JASCO J-815 circular dichroism .jws front/back pairs), fully offline.

The pure helpers and the push_packet extra-file handling run everywhere. The real-file
tests skip unless gs://crucible-ingestion-test-data/Bio_CD is synced into tests/data/Bio_CD.

    uv run pytest tests/test_jasco_cd_ingestor.py
"""
from __future__ import annotations

import filecmp
import shutil
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from crucible_ingestion.client import set_client
from crucible_ingestion.data_ingestion import parse, push_packet
from crucible_ingestion.ingestors.crucible_ingestor import cleanup_tmp_files
from crucible_ingestion.ingestors.jasco_cd_ingestor import (
    CSV_COLUMNS,
    CdPair,
    CdSpectrum,
    JascoCdIngestor,
    parse_jws_time,
    partner_name,
    side_of,
)
from crucible_ingestion.ingestors.registry import find_supported_ingestor
from crucible_ingestion.packet import IngestionPacket

CD_DATA = Path(__file__).parent / "data" / "Bio_CD"
PAIR_DIR = CD_DATA / "AC-pre1" / "CD"
requires_cd = pytest.mark.skipif(not (PAIR_DIR / "front-1.jws").exists(),
                                 reason="Bio_CD fixtures not synced")

TEST_DSID = "0tj5ftr59szcd0000g7f5yd9xr"
SAMPLE_ID = "0tsamp1e00000000000000000a"


# -- pure helpers -------------------------------------------------------------------

@pytest.mark.parametrize("name,expected", [
    ("front-1.jws", ("front", "1")),
    ("back-12.jws", ("back", "12")),
    ("Front_3.jws", ("front", "3")),
    ("sample.jws", None),
    ("front-a.jws", None),
])
def test_side_of(name, expected):
    assert side_of(name) == expected


@pytest.mark.parametrize("name,expected", [
    ("front-1.jws", "back-1.jws"),
    ("back-12.jws", "front-12.jws"),
    ("Front_3.jws", "Back_3.jws"),
    ("BACK-4.jws", "FRONT-4.jws"),
    ("sample.jws", None),
])
def test_partner_name(name, expected):
    assert partner_name(name) == expected


def test_times_are_instrument_local():
    assert parse_jws_time("2026-09-11 21:38:08").isoformat() == "2026-09-11T21:38:08-07:00"
    assert parse_jws_time("2026-12-11 21:38:08").isoformat() == "2026-12-11T21:38:08-08:00"
    assert parse_jws_time("") is None


def fake_spectrum(name, cd, absorbance, ht=None):
    wavelength = np.array([550.0, 500.0, 450.0, 400.0, 350.0])
    ht = ht if ht is not None else np.full(5, 300.0)
    rows = list(zip(wavelength, cd, ht, absorbance))
    jws = SimpleNamespace(header_names=["WAVELENGTH", "CD", "HT VOLTAGE", "ABSORBANCE"],
                          iter_data_rows=lambda: iter(rows),
                          metadata={"parameters": {"pathlength": "100 um"}})
    return CdSpectrum(source_file=name, path=name, jws=jws)


def test_pair_math_and_csv(tmp_path):
    front = fake_spectrum("front-1.jws", np.array([10.0, 20, 30, 40, 50]),
                          np.array([0.5, 1.0, 0.0, 2.0, 1.0]))
    back = fake_spectrum("back-1.jws", np.array([6.0, 10, 10, 20, 30]),
                         np.array([0.5, 1.0, 0.0, 2.0, 1.0]))
    pair = CdPair(front, back)
    assert pair.cd_gen.tolist() == [8, 15, 20, 30, 40]
    assert pair.cd_ldlb.tolist() == [2, 5, 10, 10, 10]
    assert pair.abs_avg.tolist() == [0.5, 1.0, 0.0, 2.0, 1.0]
    assert pair.g_factor[0] == pytest.approx(8 / (32980 * 0.5))
    assert np.isnan(pair.g_factor[2])  # abs_avg 0 -> no g-factor

    summary = pair.summary()
    assert summary["summary_range_nm"] == [400.0, 550.0]  # 350 nm is outside
    assert summary["cd_gen_extremum_mdeg"] == {"value": 30.0, "wavelength_nm": 400.0}
    assert summary["settings_match"] is True

    lines = Path(pair.to_csv(str(tmp_path / "p.csv"))).read_text().splitlines()
    assert lines[0] == ",".join(CSV_COLUMNS)
    assert lines[1].split(",")[7:9] == ["8", "2"]
    assert lines[3].split(",")[-1] == ""  # NaN g-factor written empty


def test_pair_rejects_different_axes():
    front = fake_spectrum("front-1.jws", np.ones(5), np.ones(5))
    back = fake_spectrum("back-1.jws", np.ones(5), np.ones(5))
    back._data = back.data.copy()
    back._data[:, 0] += 1
    with pytest.raises(ValueError, match="wavelength"):
        CdPair(front, back)


def test_does_not_claim_text_or_other_files(tmp_path):
    for name, content in (("front-1.txt", "front\n\"\"\nWAVELENGTH\tCD\tHT VOLTAGE\tABSORBANCE\n"),
                          ("front-1.jws", "not an OLE file")):
        path = tmp_path / name
        path.write_text(content)
        assert not JascoCdIngestor(file_to_upload=str(path)).is_file_supported()


# -- push_packet extra files ----------------------------------------------------------

class PushRecorder:
    def __init__(self, existing_files):
        self.existing = existing_files
        self.added = []
        recorder = self

        class Datasets:
            def get(self, dsid, include_metadata=True):
                return {"unique_id": dsid, "instrument_mfid": "0tinstr00000000000000000000"}

            def update(self, dsid, **kw):
                return {"unique_id": dsid}

            def list_files(self, dsid):
                return [{"filename": n} for n in recorder.existing]

            def add_file(self, dataset_mfid, file_path, ingestion_class=None, skip_ingestion=False):
                recorder.added.append((Path(file_path).name, ingestion_class, skip_ingestion))
                return {"ingestion_request": {"id": 7}}

            def update_scientific_metadata(self, *a, **kw):
                return {}

            def __getattr__(self, name):
                return lambda *a, **kw: []

        class Ingestions:
            def update(self, *a, **kw):
                return {}

        self.datasets = Datasets()
        self.ingestions = Ingestions()

    def __getattr__(self, name):
        return SimpleNamespace(__getattr__=lambda *a: None)


def test_push_packet_uploads_missing_extra_files_only(tmp_path):
    new = tmp_path / "back-1.txt"
    new.write_text("x")
    old = tmp_path / "front-1.txt"
    old.write_text("y")
    recorder = PushRecorder(existing_files=["front-1.jws", "back-1.jws", "front-1.txt"])
    set_client(recorder)
    try:
        packet = IngestionPacket(unique_id=TEST_DSID, ingestion_class="JascoCdIngestor",
                                 dataset_fields={}, extra_files=[str(old), str(new)])
        push_packet(packet)
    finally:
        set_client(None)
    assert recorder.added == [("back-1.txt", "JascoCdIngestor", True)]


# -- real files -----------------------------------------------------------------------

class FakeDatasets:
    def __init__(self, folder, names, record=None):
        self.folder, self.names, self.record = folder, names, record

    def get(self, dsid, include_metadata=True):
        return self.record

    def list_files(self, dsid):
        return [{"filename": n, "mfid": f"file-{n}", "size": 1, "sha256_hash": "x"} for n in self.names]


class FakeFiles:
    def __init__(self, folder):
        self.folder = folder
        self.downloads = []

    def download(self, file_mfid, output_dir="."):
        name = file_mfid.removeprefix("file-")
        self.downloads.append(name)
        dest = Path(output_dir) / name
        shutil.copy(self.folder / name, dest)
        return str(dest)


class FakeSamples:
    def list(self, dataset_mfid=None, **kwargs):
        return [{"unique_id": SAMPLE_ID}]


@pytest.fixture
def client_for():
    def make(folder, names, record=None):
        files = FakeFiles(folder)
        set_client(SimpleNamespace(datasets=FakeDatasets(folder, names, record),
                                   files=files, samples=FakeSamples()))
        return files
    yield make
    set_client(None)
    cleanup_tmp_files()


def parse_cd(folder, name):
    return parse(str(folder / name), TEST_DSID, "JascoCdIngestor", cleanup=False, file_name=name)


@requires_cd
def test_registry_detects_jws():
    _, name = find_supported_ingestor(str(PAIR_DIR / "front-1.jws"), TEST_DSID)
    assert name == "JascoCdIngestor"


@requires_cd
def test_real_pair(client_for):
    files = client_for(PAIR_DIR, ["front-1.jws", "back-1.jws"])
    packet = parse_cd(PAIR_DIR, "front-1.jws")
    assert files.downloads == ["back-1.jws"]

    md = packet.scientific_metadata
    assert md["instrument"]["model"] == "J-815"
    assert md["measurement_parameters"]["pathlength_um"] == 100.0
    assert md["measurement_parameters"]["units"]["CD"] == "mdeg"
    assert md["front"]["start_time"] == "2026-09-11T21:38:08-07:00"
    assert md["back"]["source_file"] == "back-1.jws"
    assert md["pair"]["complete"] is True
    assert md["pair"]["cd_gen_extremum_mdeg"]["wavelength_nm"] == 411.0

    fields = packet.dataset_fields
    assert (fields["measurement"], fields["data_type"], fields["data_format"]) == ("CD", "CD Spectrum", "jws")
    assert fields["instrument_name"] == "Jasco CD Spectrometer"
    assert fields["timestamp"] == "2026-09-11T21:38:08-07:00"

    assert [t["caption"] for t in packet.thumbnails] == ["front/back-1: CD gen/LDLB, g-factor, absorbance"]
    assert packet.thumbnails[0]["replace"] is True

    (child,) = packet.children
    assert child["dataset"]["dataset_name"] == "front/back-1 CD pair"
    assert child["sample_links"] == [SAMPLE_ID]
    csv_lines = Path(child["files_to_upload"][0]).read_text().splitlines()
    assert csv_lines[0] == ",".join(CSV_COLUMNS) and len(csv_lines) == 252

    exports = {Path(p).name: p for p in packet.extra_files}
    assert set(exports) == {"front-1.txt", "back-1.txt"}
    for name, path in exports.items():
        assert filecmp.cmp(path, PAIR_DIR / name, shallow=False), f"{name} differs from jws2txt"


@requires_cd
def test_back_file_finds_front_and_skips_existing_export(client_for):
    files = client_for(PAIR_DIR, ["front-1.jws", "back-1.jws", "front-1.txt"])
    packet = parse_cd(PAIR_DIR, "back-1.jws")
    assert files.downloads == ["front-1.jws"]
    assert packet.scientific_metadata["pair"]["complete"] is True
    # timestamp from the front side even when the back was ingested
    assert packet.dataset_fields["timestamp"] == "2026-09-11T21:38:08-07:00"
    assert [Path(p).name for p in packet.extra_files] == ["back-1.txt"]


@requires_cd
def test_uploader_recorded_partner_name_wins(client_for, tmp_path):
    shutil.copy(PAIR_DIR / "front-1.jws", tmp_path / "front-1.jws")
    shutil.copy(PAIR_DIR / "back-1.jws", tmp_path / "B1_back.jws")
    record = {"scientific_metadata": {"front_file": "front-1.jws", "back_file": "B1_back.jws"}}
    files = client_for(tmp_path, ["front-1.jws", "B1_back.jws"], record)
    packet = parse_cd(tmp_path, "front-1.jws")
    assert files.downloads == ["B1_back.jws"]
    assert packet.scientific_metadata["back"]["source_file"] == "B1_back.jws"


@requires_cd
def test_uploader_pair_label_names_child_and_thumbnail(client_for):
    record = {"scientific_metadata": {"pair_label": "CD-washed_1", "front_file": "front-1.jws",
                                      "back_file": "back-1.jws"}}
    client_for(PAIR_DIR, ["front-1.jws", "back-1.jws"], record)
    packet = parse_cd(PAIR_DIR, "front-1.jws")
    assert [t["caption"] for t in packet.thumbnails] == ["CD-washed_1: CD gen/LDLB, g-factor, absorbance"]
    (child,) = packet.children
    assert child["dataset"]["dataset_name"] == "CD-washed_1 CD pair"
    assert Path(child["files_to_upload"][0]).name == "CD-washed_1_cd_pair.csv"


@requires_cd
def test_file_time_replaces_the_api_default_timestamp(client_for):
    record = {k: None for k in ("dataset_name", "public", "owner_orcid", "project_id",
                                "measurement", "session_name", "instrument_name", "instrument_id",
                                "instrument_mfid", "data_type", "timestamp", "data_format", "size",
                                "unique_id", "ingestion_class", "ingestion_githash")}
    record.update(dataset_name="CD_1_CD_on_TEST", timestamp="2026-12-09T18:58:00Z",
                  scientific_metadata={"pair_label": "CD_1"})
    client_for(PAIR_DIR, ["front-1.jws", "back-1.jws"], record)
    packet = parse_cd(PAIR_DIR, "back-1.jws")
    assert packet.dataset_fields["timestamp"] == "2026-09-11T21:38:08-07:00"
    assert packet.dataset_fields["dataset_name"] == "CD_1_CD_on_TEST"


@requires_cd
def test_single_side(client_for):
    files = client_for(PAIR_DIR, ["front-2.jws"])
    packet = parse_cd(PAIR_DIR, "front-2.jws")
    assert files.downloads == []
    md = packet.scientific_metadata
    assert md["pair"] == {"complete": False, "source_files": ["front-2.jws"]}
    assert "back" not in md
    assert packet.children == []
    assert [t["caption"] for t in packet.thumbnails] == ["front-2: CD, HT, absorbance"]
    assert [Path(p).name for p in packet.extra_files] == ["front-2.txt"]


@requires_cd
def test_washed_pair(client_for):
    folder = CD_DATA / "AC-pre1" / "CD-washed"
    client_for(folder, ["front-1.jws", "back-1.jws"])
    packet = parse_cd(folder, "front-1.jws")
    assert packet.scientific_metadata["pair"]["complete"] is True
    assert len(packet.children) == 1
