"""AFMIngestor (Asylum Research Jupiter AFM .ibw), fully offline.

The helper tests run everywhere. The file tests skip unless tests/data/example_afm.ibw
is synced from gs://crucible-ingestion-test-data.

    uv run pytest tests/test_jupiter_afm_ingestor.py
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from crucible_ingestion.client import set_client
from crucible_ingestion.data_ingestion import parse
from crucible_ingestion.ingestors.crucible_ingestor import cleanup_tmp_files
from crucible_ingestion.ingestors.jupiter_afm_ingestor import (
    _user_folder,
    channel_unit,
    compute_channel_stats,
    flatten_lines,
    igor_time,
    parse_note_time,
)

AFM_FILE = Path(__file__).parent / "data" / "example_afm.ibw"
requires_afm = pytest.mark.skipif(not AFM_FILE.exists(), reason="example_afm.ibw not synced")
TEST_DSID = "0tj5ftr59szcd0000g7f5yd9xr"
NAMES = ["HeightRetrace", "AmplitudeRetrace", "PhaseRetrace", "ZSensorRetrace"]


def test_channel_name_i_is_data_plane_i():
    data = np.stack([np.full((4, 4), v, dtype=np.float32) for v in (1.0, 2.0, 90.0, 4.0)], axis=2)
    stats = compute_channel_stats(data, NAMES)
    assert [stats[n]["max"] for n in NAMES] == [1.0, 2.0, 90.0, 4.0]
    assert all("error" not in s for s in stats.values())


def test_missing_plane_is_reported_not_shifted():
    data = np.zeros((4, 4, 2), dtype=np.float32)
    stats = compute_channel_stats(data, NAMES[:3])
    assert "error" in stats["PhaseRetrace"] and "max" in stats["AmplitudeRetrace"]


def test_single_channel_wave():
    stats = compute_channel_stats(np.ones((3, 3)), ["HeightRetrace"])
    assert stats["HeightRetrace"]["range"] == 0.0


def test_flatten_lines_removes_a_tilt_per_line():
    x = np.arange(8.0)[:, None]
    tilted = 3.0 * x + np.arange(5.0)[None, :] * 10 + 1.0  # (nx=8, ny=5), slope along x
    assert np.allclose(flatten_lines(tilted), 0.0)


def test_note_time_is_instrument_local():
    assert parse_note_time({"Date": "2026-11-25", "Time": "2:47:47 PM"}).isoformat() \
        == "2026-11-25T14:47:47-08:00"
    assert parse_note_time({"Date": "2025-07-22", "Time": "2:05:15 PM"}).isoformat() \
        == "2025-07-22T14:05:15-07:00"
    assert parse_note_time({}) is None
    # Igor timestamps count seconds from 1904-01-01 in local wall time
    seconds = int((datetime(2026, 11, 25, 14, 47, 47) - datetime(1904, 1, 1)).total_seconds())
    assert igor_time(seconds).isoformat() == "2026-11-25T14:47:47-08:00"


def test_helpers():
    assert _user_folder("D/yw.choi/261125/") == "yw.choi"
    assert _user_folder("") is None
    assert channel_unit("PhaseRetrace") == "deg"
    assert channel_unit("HeightRetrace") == "m"


@pytest.fixture
def client_with(request):
    def make(record=None):
        datasets = SimpleNamespace(get=lambda *a, **k: record, list_files=lambda *a: [])
        set_client(SimpleNamespace(datasets=datasets))
    yield make
    set_client(None)
    cleanup_tmp_files()


@requires_afm
def test_real_file(client_with):
    client_with()
    packet = parse(str(AFM_FILE), TEST_DSID, "AFMIngestor", file_name="example_afm.ibw")
    md = packet.scientific_metadata
    assert md["channel_names"] == NAMES
    assert md["channel_units"]["PhaseRetrace"] == "deg"
    # phase is in degrees, so its stats must not look like a height in metres
    assert md["channel_stats"]["PhaseRetrace"]["min"] > 100
    assert md["channel_stats"]["HeightRetrace"]["max"] < 1e-6
    assert md["height_z_range_nm"] == pytest.approx(
        md["channel_stats"]["HeightRetrace"]["range"] * 1e9)
    assert md["x_offset_m"] == 0.0 and md["x_offset_um"] == pytest.approx(8.4334)
    assert "tip_serial" not in md  # empty TipSerialNumber, not MicroscopeID
    assert md["microscope_id"] == "6"
    assert md["acquired_time"] == "2025-07-22T14:05:15-07:00"
    assert md["user_folder"] == "monisaraswat"

    fields = packet.dataset_fields
    assert fields["timestamp"] == "2025-07-22T14:05:15-07:00"
    assert (fields["measurement"], fields["data_type"], fields["data_format"]) == ("AFM", "AFM Image", "ibw")
    assert fields["instrument_name"] == "jupiterafm"
    assert fields["dataset_name"] == "example_afm"

    assert [t["caption"] for t in packet.thumbnails] == ["example_afm: Height (leveled), Amplitude, Phase"]
    assert packet.thumbnails[0]["replace"] is True


@requires_afm
def test_uploader_fields_win_but_timestamp_comes_from_the_file(client_with):
    record = {k: None for k in ("dataset_name", "public", "owner_orcid", "project_id",
                                "measurement", "session_name", "instrument_name", "instrument_id",
                                "instrument_mfid", "data_type", "timestamp", "data_format", "size",
                                "unique_id", "ingestion_class", "ingestion_githash")}
    record.update(dataset_name="example_afm_AFM_on_S1", measurement="AFM", data_type="AFM Image",
                  instrument_mfid="0sk7det5fhsjh000g5pqvh741c",
                  timestamp="2026-12-09T20:00:00Z",  # the API's creation-time default
                  scientific_metadata={"source_file": "example_afm.ibw", "tip_serial": "6"})
    client_with(record)
    packet = parse(str(AFM_FILE), TEST_DSID, "AFMIngestor", file_name="example_afm.ibw")
    fields = packet.dataset_fields
    assert fields["dataset_name"] == "example_afm_AFM_on_S1"
    assert fields["instrument_mfid"] == "0sk7det5fhsjh000g5pqvh741c"
    assert fields["instrument_name"] in (None, "")
    assert fields["timestamp"] == "2025-07-22T14:05:15-07:00"
    assert packet.scientific_metadata["source_file"] == "example_afm.ibw"
