"""RigakuSmartLabRasxIngestor (Inorganic XRD, Rigaku SmartLab Studio II .rasx), fully offline.

Synthetic .rasx archives are built in tmp_path. The real-instrument test skips unless
gs://crucible-ingestion-test-data/Inorganic_XRD is synced into tests/data/Inorganic_XRD.

    uv run pytest tests/test_rigaku_smartlab_rasx_ingestor.py
"""
from __future__ import annotations

import zipfile
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from crucible_ingestion.client import set_client
from crucible_ingestion.data_ingestion import parse
from crucible_ingestion.ingestors.crucible_ingestor import cleanup_tmp_files
from crucible_ingestion.ingestors.registry import find_supported_ingestor
from crucible_ingestion.ingestors.rigaku_smartlab_rasx_ingestor import (
    IMAGE_KEY,
    RasxFile,
    RigakuSmartLabRasxIngestor,
    parse_rasx_time,
)
from crucible_ingestion.ingestors.rigaku_smartlab120_ingestor import RasFormatError

REAL_DATA = Path(__file__).parent / "data" / "Inorganic_XRD"
requires_real = pytest.mark.skipif(not REAL_DATA.is_dir(), reason="Inorganic_XRD fixtures not synced")

TEST_DSID = "0tj5ftr59szcd0000g7f5yd9xr"
SAMPLE_ID = "0tsamp1e00000000000000000a"
WIDTH, HEIGHT = 40, 8


class FakeDatasets:
    def __init__(self, existing=None):
        self.existing = existing

    def get(self, dsid, include_metadata=True):
        return self.existing

    def list_files(self, dsid):
        return []


class FakeSamples:
    def list(self, dataset_mfid=None, **kwargs):
        return [{"unique_id": SAMPLE_ID}]


@pytest.fixture
def offline_client():
    set_client(SimpleNamespace(datasets=FakeDatasets(), samples=FakeSamples()))
    yield
    set_client(None)
    cleanup_tmp_files()


def existing_record(scientific_metadata):
    record = {k: None for k in ("dataset_name", "public", "owner_orcid", "project_id",
                                "measurement", "session_name", "instrument_name", "instrument_id",
                                "instrument_mfid", "data_type", "timestamp", "data_format", "size",
                                "unique_id", "ingestion_class", "ingestion_githash")}
    record.update(dataset_name="ALDBot_4_1", scientific_metadata=scientific_metadata)
    return record


def conditions_xml(end="2026-12-04T23:31:53Z", image_pairs=None, start=5.0, stop=80.0):
    image = ""
    if image_pairs is not None:
        pairs = "".join(f"<Pair><string>{k}</string><string>{v}</string></Pair>"
                        for k, v in image_pairs.items())
        image = f"<ImageInformation><DTHeader>{pairs}</DTHeader></ImageInformation>"
    return f"""<?xml version="1.0" encoding="utf-8"?>
<MeasurementConditions>
  <GeneralInformation><Operator>Administrator</Operator><Comment /><SampleName />
    <Memo /><SystemName>SmartLabXE</SystemName></GeneralInformation>
  <HWConfigurations>
    <XrayGenerator><FocusSize>0.4mm x 8mm</FocusSize><TargetName>Cu</TargetName>
      <WaveType>Ka</WaveType><Current>200</Current><Voltage>45</Voltage>
      <WavelengthKalpha1>1.540593</WavelengthKalpha1></XrayGenerator>
    <Optics><Name>PB</Name><Attribute>PB</Attribute></Optics>
  </HWConfigurations>
  <Axes>
    <Axis Name="Omega" Unit="deg" Position="0.5000" State="Fixed" />
    <Axis Name="TwoThetaTheta" Unit="deg" Position="0.0000" State="Scan" />
    <Axis Name="Z" Unit="mm" Position="-1.43" State="Fixed" />
    <Axis Name="Target_TargetTime" Unit="h" Position="2827.8" State="Fixed" />
  </Axes>
  <ScanInformation><AxisName>TwoThetaTheta</AxisName><Mode>CONTINUOUS</Mode>
    <Start>{start}</Start><Stop>{stop}</Stop><Step>0.0100</Step><Speed>10.0000</Speed>
    <SpeedUnit>deg/min</SpeedUnit><IntensityUnit>counts</IntensityUnit>
    <StartTime>2026-12-04T23:23:15Z</StartTime><EndTime>{end}</EndTime></ScanInformation>
  {image}
  <RASHeader>
    <Pair><string>*HW_COUNTER_SELECT_NAME</string><string>HyPix3000(H)</string></Pair>
    <Pair><string>*HW_GONIOMETER_NAME</string><string>StandardEnc</string></Pair>
    <Pair><string>*HW_SAMPLE_HOLDER_NAME</string><string>Z</string></Pair>
    <Pair><string>*MEAS_SCAN_MODE_INTERNAL</string><string>TDI_2D</string></Pair>
  </RASHeader>
</MeasurementConditions>""".encode("utf-8-sig")


def write_profile(tmp_path, name="ALDBot_4_1.rasx", rows=None):
    rows = rows or [(5.0 + 0.01 * i, 60.0 * (1 + i), 1) for i in range(5)]
    text = "﻿" + "".join(f"{a:.4f}\t{c}\t{f}\r\n" for a, c, f in rows)
    path = tmp_path / name
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("Data0/Profile0.txt", text.encode("utf-8"))
        z.writestr("Data0/MesurementConditions0.xml", conditions_xml())
        z.writestr("root.xml", "<Root />")
    return str(path)


def image_pairs(**overrides):
    pairs = {"SIZE1": WIDTH, "SIZE2": HEIGHT, "BYTE_ORDER": "little_endian",
             "COMPRESSION": "None", "Data_type": "unsigned long int",
             "PXD_DETECTOR_ACQUISITION_DATAMODE": "Differential 16bit",
             "PXD_DETECTOR_DESCRIPTION": "HyPix3000(H)",
             "PXD_DETECTOR_ACQUISITION_EXPTIME": "114.59155", "PXD_GONIO_SCAN_MODE": "TDI_2D"}
    pairs.update(overrides)
    return pairs


def write_image(tmp_path, name="ALDBot_4_image_001_1.rasx", pixels=None, pairs=None):
    if pixels is None:
        pixels = np.zeros((HEIGHT, WIDTH), dtype="<u4")
        pixels[4, 30] = 3224
        pixels[:, :5] = 7
    path = tmp_path / name
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("Data0/MesurementConditions0.xml",
                   conditions_xml(end="0001-01-01T00:00:00", image_pairs=pairs or image_pairs()))
        z.writestr("Data0/Image0.bin", pixels.astype("<u4").tobytes())
        z.writestr("root.xml", "<Root />")
    return str(path)


def test_times_are_utc_converted_to_instrument_zone():
    assert parse_rasx_time("2026-12-04T23:23:15Z").isoformat() == "2026-12-04T15:23:15-08:00"
    assert parse_rasx_time("0001-01-01T00:00:00") is None
    assert parse_rasx_time("") is None


def test_profile_counts_become_cps(tmp_path):
    scan = RasxFile(write_profile(tmp_path, rows=[(5.0, 60, 1), (5.01, 120, 2)])).scans[0]
    assert scan.counting_time_s == pytest.approx(0.06)
    assert scan.intensity_unit == "cps"
    assert scan.intensity.tolist() == pytest.approx([1000.0, 4000.0])


def test_image_pixels_are_uint32_little_endian(tmp_path):
    rasx = RasxFile(write_image(tmp_path))
    assert rasx.is_image and not rasx.scans
    image = rasx.images[0]
    assert image.pixels.shape == (HEIGHT, WIDTH)
    assert image.pixels.dtype == np.dtype("<u4")
    assert image.pixels[4, 30] == 3224


def test_image_with_wrong_size_is_rejected(tmp_path):
    with pytest.raises(RasFormatError, match="expected"):
        RasxFile(write_image(tmp_path, pairs=image_pairs(SIZE1=WIDTH + 1)))


@pytest.mark.parametrize("name,content", [
    ("scan.ras", b"*RAS_DATA_START\n"),
    ("scan.txt", b"Angle\tIntensity, cps\n5\t1\n"),
    ("scan.rasx", b"not a zip"),
])
def test_does_not_claim_other_files(tmp_path, name, content):
    path = tmp_path / name
    path.write_bytes(content)
    assert not RigakuSmartLabRasxIngestor(file_to_upload=str(path)).is_file_supported()


def test_zip_without_measurement_conditions_is_not_claimed(tmp_path):
    path = tmp_path / "other.rasx"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("hello.txt", "hi")
    assert not RigakuSmartLabRasxIngestor(file_to_upload=str(path)).is_file_supported()


def test_registry_detects_both_kinds(tmp_path):
    for path in (write_profile(tmp_path), write_image(tmp_path)):
        ingestor, name = find_supported_ingestor(path, TEST_DSID)
        assert name == "RigakuSmartLabRasxIngestor"


def test_profile_parse(tmp_path, offline_client):
    packet = parse(write_profile(tmp_path), TEST_DSID, "RigakuSmartLabRasxIngestor",
                   cleanup=False, file_name="ALDBot_4_1.rasx")
    md = packet.scientific_metadata
    assert md["source_file"] == "ALDBot_4_1.rasx"
    assert md["operator"] == "Administrator"
    assert md["xray_target"] == "Cu"
    assert md["tube_voltage_kV"] == 45.0
    assert md["optics"] == "PB"
    assert md["detector"] == "HyPix3000(H)"
    assert md["sample_holder"] == "Z"
    assert md["date_acquired"] == "2026-12-04T15:23:15-08:00"
    assert md["scan_axes"] == ["TwoThetaTheta"]
    assert IMAGE_KEY not in md
    scan = md["scans"][0]
    assert scan["scan_mode"] == "CONTINUOUS"
    assert scan["counting_time_s"] == pytest.approx(0.06)
    assert scan["intensity_unit"] == "cps"
    assert scan["start_time"] == "2026-12-04T15:23:15-08:00"
    assert scan["end_time"] == "2026-12-04T15:31:53-08:00"
    assert scan["axis_positions"] == {"Omega": 0.5, "Z": -1.43}

    fields = packet.dataset_fields
    assert fields["measurement"] == "XRD"
    assert fields["data_type"] == "XRD Pattern"
    assert fields["data_format"] == "rasx"
    assert fields["instrument_name"] == "Inorganic XRD"
    assert fields["timestamp"] == "2026-12-04T15:23:15-08:00"

    assert [t["caption"] for t in packet.thumbnails] == ["ALDBot_4_1 (TwoThetaTheta)"]
    assert all(t.get("replace") for t in packet.thumbnails)

    (child,) = packet.children
    assert child["dataset"]["dataset_name"] == "ALDBot_4_1 2theta-cps"
    assert child["scientific_metadata"]["parent_dataset_mfid"] == TEST_DSID
    assert child["scientific_metadata"]["columns"] == ["2theta_deg", "intensity_cps"]
    assert child["sample_links"] == [SAMPLE_ID]
    txt = Path(child["files_to_upload"][0]).read_text().splitlines()
    assert txt[0] == "2theta_deg\tintensity_cps"
    assert txt[1] == "5.0000\t1000"


def test_image_parse(tmp_path, offline_client):
    packet = parse(write_image(tmp_path), TEST_DSID, "RigakuSmartLabRasxIngestor",
                   cleanup=False, file_name="ALDBot_4_image_001_1.rasx")
    md = packet.scientific_metadata
    assert set(md) == {IMAGE_KEY}
    image = md[IMAGE_KEY]
    assert image["source_file"] == "ALDBot_4_image_001_1.rasx"
    assert (image["width"], image["height"]) == (WIDTH, HEIGHT)
    assert image["pixel_type"] == "uint32"
    assert image["data_mode"] == "Differential 16bit"
    assert image["scan_axis"] == "TwoThetaTheta"
    assert image["start_time"] == "2026-12-04T15:23:15-08:00"
    assert image["max_count"] == 3224
    assert "end_time" not in image
    assert packet.children == []
    assert [t["caption"] for t in packet.thumbnails] == ["ALDBot_4_image_001_1: detector image"]
    assert packet.thumbnails[0]["replace"] is True


def test_image_after_profile_keeps_profile_metadata(tmp_path, offline_client):
    profile = parse(write_profile(tmp_path), TEST_DSID, "RigakuSmartLabRasxIngestor",
                    file_name="ALDBot_4_1.rasx").scientific_metadata
    stored = {"uploader": "inorganic_xrd", "image_file": "ALDBot_4_image_001_1.rasx", **profile}
    set_client(SimpleNamespace(datasets=FakeDatasets(existing_record(stored)), samples=FakeSamples()))
    md = parse(write_image(tmp_path), TEST_DSID, "RigakuSmartLabRasxIngestor",
               file_name="ALDBot_4_image_001_1.rasx").scientific_metadata
    assert md[IMAGE_KEY]["source_file"] == "ALDBot_4_image_001_1.rasx"
    assert md["source_file"] == "ALDBot_4_1.rasx"
    assert md["scans"] == profile["scans"]
    assert md["uploader"] == "inorganic_xrd"


def test_profile_after_image_keeps_image_metadata(tmp_path, offline_client):
    image = parse(write_image(tmp_path), TEST_DSID, "RigakuSmartLabRasxIngestor",
                  file_name="ALDBot_4_image_001_1.rasx").scientific_metadata
    stored = {"uploader": "inorganic_xrd", **image}
    set_client(SimpleNamespace(datasets=FakeDatasets(existing_record(stored)), samples=FakeSamples()))
    packet = parse(write_profile(tmp_path), TEST_DSID, "RigakuSmartLabRasxIngestor",
                   file_name="ALDBot_4_1.rasx")
    md = packet.scientific_metadata
    assert md[IMAGE_KEY] == image[IMAGE_KEY]
    assert md["source_file"] == "ALDBot_4_1.rasx"
    assert md["scans"][0]["num_points"] == 5
    assert packet.dataset_fields["dataset_name"] == "ALDBot_4_1"


def test_reingested_image_replaces_its_own_entry(tmp_path, offline_client):
    stale = {IMAGE_KEY: {"source_file": "old.rasx", "max_count": 1, "stale_key": True}}
    set_client(SimpleNamespace(datasets=FakeDatasets(existing_record(stale)), samples=FakeSamples()))
    md = parse(write_image(tmp_path), TEST_DSID, "RigakuSmartLabRasxIngestor",
               file_name="ALDBot_4_image_001_1.rasx").scientific_metadata
    assert md[IMAGE_KEY]["source_file"] == "ALDBot_4_image_001_1.rasx"
    assert md[IMAGE_KEY]["max_count"] == 3224
    assert "stale_key" not in md[IMAGE_KEY]


@requires_real
def test_all_real_files_parse(offline_client):
    files = sorted(REAL_DATA.glob("*.rasx"))
    assert files
    for path in files:
        packet = parse(str(path), TEST_DSID, "RigakuSmartLabRasxIngestor", file_name=path.name)
        md = packet.scientific_metadata
        if "_image_" in path.name:
            assert set(md) == {IMAGE_KEY} and packet.children == []
        else:
            assert md["scans"][0]["intensity_unit"] == "cps"
            assert len(packet.children) == 1
        assert len(packet.thumbnails) == 1
