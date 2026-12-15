"""Offline unit tests for BerkeleyEmdIngestor."""

from datetime import datetime as dt, timezone

import h5py
import numpy as np

from crucible_ingestion.ingestors.emd_ingestor import BerkeleyEmdIngestor


def _write_berkeley_emd(
    path,
    *,
    group_name="single",
    shape=(16, 16),
    group_attrs=None,
    microscope_attrs=None,
    acquisition_times=None,
):
    with h5py.File(path, "w") as f:
        data_root = f.create_group("data")
        g = data_root.create_group(group_name)
        g.attrs["emd_group_type"] = 1
        g.attrs["version_major"] = 0
        g.attrs["version_minor"] = 1
        for k, v in (group_attrs or {}).items():
            g.attrs[k] = v
        g.create_dataset("data", data=np.zeros(shape, dtype=np.uint16))
        for i, size in enumerate(shape, start=1):
            d = g.create_dataset(f"dim{i}", data=np.arange(size, dtype=np.float32))
            d.attrs["name"] = f"dim{i}"
            d.attrs["units"] = "n_m"
        if acquisition_times is not None:
            g.create_dataset("acquisition times", data=acquisition_times)

        mic = f.create_group("microscope")
        for k, v in (microscope_attrs or {}).items():
            mic.attrs[k] = v

        f.create_group("user")
        f.create_group("sample")


def test_mode_populates_measurement_data_type_and_keywords(tmp_path):
    emd_path = tmp_path / "scan.emd"
    _write_berkeley_emd(
        emd_path,
        group_name="single",
        microscope_attrs={"mode": "STEM nanoprobe diffraction SA", "high tension": 300000.0},
    )

    ig = BerkeleyEmdIngestor(file_to_upload=str(emd_path), unique_id="test-id")
    assert ig.is_file_supported()
    ig.setup_data()

    assert ig.measurement == "STEM nanoprobe diffraction SA"
    assert ig.data_type == "STEM nanoprobe diffraction SA"
    assert "STEM nanoprobe diffraction SA" in ig.keywords
    assert ig.scientific_metadata["data group"] == "single"


def test_missing_mode_falls_back_to_data_group_and_captures_group_attrs(tmp_path):
    emd_path = tmp_path / "focal.emd"
    _write_berkeley_emd(
        emd_path,
        group_name="focalseries",
        shape=(3, 16, 16),
        group_attrs={
            "STEMexperiments_version": "2.1",
            "number images": 3,
            "number defocus": 3,
            "number per defocus": 1,
        },
        microscope_attrs={"mode": "   ", "high tension": 300000.0},
    )

    ig = BerkeleyEmdIngestor(file_to_upload=str(emd_path), unique_id="test-id")
    ig.setup_data()

    assert ig.measurement == "focalseries"
    assert ig.data_type == "focalseries"
    assert ig.keywords == ["focalseries"]
    assert ig.scientific_metadata["data group"] == "focalseries"
    assert ig.scientific_metadata["STEMexperiments_version"] == "2.1"
    assert ig.scientific_metadata["number defocus"] == 3
    assert "emd_group_type" not in ig.scientific_metadata
    assert "version_major" not in ig.scientific_metadata
    assert "version_minor" not in ig.scientific_metadata


def test_acquisition_times_scalar_sets_timestamp(tmp_path):
    emd_path = tmp_path / "single.emd"
    acq_ts = 1775061214.703125
    _write_berkeley_emd(emd_path, acquisition_times=acq_ts)

    ig = BerkeleyEmdIngestor(file_to_upload=str(emd_path), unique_id="test-id")
    ig.setup_data()

    assert ig.timestamp == dt.fromtimestamp(acq_ts, tz=timezone.utc).isoformat()


def test_acquisition_times_array_uses_first_timestamp(tmp_path):
    emd_path = tmp_path / "series.emd"
    acq_times = np.array([1775061214.5, 1775061220.5, 1775061226.5], dtype=np.float64)
    _write_berkeley_emd(
        emd_path,
        group_name="timeseries",
        shape=(3, 16, 16),
        acquisition_times=acq_times,
    )

    ig = BerkeleyEmdIngestor(file_to_upload=str(emd_path), unique_id="test-id")
    ig.setup_data()

    assert ig.timestamp == dt.fromtimestamp(float(acq_times[0]), tz=timezone.utc).isoformat()


def test_case_insensitive_extension_and_match_name(tmp_path):
    opaque = tmp_path / "blob1234"
    _write_berkeley_emd(opaque, microscope_attrs={"mode": "TEM microprobe image SA"})

    ig = BerkeleyEmdIngestor(
        file_to_upload=str(opaque),
        file_name="Acquisition_01.EMD",
        unique_id="test-id",
    )
    assert ig.is_file_supported()
    ig.setup_data()

    assert ig.dataset_name == "Acquisition_01.EMD"
    assert ig.measurement == "TEM microprobe image SA"


def test_empty_hdf5_is_not_supported(tmp_path):
    empty_emd = tmp_path / "empty.emd"
    with h5py.File(empty_emd, "w"):
        pass

    ig = BerkeleyEmdIngestor(file_to_upload=str(empty_emd), unique_id="test-id")
    assert not ig.is_file_supported()
