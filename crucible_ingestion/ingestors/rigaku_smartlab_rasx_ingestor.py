"""Rigaku SmartLab Studio II .rasx files (Inorganic XRD).

A .rasx is a ZIP archive. Each ``DataN/`` folder holds a
``MesurementConditions*.xml`` (sic) and either a ``Profile*.txt`` of
``angle counts attenuation-factor`` rows (a 1D scan) or an ``Image*.bin``
detector frame (a 2D image recorded alongside a scan). ``root.xml`` holds
content hashes and a signature and is ignored.

Profile files are handled like the B30 XRD-120 .ras files: curated metadata in
the same shape as :mod:`rigaku_smartlab120_ingestor`, a thumbnail per scan, and
a child dataset per scan holding a 2theta (deg) vs intensity (cps) text file.

Image files carry no profile. Their metadata goes under ``detector_image`` only
and they get a log-scale thumbnail of the frame, so an image .rasx can be
ingested into the same dataset as its profile .rasx, in either order, without
overwriting the profile's metadata. Images get no child dataset.
"""
from __future__ import annotations

import logging
import re
import zipfile
from datetime import datetime
from io import BytesIO
from pathlib import Path
from typing import Any, ClassVar
import xml.etree.ElementTree as ET

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
from matplotlib.colors import LogNorm  # noqa: E402
from PIL import Image  # noqa: E402

from .crucible_ingestor import CrucibleDatasetIngestor  # noqa: E402
from .rigaku_smartlab120_ingestor import (  # noqa: E402
    INSTRUMENT_TZ,
    RasFormatError,
    RasScan,
    RigakuSmartLab120Ingestor,
    _float,
    _parse_rows,
    plot_scan,
)

logger = logging.getLogger(__name__)

INORGANIC_XRD_INSTRUMENT_NAME = "Inorganic XRD"
IMAGE_KEY = "detector_image"
MAX_SCANS = 50

_CONDITIONS_RE = re.compile(r"^(Data\d+)/MesurementConditions(\d+)\.xml$")
_PROFILE_RE = re.compile(r"^(Data\d+)/Profile(\d+)\.txt$")
_IMAGE_RE = re.compile(r"^(Data\d+)/Image(\d+)\.bin$")

# ScanInformation element -> the .ras header key RasScan reads.
_SCAN_INFO_TO_RAS = {
    "AxisName": "MEAS_SCAN_AXIS_X",
    "Mode": "MEAS_SCAN_MODE",
    "Start": "MEAS_SCAN_START",
    "Stop": "MEAS_SCAN_STOP",
    "Step": "MEAS_SCAN_STEP",
    "Speed": "MEAS_SCAN_SPEED",
    "SpeedUnit": "MEAS_SCAN_SPEED_UNIT",
    "IntensityUnit": "MEAS_SCAN_UNIT_Y",
}

_IMAGE_DTYPES = {
    "unsigned long int": "<u4",
    "unsigned int": "<u4",
    "long int": "<i4",
    "int": "<i4",
    "unsigned short int": "<u2",
    "short int": "<i2",
    "float": "<f4",
}


def _text(element: ET.Element | None, path: str) -> str | None:
    if element is None:
        return None
    found = element.find(path)
    if found is None or found.text is None:
        return None
    return found.text.strip() or None


def parse_rasx_time(raw: str | None) -> datetime | None:
    """ISO times as written in a .rasx (UTC, ``Z``), in the instrument's time zone.

    Placeholders such as ``0001-01-01T00:00:00`` (an image's EndTime) give None.
    """
    raw = (raw or "").strip()
    if not raw or raw.startswith("0001-01-01"):
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(INSTRUMENT_TZ)


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


class RasxConditions:
    """One ``MesurementConditions*.xml``."""

    def __init__(self, xml: bytes):
        try:
            self.root = ET.fromstring(xml)
        except ET.ParseError as err:
            raise RasFormatError(f"bad measurement conditions XML: {err}") from err
        if self.root.tag != "MeasurementConditions":
            raise RasFormatError(f"unexpected XML root {self.root.tag!r}")
        self.general = self.root.find("GeneralInformation")
        self.hw = self.root.find("HWConfigurations")
        self.scan_info = self.root.find("ScanInformation")
        self.ras_header = self._pairs(self.root.find("RASHeader"), strip_star=True)
        self.image_header = self._pairs(self.root.find("ImageInformation/DTHeader"))

    @staticmethod
    def _pairs(element: ET.Element | None, strip_star: bool = False) -> dict[str, str]:
        pairs: dict[str, str] = {}
        if element is None:
            return pairs
        for pair in element.iter("Pair"):
            strings = pair.findall("string")
            if len(strings) < 2 or not strings[0].text:
                continue
            key = strings[0].text.strip()
            if strip_star:
                key = key.lstrip("*")
            pairs[key] = (strings[1].text or "").strip()
        return pairs

    def scan(self, key: str) -> str | None:
        return _text(self.scan_info, key)

    @property
    def start_time(self) -> datetime | None:
        return parse_rasx_time(self.scan("StartTime"))

    @property
    def end_time(self) -> datetime | None:
        return parse_rasx_time(self.scan("EndTime"))

    def ras_style_header(self) -> dict[str, str]:
        """The RAS header pairs, with the scan settings from ScanInformation added."""
        header = dict(self.ras_header)
        for element, key in _SCAN_INFO_TO_RAS.items():
            value = self.scan(element)
            if value is not None:
                header[key] = value
        return header

    def axis_positions(self) -> dict[str, Any]:
        """Fixed goniometer and stage axes (deg or mm) with a numeric position, by name.

        The Axes list also holds tube and chiller counters (hours, flows); those are
        left out. The first entry of a repeated name wins.
        """
        positions: dict[str, Any] = {}
        for axis in self.root.iterfind("Axes/Axis"):
            name, unit = axis.get("Name"), axis.get("Unit")
            if not name or unit not in ("deg", "mm") or name in positions or axis.get("State") == "Scan":
                continue
            value = _float(axis.get("Position"))
            if value is not None:
                positions[name] = value
        return positions

    def summary(self, source_file: str) -> dict[str, Any]:
        """Dataset-level metadata, in the same shape as the .ras extract_header()."""
        h = self.ras_header
        xg = self.hw.find("XrayGenerator") if self.hw is not None else None
        optics = self.hw.find("Optics") if self.hw is not None else None
        data = {
            "source_file": source_file,
            "sample_name": _text(self.general, "SampleName"),
            "comment": _text(self.general, "Comment"),
            "memo": _text(self.general, "Memo"),
            "operator": _text(self.general, "Operator"),
            "system_name": _text(self.general, "SystemName"),
            "goniometer": h.get("HW_GONIOMETER_NAME") or None,
            "date_acquired": _iso(self.start_time),
            "xray_target": _text(xg, "TargetName"),
            "xray_focus": _text(xg, "FocusSize"),
            "xray_wave_type": _text(xg, "WaveType"),
            "wavelength_ka1_A": _float(_text(xg, "WavelengthKalpha1")),
            "wavelength_ka2_A": _float(_text(xg, "WavelengthKalpha2")),
            "wavelength_kb_A": _float(_text(xg, "WavelengthKbeta")),
            "tube_voltage_kV": _float(_text(xg, "Voltage")),
            "tube_current_mA": _float(_text(xg, "Current")),
            "optics": _text(optics, "Name"),
            "optics_attribute": _text(optics, "Attribute"),
            "detector": h.get("HW_COUNTER_SELECT_NAME") or None,
            "sample_holder": h.get("HW_SAMPLE_HOLDER_NAME") or None,
            "attachment": h.get("HW_ATTACHMENT_NAME") or None,
            "scan_mode_internal": h.get("MEAS_SCAN_MODE_INTERNAL") or None,
        }
        return {k: v for k, v in data.items() if v not in (None, "", [])}


class RasxScan(RasScan):
    """A .rasx profile; times come from ScanInformation instead of the RAS header."""

    def __init__(self, index: int, conditions: RasxConditions, angle, counts, attenuation):
        self.conditions = conditions
        super().__init__(index=index, header=conditions.ras_style_header(),
                         angle=angle, counts=counts, attenuation=attenuation)

    def axis_positions(self) -> dict[str, Any]:
        return self.conditions.axis_positions()

    def to_dict(self) -> dict[str, Any]:
        data = super().to_dict()
        data.pop("title", None)
        for key, value in (("start_time", self.conditions.start_time),
                           ("end_time", self.conditions.end_time)):
            if value is not None:
                data[key] = value.isoformat()
        return data


class RasxImage:
    """A 2D detector frame: ``Image*.bin`` plus its ImageInformation header."""

    def __init__(self, conditions: RasxConditions, data: bytes):
        self.conditions = conditions
        h = conditions.image_header
        if h.get("COMPRESSION", "None") not in ("None", ""):
            raise RasFormatError(f"compressed detector image ({h['COMPRESSION']}) not supported")
        try:
            self.width, self.height = int(h["SIZE1"]), int(h["SIZE2"])
        except (KeyError, ValueError) as err:
            raise RasFormatError("detector image without SIZE1/SIZE2") from err
        self.data_type = h.get("Data_type") or "unsigned long int"
        dtype = np.dtype(_IMAGE_DTYPES.get(self.data_type, "<u4"))
        if h.get("BYTE_ORDER", "little_endian") == "big_endian":
            dtype = dtype.newbyteorder(">")
        expected = self.width * self.height * dtype.itemsize
        if len(data) != expected:
            raise RasFormatError(
                f"detector image is {len(data)} bytes, expected {expected} "
                f"({self.width} x {self.height} x {dtype.itemsize})")
        self.dtype = dtype
        self.pixels = np.frombuffer(data, dtype=dtype).reshape(self.height, self.width)

    def to_dict(self, source_file: str) -> dict[str, Any]:
        h, c = self.conditions.image_header, self.conditions
        data = {
            "source_file": source_file,
            "width": self.width,
            "height": self.height,
            "pixel_type": self.dtype.name,
            "data_mode": h.get("PXD_DETECTOR_ACQUISITION_DATAMODE") or None,
            "detector": h.get("PXD_DETECTOR_DESCRIPTION") or c.ras_header.get("HW_COUNTER_SELECT_NAME") or None,
            "scan_mode_internal": h.get("PXD_GONIO_SCAN_MODE") or None,
            "scan_axis": c.scan("AxisName"),
            "start_deg": _float(c.scan("Start")),
            "stop_deg": _float(c.scan("Stop")),
            "step_deg": _float(c.scan("Step")),
            "speed": _float(c.scan("Speed")),
            "speed_unit": c.scan("SpeedUnit"),
            "exposure_time_s": _float(h.get("PXD_DETECTOR_ACQUISITION_EXPTIME")),
            "start_time": _iso(c.start_time),
            "max_count": float(self.pixels.max()) if self.pixels.size else None,
            "total_counts": float(self.pixels.sum(dtype=np.float64)),
        }
        return {k: v for k, v in data.items() if v not in (None, "")}


class RasxFile:
    """Everything in one .rasx archive."""

    def __init__(self, path: str | Path):
        try:
            archive = zipfile.ZipFile(path)
        except (zipfile.BadZipFile, OSError) as err:
            raise RasFormatError(f"not a ZIP archive: {err}") from err
        with archive:
            names = archive.namelist()
            conditions: dict[tuple[str, str], RasxConditions] = {}
            for name in names:
                match = _CONDITIONS_RE.match(name)
                if match:
                    conditions[match.groups()] = RasxConditions(archive.read(name))
            if not conditions:
                raise RasFormatError("no DataN/MesurementConditions*.xml")

            def conditions_for(folder: str, number: str) -> RasxConditions:
                found = conditions.get((folder, number)) or conditions.get((folder, "0"))
                if found is None:
                    raise RasFormatError(f"no measurement conditions for {folder}")
                return found

            self.scans: list[RasxScan] = []
            self.images: list[RasxImage] = []
            for name in sorted(names):
                if match := _PROFILE_RE.match(name):
                    if len(self.scans) >= MAX_SCANS:
                        continue
                    text = archive.read(name).decode("utf-8-sig", errors="replace")
                    index = len(self.scans)
                    angle, counts, atten = _parse_rows(text.splitlines(), index)
                    self.scans.append(RasxScan(index, conditions_for(*match.groups()),
                                               angle, counts, atten))
                elif match := _IMAGE_RE.match(name):
                    self.images.append(RasxImage(conditions_for(*match.groups()), archive.read(name)))
        if not self.scans and not self.images:
            raise RasFormatError("no Profile*.txt or Image*.bin in archive")
        self.conditions = (self.scans[0].conditions if self.scans
                           else self.images[0].conditions)

    @property
    def is_image(self) -> bool:
        return not self.scans


def plot_image(image: RasxImage, caption: str) -> Image.Image:
    pixels = image.pixels.astype(np.float64)
    positive = pixels[pixels > 0]
    fig, ax = plt.subplots(figsize=(8, max(2.0, 8 * image.height / image.width + 1)))
    try:
        if positive.size:
            norm = LogNorm(vmin=max(positive.min(), 1.0), vmax=max(positive.max(), 2.0))
            shown = np.where(pixels > 0, pixels, np.nan)
        else:
            norm, shown = None, pixels
        cmap = plt.get_cmap("viridis").with_extremes(bad="black")
        # In the TDI scans these frames come from, the columns span the scan's
        # Start..Stop linearly (checked against the paired profiles' peaks).
        c = image.conditions
        start, stop = _float(c.scan("Start")), _float(c.scan("Stop"))
        two_theta = (c.scan("AxisName") or "").startswith("TwoTheta") and start is not None \
            and stop is not None and stop != start
        extent = (start, stop, image.height, 0) if two_theta else None
        im = ax.imshow(shown, cmap=cmap, norm=norm, aspect="auto", interpolation="nearest",
                       extent=extent)
        fig.colorbar(im, ax=ax, label="Counts (log)")
        ax.set_xlabel("2θ (°)" if two_theta else "Pixel")
        ax.set_ylabel("Pixel")
        ax.set_title(caption)
        buf = BytesIO()
        fig.savefig(buf, format="png", dpi=150, bbox_inches="tight")
        buf.seek(0)
        return Image.open(buf)
    finally:
        plt.close(fig)


class RigakuSmartLabRasxIngestor(RigakuSmartLab120Ingestor):
    description: ClassVar[str | None] = (
        "Rigaku SmartLab Studio II .rasx (Inorganic XRD): profiles get a 2theta/cps text "
        "child dataset per scan; 2D detector images add a detector_image entry"
    )
    file_extensions: ClassVar[tuple[str, ...]] = (".rasx",)

    def _rasx(self) -> RasxFile:
        rasx = getattr(self, "rasx_file", None)
        if rasx is None:
            rasx = RasxFile(self.file_to_upload)
            self.rasx_file = rasx
        return rasx

    def _scans(self) -> list[RasxScan]:
        return self._rasx().scans

    def is_file_supported(self) -> bool:
        if not self.match_name.lower().endswith(".rasx"):
            return False
        try:
            self.rasx_file = RasxFile(self.file_to_upload)
        except (RasFormatError, ValueError, OSError, KeyError) as err:
            logger.info(f"{self.match_name} is not a valid Rigaku .rasx file: {err}")
            return False
        return True

    def parse_instrument(self) -> None:
        if not (self.instrument_mfid or self.instrument_id or self.instrument_name):
            self.instrument_name = INORGANIC_XRD_INSTRUMENT_NAME
        CrucibleDatasetIngestor.parse_instrument(self)

    def parse_file_timestamp(self) -> None:
        if self.timestamp:
            return
        start = self._rasx().conditions.start_time
        if start is not None:
            self.timestamp = start.isoformat()
        else:
            CrucibleDatasetIngestor.parse_file_timestamp(self)

    def owned_metadata_paths(self) -> list[tuple[str, ...]]:
        # A re-ingested file replaces what its previous ingestion wrote; an image only
        # ever owns its own key, so the profile's metadata is never touched by it.
        if self._rasx().is_image:
            return [(IMAGE_KEY,)]
        return [("scans",)]

    def get_scientific_metadata(self) -> None:
        CrucibleDatasetIngestor.get_scientific_metadata(self)
        rasx = self._rasx()
        source = Path(self.match_name).name
        if rasx.is_image:
            image = rasx.images[0]
            self.scientific_metadata[IMAGE_KEY] = image.to_dict(source)
            return
        summary = rasx.conditions.summary(source)
        summary["total_scans"] = len(rasx.scans)
        summary["scan_axes"] = sorted({s.axis for s in rasx.scans if s.axis})
        self.scientific_metadata.update(summary)
        self.scientific_metadata["scans"] = [s.to_dict() for s in rasx.scans]

    def _image_caption(self) -> str:
        return f"{self._stem}: detector image"

    def get_thumbnails(self) -> None:
        rasx = self._rasx()
        if not rasx.is_image:
            super().get_thumbnails()
            for thumb in self.thumbnails:
                thumb["replace"] = True
            return
        self.thumbnails = []
        caption = self._image_caption()
        try:
            self.add_thumbnail(plot_image(rasx.images[0], caption), caption,
                               size=(800, 400), replace=True)
        except Exception as err:
            logger.error(f"Failed to generate detector image thumbnail for {caption!r}: {err}")

    def parse_children(self) -> None:
        if self._rasx().is_image:
            self.children = []
            return
        super().parse_children()


__all__ = [
    "RasxFile",
    "RigakuSmartLabRasxIngestor",
    "parse_rasx_time",
    "plot_image",
    "plot_scan",
]
