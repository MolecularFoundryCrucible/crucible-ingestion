"""JASCO J-815 circular-dichroism spectra (.jws, Spectra Manager), front/back pairs.

Each physical sample is measured twice, from the front and from the back, saved as
``front-N.jws`` and ``back-N.jws`` in the same dataset. Averaging the two separates
genuine CD from linear dichroism / linear birefringence artefacts:

    cd_gen   = (CD_front + CD_back) / 2
    cd_ldlb  = (CD_front - CD_back) / 2
    abs_avg  = (abs_front + abs_back) / 2
    g_factor = cd_gen / (32980 * abs_avg), only where abs_avg > 0

Ingestion is requested once per pair, on either file. The ingestor reads the other
side from the same dataset (a read, through the dataset's download link), so one
packet carries both sides' metadata, the pair summary, one thumbnail and one child
dataset holding a CSV of all channels and derived values.

Each side's .jws also gets its jws2txt text export (``<stem>.txt``, byte-identical to
running ``jws2txt`` with its defaults) attached to the same dataset, unless the
dataset already has a file of that name.

Parsing uses jws2txt (https://github.com/jzftran/jws2txt, MIT).
"""
from __future__ import annotations

import csv
import logging
import math
import os
import re
import tempfile
from dataclasses import dataclass
from datetime import datetime
from io import BytesIO
from pathlib import Path
from typing import Any, ClassVar
from zoneinfo import ZoneInfo

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
from crucible.models import Dataset  # noqa: E402
from jws2txt import JWSFile  # noqa: E402
from jws2txt.jws2txt import convert_file, create_argument_parser  # noqa: E402
from PIL import Image  # noqa: E402

from ..client import get_client  # noqa: E402
from ..utils import build_b64_thumbnail  # noqa: E402
from .crucible_ingestor import TMP_DIR, CrucibleDatasetIngestor  # noqa: E402

logger = logging.getLogger(__name__)

JASCO_CD_INSTRUMENT_NAME = "Jasco CD Spectrometer"
INSTRUMENT_TZ = ZoneInfo("America/Los_Angeles")
JWS_TIME_FORMAT = "%Y-%m-%d %H:%M:%S"

G_FACTOR_CONSTANT = 32980.0
# The colleague's analysis and the pair thumbnail look at >= 400 nm; below that the HT
# voltage climbs steeply. The data and the CSV keep the full range.
SUMMARY_MIN_NM = 400.0
G_PLOT_SCALE = 1e4  # g-factor plotted in units of 1e-4

SIDES = ("front", "back")
_SIDE_RE = re.compile(r"^(?P<side>front|back)(?P<sep>[-_ ]?)(?P<num>\d+)$", re.IGNORECASE)

CSV_COLUMNS = ["wavelength_nm",
               "cd_front_mdeg", "ht_front_v", "abs_front",
               "cd_back_mdeg", "ht_back_v", "abs_back",
               "cd_gen_mdeg", "cd_ldlb_mdeg", "abs_avg", "g_factor"]
UNITS = {"CD": "mdeg", "HT VOLTAGE": "V", "ABSORBANCE": "abs", "WAVELENGTH": "nm"}


def _float(value: Any) -> float | None:
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def parse_jws_time(raw: str | None) -> datetime | None:
    """Spectra Manager writes instrument-local wall-clock times without an offset."""
    try:
        return datetime.strptime((raw or "").strip(), JWS_TIME_FORMAT).replace(tzinfo=INSTRUMENT_TZ)
    except ValueError:
        return None


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


def side_of(name: str) -> tuple[str, str] | None:
    """('front' | 'back', number) from a front-N / back-N file name, else None."""
    match = _SIDE_RE.match(Path(name).stem)
    if not match:
        return None
    return match.group("side").lower(), match.group("num")


def partner_name(name: str) -> str | None:
    """back-N.jws for front-N.jws and vice versa, keeping the original spelling."""
    path = Path(name)
    match = _SIDE_RE.match(path.stem)
    if not match:
        return None
    side = match.group("side")
    other = {"front": "back", "back": "front"}[side.lower()]
    other = other.upper() if side.isupper() else other.capitalize() if side[0].isupper() else other
    return f"{other}{match.group('sep')}{match.group('num')}{path.suffix}"


def _extremum(x: np.ndarray, y: np.ndarray) -> dict[str, float] | None:
    """The value of largest magnitude (and its wavelength) where y is finite."""
    ok = np.isfinite(y)
    if not ok.any():
        return None
    i = int(np.argmax(np.where(ok, np.abs(y), -np.inf)))
    return {"value": float(y[i]), "wavelength_nm": float(x[i])}


@dataclass
class CdSpectrum:
    """One .jws file."""

    source_file: str
    path: str
    jws: JWSFile

    @classmethod
    def load(cls, path: str, source_file: str) -> "CdSpectrum":
        jws = JWSFile(path)
        if "CD" not in jws.header_names:
            raise ValueError(f"no CD channel in {source_file} ({jws.header_names})")
        return cls(source_file=source_file, path=path, jws=jws)

    @property
    def data(self) -> np.ndarray:
        cached = getattr(self, "_data", None)
        if cached is None:
            cached = np.asarray(list(self.jws.iter_data_rows()), dtype=float)
            self._data = cached
        return cached

    def channel(self, name: str) -> np.ndarray | None:
        names = self.jws.header_names
        return self.data[:, names.index(name)] if name in names else None

    @property
    def wavelength(self) -> np.ndarray:
        return self.data[:, 0]

    @property
    def parameters(self) -> dict[str, Any]:
        return dict(self.jws.metadata.get("parameters") or {})

    def comparable_parameters(self) -> dict[str, Any]:
        params = self.parameters
        params.pop("start_time", None)
        params.pop("end_time", None)
        return params

    @property
    def start_time(self) -> datetime | None:
        return parse_jws_time(self.parameters.get("start_time"))

    def instrument(self) -> dict[str, Any]:
        inst = self.jws.metadata.get("instrument") or {}
        return {k: v for k, v in inst.items() if v not in (None, "", [])}

    def measurement_parameters(self) -> dict[str, Any]:
        params = self.comparable_parameters()
        spectral = params.pop("spectral", {}) or {}
        out = dict(params)
        pathlength = params.get("pathlength")
        if isinstance(pathlength, str):
            match = re.match(r"^\s*([\d.]+)\s*(um|µm|mm|cm)\s*$", pathlength)
            if match:
                factor = {"um": 1.0, "µm": 1.0, "mm": 1e3, "cm": 1e4}[match.group(2)]
                out["pathlength_um"] = float(match.group(1)) * factor
        out.update({
            "x_initial_nm": _float(spectral.get("x_initial")),
            "x_final_nm": _float(spectral.get("x_final")),
            "x_step_nm": _float(spectral.get("x_step")),
            "num_points": spectral.get("points"),
            "channels": spectral.get("channels"),
            "units": {name: UNITS[name] for name in self.jws.header_names[1:] if name in UNITS},
        })
        return {k: v for k, v in out.items() if v not in (None, "", [])}

    def side_summary(self, side: str) -> dict[str, Any]:
        meta = self.jws.metadata
        params = self.parameters
        file_info = meta.get("file_info") or {}
        cd, ht, ab = self.channel("CD"), self.channel("HT VOLTAGE"), self.channel("ABSORBANCE")
        data = {
            "source_file": self.source_file,
            "side": side,
            "sample_name": (meta.get("sample") or {}).get("name") or None,
            "sample_comment": (meta.get("sample") or {}).get("comment") or None,
            "start_time": _iso(parse_jws_time(params.get("start_time"))),
            "end_time": _iso(parse_jws_time(params.get("end_time"))),
            "file_created": _iso(parse_jws_time(file_info.get("created"))),
            "software": (meta.get("software") or {}).get("software"),
            "num_points": int(self.wavelength.size),
            "wavelength_range_nm": [float(self.wavelength.min()), float(self.wavelength.max())],
            "cd_min_mdeg": float(np.nanmin(cd)) if cd is not None else None,
            "cd_max_mdeg": float(np.nanmax(cd)) if cd is not None else None,
            "ht_max_v": float(np.nanmax(ht)) if ht is not None else None,
            "abs_max": float(np.nanmax(ab)) if ab is not None else None,
        }
        return {k: v for k, v in data.items() if v not in (None, "", [])}


@dataclass
class CdPair:
    front: CdSpectrum
    back: CdSpectrum

    def __post_init__(self) -> None:
        if not np.allclose(self.front.wavelength, self.back.wavelength):
            raise ValueError("front and back wavelength axes differ")
        self.wavelength = self.front.wavelength
        cd_f, cd_b = self.front.channel("CD"), self.back.channel("CD")
        self.cd_gen = (cd_f + cd_b) / 2
        self.cd_ldlb = (cd_f - cd_b) / 2
        ab_f, ab_b = self.front.channel("ABSORBANCE"), self.back.channel("ABSORBANCE")
        if ab_f is not None and ab_b is not None:
            self.abs_avg = (ab_f + ab_b) / 2
            with np.errstate(divide="ignore", invalid="ignore"):
                self.g_factor = np.where(self.abs_avg > 0,
                                         self.cd_gen / (G_FACTOR_CONSTANT * self.abs_avg), np.nan)
        else:
            self.abs_avg = None
            self.g_factor = None

    def summary(self) -> dict[str, Any]:
        x = self.wavelength
        mask = x >= SUMMARY_MIN_NM
        if not mask.any():
            mask = np.ones_like(x, dtype=bool)
        xs = x[mask]
        data = {
            "complete": True,
            "source_files": [self.front.source_file, self.back.source_file],
            "wavelength_range_nm": [float(x.min()), float(x.max())],
            "summary_range_nm": [float(xs.min()), float(xs.max())],
            "cd_gen_extremum_mdeg": _extremum(xs, self.cd_gen[mask]),
            "cd_ldlb_extremum_mdeg": _extremum(xs, self.cd_ldlb[mask]),
            "g_factor_extremum": _extremum(xs, self.g_factor[mask]) if self.g_factor is not None else None,
            "abs_avg_max": float(np.nanmax(self.abs_avg[mask])) if self.abs_avg is not None else None,
            "g_factor_definition": "cd_gen / (32980 * abs_avg), where abs_avg > 0",
            "settings_match": self.front.comparable_parameters() == self.back.comparable_parameters(),
        }
        return {k: v for k, v in data.items() if v is not None}

    def to_csv(self, path: str) -> str:
        def col(side: CdSpectrum, name: str) -> np.ndarray:
            values = side.channel(name)
            return values if values is not None else np.full(self.wavelength.shape, np.nan)

        nan = np.full(self.wavelength.shape, np.nan)
        columns = [self.wavelength,
                   col(self.front, "CD"), col(self.front, "HT VOLTAGE"), col(self.front, "ABSORBANCE"),
                   col(self.back, "CD"), col(self.back, "HT VOLTAGE"), col(self.back, "ABSORBANCE"),
                   self.cd_gen, self.cd_ldlb,
                   self.abs_avg if self.abs_avg is not None else nan,
                   self.g_factor if self.g_factor is not None else nan]
        with open(path, "w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(CSV_COLUMNS)
            for row in zip(*columns):
                writer.writerow(["" if not math.isfinite(v) else f"{v:.6g}" for v in row])
        return path


def _render(fig) -> Image.Image:
    try:
        buf = BytesIO()
        fig.savefig(buf, format="png", dpi=150, bbox_inches="tight")
        buf.seek(0)
        return Image.open(buf)
    finally:
        plt.close(fig)


def plot_pair(pair: CdPair, title: str) -> Image.Image:
    x = pair.wavelength
    mask = x >= SUMMARY_MIN_NM
    if not mask.any():
        mask = np.ones_like(x, dtype=bool)
    panels = 3 if pair.abs_avg is not None else 1
    fig, axes = plt.subplots(panels, 1, figsize=(6, 2.3 * panels + 0.6), sharex=True, squeeze=False)
    axes = axes[:, 0]
    axes[0].plot(x[mask], pair.cd_gen[mask], color="tab:blue", label="CD gen")
    axes[0].plot(x[mask], pair.cd_ldlb[mask], color="tab:orange", linestyle="--", label="CD LDLB")
    axes[0].axhline(0, color="0.6", linewidth=0.6)
    axes[0].set_ylabel("CD (mdeg)")
    axes[0].legend(fontsize=8)
    if pair.abs_avg is not None:
        axes[1].plot(x[mask], pair.g_factor[mask] * G_PLOT_SCALE, color="tab:green")
        axes[1].axhline(0, color="0.6", linewidth=0.6)
        axes[1].set_ylabel("g-factor (×1e-4)")
        axes[2].plot(x[mask], pair.abs_avg[mask], color="tab:red")
        axes[2].set_ylabel("Absorbance (avg)")
    axes[-1].set_xlabel("Wavelength (nm)")
    axes[0].set_title(title)
    return _render(fig)


def plot_side(spectrum: CdSpectrum, title: str) -> Image.Image:
    channels = [(name, label) for name, label in (("CD", "CD (mdeg)"), ("HT VOLTAGE", "HT (V)"),
                                                  ("ABSORBANCE", "Absorbance"))
                if spectrum.channel(name) is not None]
    fig, axes = plt.subplots(len(channels), 1, figsize=(6, 2.3 * len(channels) + 0.6),
                             sharex=True, squeeze=False)
    axes = axes[:, 0]
    for ax, (name, label) in zip(axes, channels):
        ax.plot(spectrum.wavelength, spectrum.channel(name), color="tab:blue")
        ax.set_ylabel(label)
    axes[-1].set_xlabel("Wavelength (nm)")
    axes[0].set_title(title)
    return _render(fig)


def write_jws2txt_export(spectrum: CdSpectrum, out_dir: str) -> str:
    """The text file `jws2txt <file>` writes with its default options, named <stem>.txt."""
    stem = Path(spectrum.source_file).stem
    src_dir = tempfile.mkdtemp(dir=out_dir, prefix="src_")
    src = Path(src_dir) / f"{stem}.jws"
    os.symlink(os.path.abspath(spectrum.path), src)
    dest_dir = tempfile.mkdtemp(dir=out_dir, prefix="txt_")
    convert_file(src, Path(dest_dir), create_argument_parser().parse_args(["--in-path", str(src)]))
    return str(Path(dest_dir) / f"{stem}.txt")


class JascoCdIngestor(CrucibleDatasetIngestor):
    description: ClassVar[str | None] = (
        "JASCO J-815 circular dichroism .jws (front/back pairs): per-side metadata, "
        "CD gen/LDLB and g-factor summary, a CSV child dataset and jws2txt text exports"
    )
    file_extensions: ClassVar[tuple[str, ...]] = (".jws",)

    def is_file_supported(self) -> bool:
        if not self.match_name.lower().endswith(".jws"):
            return False
        try:
            self.cd_own = CdSpectrum.load(self.file_to_upload, Path(self.match_name).name)
        except Exception as err:
            logger.info(f"{self.match_name} is not a JASCO CD .jws file: {err}")
            return False
        return True

    # -- the file and its partner ---------------------------------------------------

    def _own(self) -> CdSpectrum:
        own = getattr(self, "cd_own", None)
        if own is None:
            own = CdSpectrum.load(self.file_to_upload, Path(self.match_name).name)
            self.cd_own = own
        return own

    @property
    def _side(self) -> str:
        parsed = side_of(self.match_name)
        if parsed:
            return parsed[0]
        name = (self._own().jws.metadata.get("sample") or {}).get("name", "").strip().lower()
        return name if name in SIDES else "front"

    def _dataset_files(self) -> list[dict]:
        files = getattr(self, "_files_cache", None)
        if files is None:
            try:
                files = get_client().datasets.list_files(self.unique_id) or []
            except Exception as err:
                logger.warning(f"Could not list the files of {self.unique_id}: {err}")
                files = []
            self._files_cache = files
        return files

    def _uploader_metadata(self) -> dict:
        """The dataset record's scientific metadata as the uploader wrote it (read once)."""
        md = getattr(self, "_uploader_md", None)
        if md is None:
            try:
                ds = get_client().datasets.get(self.unique_id, include_metadata=True) or {}
            except Exception as err:
                logger.info(f"Could not read the record of {self.unique_id}: {err}")
                ds = {}
            md = ds.get("scientific_metadata") or {}
            if isinstance(md, dict) and isinstance(md.get("scientific_metadata"), dict):
                md = md["scientific_metadata"]
            md = md if isinstance(md, dict) else {}
            self._uploader_md = md
        return md

    def _recorded_partner_name(self) -> str | None:
        """The partner's name as the uploader recorded it (front_file / back_file)."""
        other = "back" if self._side == "front" else "front"
        value = self._uploader_metadata().get(f"{other}_file")
        return Path(value).name if isinstance(value, str) and value else None

    def _partner(self) -> CdSpectrum | None:
        if hasattr(self, "cd_partner"):
            return self.cd_partner
        self.cd_partner = None
        own_name = Path(self.match_name).name
        candidates = [n for n in (self._recorded_partner_name(), partner_name(own_name)) if n]
        by_name = {f.get("filename"): f for f in self._dataset_files()}
        for name in candidates:
            record = by_name.get(name)
            if record is None or name == own_name:
                continue
            file_mfid = record.get("mfid") or record.get("unique_id")
            try:
                os.makedirs(TMP_DIR, exist_ok=True)
                out_dir = tempfile.mkdtemp(dir=TMP_DIR, prefix="jasco_partner_")
                path = get_client().files.download(file_mfid, output_dir=out_dir)
                self.cd_partner = CdSpectrum.load(path, name)
            except Exception as err:
                logger.warning(f"Could not read the partner {name} of {own_name}: {err}")
                continue
            break
        if self.cd_partner is None:
            logger.info(f"No partner for {own_name} in {self.unique_id}; ingesting one side")
        return self.cd_partner

    def _sides(self) -> dict[str, CdSpectrum]:
        sides = {self._side: self._own()}
        partner = self._partner()
        if partner is not None:
            other = "back" if self._side == "front" else "front"
            sides[other] = partner
        return sides

    def _pair(self) -> CdPair | None:
        if hasattr(self, "cd_pair"):
            return self.cd_pair
        sides = self._sides()
        self.cd_pair = None
        if set(sides) == set(SIDES):
            try:
                self.cd_pair = CdPair(sides["front"], sides["back"])
            except ValueError as err:
                logger.warning(f"Cannot combine the sides of {self.match_name}: {err}")
        return self.cd_pair

    @property
    def _label(self) -> str:
        """The uploader's pair_label (e.g. "CD-washed_1"), else front/back-N from the name."""
        label = self._uploader_metadata().get("pair_label")
        if isinstance(label, str) and label.strip():
            return label.strip()
        parsed = side_of(self.match_name)
        return f"front/back-{parsed[1]}" if parsed else Path(self.match_name).stem

    # -- dataset fields ---------------------------------------------------------------

    def parse_dataset_name(self) -> None:
        if not self.dataset_name:
            self.dataset_name = f"CD {self._label}"

    def parse_instrument(self) -> None:
        if not (self.instrument_mfid or self.instrument_id or self.instrument_name):
            self.instrument_name = JASCO_CD_INSTRUMENT_NAME
        super().parse_instrument()

    def parse_measurement(self) -> None:
        self.measurement = "CD"

    def parse_data_type(self) -> None:
        self.data_type = "CD Spectrum"

    def parse_file_timestamp(self) -> None:
        # The measurement time comes from the file, always. The record's timestamp at this
        # point is the API's creation-time default (the uploader can't read .jws), and a
        # parsed timestamp is kept over it when the record is merged (to_ig_from_sql).
        sides = self._sides()
        start = (sides.get("front") or self._own()).start_time
        if start is not None:
            self.timestamp = start.isoformat()
        else:
            CrucibleDatasetIngestor.parse_file_timestamp(self)

    # -- metadata, thumbnail, child, exports ---------------------------------------

    def owned_metadata_paths(self) -> list[tuple[str, ...]]:
        return [("instrument",), ("measurement_parameters",), ("front",), ("back",), ("pair",)]

    def get_scientific_metadata(self) -> None:
        CrucibleDatasetIngestor.get_scientific_metadata(self)
        sides = self._sides()
        reference = sides.get("front") or self._own()
        md = self.scientific_metadata
        md["instrument"] = reference.instrument()
        md["measurement_parameters"] = reference.measurement_parameters()
        for side, spectrum in sides.items():
            md[side] = spectrum.side_summary(side)
            if spectrum is not reference:
                differing = {k: v for k, v in spectrum.measurement_parameters().items()
                             if md["measurement_parameters"].get(k) != v}
                if differing:
                    md[side]["measurement_parameters"] = differing
        pair = self._pair()
        md["pair"] = pair.summary() if pair is not None else {
            "complete": False, "source_files": [s.source_file for s in sides.values()]}

    def _caption(self) -> str:
        if self._pair() is not None:
            return f"{self._label}: CD gen/LDLB, g-factor, absorbance"
        return f"{Path(self.match_name).stem}: CD, HT, absorbance"

    def get_thumbnails(self) -> None:
        self.thumbnails = []
        caption = self._caption()
        try:
            pair = self._pair()
            image = plot_pair(pair, caption) if pair is not None else plot_side(self._own(), caption)
            self.add_thumbnail(image, caption, size=(600, 800), replace=True)
        except Exception as err:
            logger.error(f"Failed to generate CD thumbnail for {caption!r}: {err}")

    def _linked_sample_ids(self) -> list[str]:
        try:
            samples = get_client().samples.list(dataset_mfid=self.unique_id) or []
        except Exception as err:
            logger.warning(f"Could not list samples linked to {self.unique_id}: {err}")
            return []
        ids = []
        for sample in samples:
            sid = sample.get("unique_id") if isinstance(sample, dict) else getattr(sample, "unique_id", None)
            if sid and sid not in ids:
                ids.append(sid)
        return ids

    def child_dataset_name(self) -> str:
        return f"{self._label} CD pair"

    def parse_children(self) -> None:
        self.children = []
        self.extra_files = self._jws2txt_exports()
        pair = self._pair()
        if pair is None:
            return
        os.makedirs(TMP_DIR, exist_ok=True)
        out_dir = tempfile.mkdtemp(dir=TMP_DIR, prefix="jasco_cd_")
        stem = re.sub(r"[^A-Za-z0-9._-]+", "_", self._label).strip("_") or "pair"
        csv_path = pair.to_csv(os.path.join(out_dir, f"{stem}_cd_pair.csv"))
        child_ds = Dataset(
            dataset_name=self.child_dataset_name(),
            measurement=self.measurement,
            data_type="CD Spectrum (front/back derived)",
            data_format="csv",
            project_id=self.project_id,
            owner_orcid=self.owner_orcid,
            instrument_id=self.instrument_id,
            timestamp=self.timestamp,
        ).model_dump()
        child_md = {
            "source_files": [pair.front.source_file, pair.back.source_file],
            "parent_dataset_mfid": self.unique_id,
            "columns": CSV_COLUMNS,
            "units": {"wavelength_nm": "nm", "cd_*_mdeg": "mdeg", "ht_*_v": "V",
                      "abs_*": "absorbance", "g_factor": "dimensionless"},
            "g_factor_definition": "cd_gen / (32980 * abs_avg), where abs_avg > 0; empty otherwise",
            "num_points": int(pair.wavelength.size),
        }
        entry = {
            "dataset": child_ds,
            "scientific_metadata": child_md,
            "parent_id": self.unique_id,
            "sample_links": self._linked_sample_ids(),
            "files_to_upload": [csv_path],
        }
        caption = self._caption()
        try:
            thumb = build_b64_thumbnail(plot_pair(pair, caption), (600, 800))
            entry["thumbnails"] = [{"thumbnail": thumb, "caption": caption}]
        except Exception as err:
            logger.error(f"Failed to generate child thumbnail for {caption!r}: {err}")
        self.children.append(entry)

    def _jws2txt_exports(self) -> list[str]:
        """jws2txt exports for the sides whose <stem>.txt the dataset does not have yet."""
        present = {f.get("filename") for f in self._dataset_files()}
        exports = []
        for spectrum in self._sides().values():
            name = f"{Path(spectrum.source_file).stem}.txt"
            if name in present:
                continue
            try:
                os.makedirs(TMP_DIR, exist_ok=True)
                exports.append(write_jws2txt_export(spectrum, tempfile.mkdtemp(dir=TMP_DIR,
                                                                              prefix="jws2txt_")))
            except Exception as err:
                logger.error(f"Failed to write the jws2txt export {name}: {err}")
        return exports
