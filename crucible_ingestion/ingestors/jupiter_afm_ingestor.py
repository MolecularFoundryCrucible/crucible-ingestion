"""Asylum Research Jupiter AFM images (.ibw, Igor binary wave).

An Asylum .ibw holds a (nx, ny) or (nx, ny, n_channels) float wave. The channel names
are the dimension-2 labels, after a leading empty label for the dimension itself, so
channel name i belongs to wData[:, :, i]. The pixel size and origin are the wave's sfA
and sfB scalings, and the acquisition settings are in the wave note as
"Key: value" lines separated by carriage returns.

The note's Date and Time (equal to the wave's modDate) are when the image was saved,
at the end of the scan; they are instrument-local wall-clock times.
"""
import logging
import os
from datetime import datetime, timedelta
from io import BytesIO
from pathlib import Path
from typing import ClassVar
from zoneinfo import ZoneInfo

import igor2 as igor
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
from PIL import Image  # noqa: E402

from .crucible_ingestor import CrucibleDatasetIngestor  # noqa: E402

logger = logging.getLogger(__name__)

JUPITER_AFM_INSTRUMENT_NAME = "jupiterafm"
INSTRUMENT_TZ = ZoneInfo("America/Los_Angeles")
IGOR_EPOCH = datetime(1904, 1, 1)
NOTE_TIME_FORMATS = ("%Y-%m-%d %I:%M:%S %p", "%Y-%m-%d %H:%M:%S")
# Thumbnail panels, in order, when the file has them
THUMBNAIL_CHANNELS = ("Height", "Amplitude", "Phase")


def decode_recurse(x):
    if isinstance(x, dict):
        for k in list(x.keys()):
            x[k] = decode_recurse(x[k])
    elif isinstance(x, bytes):
        try:
            x = x.decode('latin-1').replace('\u0000', '')
        except Exception:
            x = x
    elif isinstance(x, list):
        x = [decode_recurse(i) for i in x]
    elif isinstance(x, np.ndarray) and x.dtype.kind in ('S', 'O'):
        x = np.array([decode_recurse(i) for i in x])
    return x


def parse_note(raw_note):
    """The wave note's "Key: value" lines as a dict (values keep any further colons)."""
    newnote = {}
    for y in [x.split(":") for x in raw_note.split("\r")]:
        if len(y) == 2:
            newnote[y[0].strip()] = y[1].strip()
        elif len(y) > 2:
            newnote[y[0].strip()] = ":".join(y[1:]).strip()
        elif y[0] != "":
            newnote[y[0].strip()] = None
        else:
            continue
    for x in ['SaveImage', 'SaveForce', 'LastSaveImage', 'LastSaveForce']:
        if x in newnote and newnote[x] is not None:
            newnote[x] = newnote[x].replace(":", "/")
    return newnote


def safe_float(val, default=None):
    try:
        num = float(val)
    except (TypeError, ValueError):
        return default
    return num if np.isfinite(num) else default


def _scaled(val, factor):
    num = safe_float(val)
    return num * factor if num is not None else None


def extract_channel_names(labels):
    """Channel names from labels[2], without the leading label of the dimension itself."""
    try:
        return [l for l in labels[2] if l and l.strip()]
    except (IndexError, TypeError):
        return []


def channel_unit(name, data_unit="m"):
    """Asylum stores one data unit for the wave; Phase channels are in degrees."""
    return "deg" if "Phase" in name else (data_unit or None)


def channels_of(wData):
    """wData as (nx, ny, n_channels)."""
    return wData[:, :, np.newaxis] if wData.ndim == 2 else wData


def compute_channel_stats(wData, channel_names):
    """Per-channel quality stats; channel name i is wData[:, :, i]."""
    stats = {}
    data = channels_of(wData)
    for i, name in enumerate(channel_names):
        if i >= data.shape[2]:
            stats[name] = {"error": f"no data plane {i} for this channel"}
            continue
        channel = data[:, :, i].astype(np.float64)
        finite_vals = channel[np.isfinite(channel)]
        stats[name] = {
            "min": float(np.min(finite_vals)) if len(finite_vals) else None,
            "max": float(np.max(finite_vals)) if len(finite_vals) else None,
            "std": float(np.std(finite_vals)) if len(finite_vals) else None,
            "range": float(np.ptp(finite_vals)) if len(finite_vals) else None,
            "has_nan_or_inf": bool(not np.all(np.isfinite(channel))),
            "fraction_finite": float(len(finite_vals) / channel.size),
        }
    return stats


def flatten_lines(image, axis=0):
    """Line-by-line first-order leveling: subtract a fitted line from every scan line.

    image is (nx, ny) as stored; scan lines run along x (axis 0) for each y.
    """
    img = np.asarray(image, dtype=np.float64)
    lines = np.moveaxis(img, axis, -1)
    x = np.arange(lines.shape[-1], dtype=np.float64)
    out = np.empty_like(lines)
    for idx in np.ndindex(lines.shape[:-1]):
        line = lines[idx]
        ok = np.isfinite(line)
        if ok.sum() >= 2:
            slope, intercept = np.polyfit(x[ok], line[ok], 1)
            out[idx] = line - (slope * x + intercept)
        else:
            out[idx] = line
    return np.moveaxis(out, -1, axis)


def parse_note_time(note):
    """The note's Date + Time as an instrument-local aware datetime, or None."""
    date, time = (note.get('Date') or '').strip(), (note.get('Time') or '').strip()
    for fmt in NOTE_TIME_FORMATS:
        try:
            return datetime.strptime(f"{date} {time}", fmt).replace(tzinfo=INSTRUMENT_TZ)
        except ValueError:
            pass
    return None


def igor_time(seconds):
    """An Igor timestamp (seconds since 1904, local wall time) as an aware datetime."""
    try:
        return (IGOR_EPOCH + timedelta(seconds=int(seconds))).replace(tzinfo=INSTRUMENT_TZ)
    except (TypeError, ValueError, OverflowError):
        return None


def _user_folder(save_folder):
    """'D/yw.choi/261125/' -> 'yw.choi': the folder below the drive in SaveImage."""
    parts = [p for p in (save_folder or "").replace("\\", "/").split("/") if p]
    return parts[1] if len(parts) >= 2 else None


class AFMIngestor(CrucibleDatasetIngestor):
    description: ClassVar[str | None] = (
        "Asylum Research Jupiter AFM .ibw images: channel stats, scan settings and a "
        "leveled height / amplitude / phase thumbnail"
    )
    file_extensions: ClassVar[tuple[str, ...]] = (".ibw",)
    supported_filetypes: ClassVar[list[str]] = ['ibw']

    def is_file_supported(self):
        return self.match_name.lower().endswith('.ibw')

    def _wave(self):
        wave = getattr(self, "_ibw_wave", None)
        if wave is None:
            im = decode_recurse(igor.binarywave.load(self.file_to_upload))
            wave = {"version": int(im['version']), **im['wave']}
            self._ibw_wave = wave
        return wave

    def _note(self):
        note = getattr(self, "_ibw_note", None)
        if note is None:
            note = parse_note(self._wave().get('note') or '')
            self._ibw_note = note
        return note

    def _channel_names(self):
        names = extract_channel_names(self._wave().get('labels') or [])
        n = channels_of(np.asarray(self._wave()['wData'])).shape[2]
        return names if names else [f"Channel{i + 1}" for i in range(n)]

    def _acquired(self):
        """The save time at the end of the scan: note Date + Time, else the wave modDate."""
        return parse_note_time(self._note()) or igor_time(self._wave()['wave_header'].get('modDate'))

    def get_scientific_metadata(self):
        wave = self._wave()
        note = self._note()
        wh = wave['wave_header']
        wData = np.asarray(wave['wData'])
        channel_names = self._channel_names()

        # --- Spatial ---
        nDim = wh['nDim']
        nx, ny = int(nDim[0]), int(nDim[1])
        n_channels = channels_of(wData).shape[2]
        sfA, sfB = wh['sfA'], wh['sfB']
        pixel_size_x_m = float(sfA[0])
        pixel_size_y_m = float(sfA[1])
        data_units = wh.get('dataUnits')
        data_unit = (data_units[0] if isinstance(data_units, (list, np.ndarray)) and len(data_units)
                     else data_units) or "m"

        # --- Channel stats ---
        channel_stats = compute_channel_stats(wData, channel_names)
        height_key = next((k for k in channel_names if 'Height' in k), None)
        height_stats = channel_stats.get(height_key, {}) if height_key else {}
        leveled = {}
        if height_key:
            height = channels_of(wData)[:, :, channel_names.index(height_key)]
            flat = flatten_lines(height)
            finite = flat[np.isfinite(flat)]
            if finite.size:
                leveled = {"range": float(np.ptp(finite)), "rms": float(np.std(finite))}

        acquired = self._acquired()
        scan_rate = safe_float(note.get('ScanRate'))
        scan_lines = safe_float(note.get('ScanLines'))
        save_folder = note.get('SaveImage')

        self.scientific_metadata = {
            # ---- Identity ----
            "ibw_version": wave['version'],
            "acquired_time": acquired.isoformat() if acquired else None,

            # ---- Spatial ----
            "image_size_px": [nx, ny],
            "is_square": nx == ny,
            "pixel_size_m": pixel_size_x_m,
            "pixel_size_y_m": pixel_size_y_m if pixel_size_y_m != pixel_size_x_m else None,
            "scan_size_x_m": pixel_size_x_m * nx,
            "scan_size_y_m": pixel_size_y_m * ny,
            "scan_size_m": safe_float(note.get('ScanSize')),
            "x_offset_m": float(sfB[0]) if len(sfB) > 0 else None,
            "y_offset_m": float(sfB[1]) if len(sfB) > 1 else None,

            # ---- Channels ----
            "n_channels": n_channels,
            "channel_names": channel_names,
            "channel_units": {name: channel_unit(name, data_unit) for name in channel_names},
            "has_height": any('Height' in c for c in channel_names),
            "has_phase": any('Phase' in c for c in channel_names),
            "has_amplitude": any('Amplitude' in c for c in channel_names),
            "has_zsensor": any('ZSensor' in c for c in channel_names),
            "data_type": str(wData.dtype),

            # ---- Data quality (height channel) ----
            "height_z_range_nm": _scaled(height_stats.get('range'), 1e9),
            "height_z_std_nm": _scaled(height_stats.get('std'), 1e9),
            "height_leveled_range_nm": _scaled(leveled.get('range'), 1e9),
            "height_leveled_rms_nm": _scaled(leveled.get('rms'), 1e9),
            "height_leveling": "line-by-line first order" if leveled else None,
            "height_has_nan_or_inf": height_stats.get('has_nan_or_inf'),
            "height_fraction_finite": height_stats.get('fraction_finite'),

            # ---- Per-channel stats (nested) ----
            "channel_stats": channel_stats,

            # ---- Acquisition (from note) ----
            "imaging_mode": note.get('ImagingMode'),
            "scan_mode": note.get('ScanMode'),
            "scan_rate_hz": scan_rate,
            "scan_points": safe_float(note.get('ScanPoints')),
            "scan_lines": scan_lines,
            "scan_down": note.get('ScanDown') == '1' if note.get('ScanDown') in ('0', '1') else None,
            "scan_duration_s": scan_lines / scan_rate if scan_rate and scan_lines else None,
            "scan_angle_deg": safe_float(note.get('ScanAngle')),
            "setpoint": safe_float(note.get('Setpoint')),
            "setpoint_units": note.get('SetpointUnits'),
            "drive_amplitude_v": safe_float(note.get('DriveAmplitude')),
            "drive_frequency_hz": safe_float(note.get('DriveFrequency')),
            "integral_gain": safe_float(note.get('IntegralGain')),
            "spring_constant_n_m": safe_float(note.get('SpringConstant')),
            "deflection_invols": safe_float(note.get('InvOLS')),
            "amplitude_invols": safe_float(note.get('AmpInvOLS')),
            "thermal_q": safe_float(note.get('ThermalQ')),
            "thermal_frequency_hz": safe_float(note.get('ThermalFrequency')),
            "z_range_m": safe_float(note.get('FastMapZRange') or note.get('ZRange')),

            # ---- Sample/experiment context (from note) ----
            "x_offset_um": _scaled(note.get('XOffset'), 1e6),
            "y_offset_um": _scaled(note.get('YOffset'), 1e6),
            "tip_serial": note.get('TipSerialNumber') or None,
            "microscope_model": note.get('MicroscopeModel'),
            "microscope_id": note.get('MicroscopeID'),
            "software_version": note.get('Version'),
            "save_folder": save_folder,
            "user_folder": _user_folder(save_folder),
            "image_note": note.get('ImageNote') or None,
            "temperature": safe_float(note.get('Temperature')),
            "humidity": safe_float(note.get('Humidity')),
        }
        self._owned_keys = list(self.scientific_metadata)
        self.scientific_metadata = {k: v for k, v in self.scientific_metadata.items()
                                    if v is not None}

    def owned_metadata_paths(self):
        # Re-ingesting a file replaces what an earlier ingestion of it wrote (including
        # the stats and offsets earlier versions of this ingestor stored wrongly).
        return [(key,) for key in getattr(self, "_owned_keys", self.scientific_metadata)]

    def parse_dataset_name(self):
        if self.dataset_name:
            return
        if "Asylum Research Data" in self.match_name:
            # the old automatic uploader's full paths: name after the part below that folder
            informative_path = self.match_name.split("Asylum Research Data")[-1]
            self.dataset_name = informative_path.strip("/").replace("/", "-")
        else:
            self.dataset_name = Path(self.match_name).stem

    def parse_keywords(self):
        super().parse_keywords()
        parent_folder = os.path.basename(os.path.dirname(self.match_name))
        if parent_folder and parent_folder not in self.keywords:
            self.keywords.append(parent_folder)

    def parse_file_timestamp(self):
        # Always from the file: the record's timestamp at this point is the API's
        # creation-time default, and a parsed timestamp is kept over it on merge.
        acquired = self._acquired()
        if acquired is not None:
            self.timestamp = acquired.isoformat()
        elif not self.timestamp:
            CrucibleDatasetIngestor.parse_file_timestamp(self)

    def parse_instrument(self):
        if not (self.instrument_mfid or self.instrument_id or self.instrument_name):
            self.instrument_name = JUPITER_AFM_INSTRUMENT_NAME
        super().parse_instrument()

    def parse_measurement(self):
        if not self.measurement:
            self.measurement = "AFM"

    def parse_data_type(self):
        if not self.data_type:
            self.data_type = "AFM Image"

    def _caption(self, panels):
        return f"{Path(self.match_name).stem}: " + ", ".join(panels)

    def _thumbnail_panels(self):
        names = self._channel_names()
        data = channels_of(np.asarray(self._wave()['wData']))
        panels = []
        for kind in THUMBNAIL_CHANNELS:
            name = next((n for n in names if kind in n), None)
            if name is None or names.index(name) >= data.shape[2]:
                continue
            image = data[:, :, names.index(name)].astype(np.float64)
            if kind == "Height":
                panels.append(("Height (leveled)", flatten_lines(image) * 1e9, "nm", "afmhot"))
            elif kind == "Amplitude":
                panels.append(("Amplitude", image * 1e9, "nm", "viridis"))
            else:
                panels.append(("Phase", image, "deg", "twilight_shifted"))
        if not panels and data.shape[2]:
            panels.append((names[0] if names else "Channel1", data[:, :, 0].astype(np.float64),
                           channel_unit(names[0]) if names else "", "viridis"))
        return panels

    def plot_panels(self, panels, title):
        wh = self._wave()['wave_header']
        nx, ny = int(wh['nDim'][0]), int(wh['nDim'][1])
        sfA = wh['sfA']
        extent = (0, nx * float(sfA[0]) * 1e6, 0, ny * float(sfA[1]) * 1e6)
        fig, axes = plt.subplots(1, len(panels), figsize=(4.2 * len(panels), 4.2), squeeze=False)
        try:
            for ax, (label, image, unit, cmap) in zip(axes[0], panels):
                finite = image[np.isfinite(image)]
                lo, hi = (np.percentile(finite, [1, 99]) if finite.size else (None, None))
                # stored as (x, y); show x across and y up
                im = ax.imshow(image.T, origin="lower", extent=extent, cmap=cmap, vmin=lo, vmax=hi)
                ax.set_title(label)
                ax.set_xlabel("x (µm)")
                ax.set_ylabel("y (µm)")
                fig.colorbar(im, ax=ax, fraction=0.046, pad=0.04, label=unit)
            fig.suptitle(title)
            fig.tight_layout()
            buf = BytesIO()
            fig.savefig(buf, format="png", dpi=120, bbox_inches="tight")
            buf.seek(0)
            return Image.open(buf)
        finally:
            plt.close(fig)

    def get_thumbnails(self):
        self.thumbnails = []
        panels = self._thumbnail_panels()
        if not panels:
            logger.error(f"No channel to draw a thumbnail for {self.match_name}")
            return
        caption = self._caption([p[0] for p in panels])
        try:
            self.add_thumbnail(self.plot_panels(panels, caption), caption,
                               size=(1200, 450), replace=True)
        except Exception as err:
            logger.error(f"Failed to generate AFM thumbnail for {caption!r}: {err}")
