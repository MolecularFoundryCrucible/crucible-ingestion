import io
import logging
from datetime import datetime as dt, timezone
from pathlib import Path
from typing import ClassVar

import matplotlib.pyplot as plt
import ncempy.io as nio
import numpy as np
from PIL import Image

from .crucible_ingestor import CrucibleDatasetIngestor

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


_EMD_FORMAT_ATTRS = frozenset({"emd_group_type", "version_major", "version_minor"})


class BerkeleyEmdIngestor(CrucibleDatasetIngestor):
    """Subclass for ingesting Berkeley EMD files."""

    description: ClassVar[str | None] = "Berkeley EMD electron microscopy file"
    file_extensions: ClassVar[tuple[str, ...]] = (".emd",)
    supported_filetypes: ClassVar[list[str]] = [".emd"]

    def is_file_supported(self):
        if Path(self.match_name).suffix.lower() not in self.supported_filetypes:
            return False
        try:
            with nio.emd.fileEMD(self.file_to_upload, readonly=True) as emd1:
                return len(emd1.list_emds) > 0
        except Exception:
            return False

    def get_scientific_metadata(self):
        with nio.emd.fileEMD(self.file_to_upload, readonly=True) as emd1:
            self.scientific_metadata.update(emd1.getMetadata(0))
            emd_group = emd1.list_emds[0]
            group_name = emd_group.name.rstrip("/").split("/")[-1]
            if group_name:
                self.scientific_metadata["data group"] = group_name
            for key, val in emd_group.attrs.items():
                if key not in _EMD_FORMAT_ATTRS:
                    self.scientific_metadata[key] = val
        logger.info(f"Got metadata from Berkeley EMD: {self.scientific_metadata=}")

    def parse_measurement(self):
        for key in ("mode", "data group"):
            value = self.scientific_metadata.get(key)
            if isinstance(value, (bytes, np.bytes_)):
                value = value.decode("utf-8", errors="ignore")
            if isinstance(value, str):
                value = value.strip()
            if value:
                self.measurement = value
                logger.info(f"{self.measurement=}")
                return

    def parse_file_timestamp(self):
        if self.timestamp:
            return
        try:
            with nio.emd.fileEMD(self.file_to_upload, readonly=True) as emd1:
                emd_group = emd1.list_emds[0]
                if "acquisition times" in emd_group:
                    acq_times = np.asarray(emd_group["acquisition times"][()])
                    if acq_times.size > 0:
                        ts = float(acq_times.flat[0])
                        if ts > 0:
                            self.timestamp = dt.fromtimestamp(ts, tz=timezone.utc).isoformat()
                            logger.info(f"{self.timestamp=}")
                            return
        except Exception as e:
            logger.warning(f"Failed to read acquisition time from Berkeley EMD: {e}")

        super().parse_file_timestamp()


    def generate_thumbnail(self, target_size=(200, 200), dpi=100):
        """Generate a thumbnail from an EMD image as a PNG.

        Parameters
        ----------
        target_size : tuple
            Desired size of the thumbnail in pixels (width, height).
        dpi : int
            Dots per inch for the thumbnail image.

        Returns
        -------
        : PIL.Image
            Thumbnail image as a PIL Image object.

        """

        fig_size = (target_size[0] / dpi, target_size[1] / dpi) # inches
       
        try:            
            with nio.emd.fileEMD(self.file_to_upload, readonly=True) as emd1:
                data_array, _ = emd1.get_emdgroup(0)
            
            if data_array is None:
                raise ValueError("No data found in EMD file.")
            
            # Use the middle slice if it's a 3D array, otherwise use the 2D array directly
            if data_array.ndim > 2:
                # Calculate the middle index for all dimensions EXCEPT the last two
                middle_indices = tuple(dim // 2 for dim in data_array.shape[:-2])
                # Unpack the tuple to slice the array.
                image_array = data_array[middle_indices]
            else:
                image_array = data_array

            fg, ax = plt.subplots(1, 1, figsize=fig_size, dpi=dpi)
            # Plot an image if it's 2D, otherwise plot a line graph for 1D data
            if image_array.ndim == 2:
                ax.imshow(image_array, cmap='gray')
                ax.axis('off')
            elif image_array.ndim == 1:
                ax.plot(image_array)
            else:
                raise ValueError("Data array has unsupported number of dimensions for thumbnail generation.")

            # Convert to PIL Image and store in self.thumbnails
            buf = io.BytesIO()
            fg.savefig(buf, bbox_inches='tight', pad_inches=0.05, dpi=dpi)
            im = Image.open(buf)
            plt.close(fg)
            return im
        except Exception as e:
            logger.warning(f"Failed to generate thumbnail: {e}")

    def get_thumbnails(self):
        try:
            thumbnail = self.generate_thumbnail()
            if thumbnail:
                self.add_thumbnail(thumbnail, "EMD_Thumbnail")
        except Exception as e:
            logger.warning(f"Failed to extract thumbnail: {e}")