import csv
import logging
import re
from pathlib import Path
from typing import ClassVar

from .crucible_ingestor import CrucibleDatasetIngestor

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

_FILENAME_RE = re.compile(r'^MicroNote_\d{8}\.csv$', re.IGNORECASE)
_EXPECTED_HEADER = ['Timestamp', 'Event', 'Notes']
_COMMENT_EVENT = 'comment'


class MicroNoteIngestor(CrucibleDatasetIngestor):
    '''Subclass for ingesting MicroNote lab-notebook logs: a CSV with
    Timestamp, Event, Notes columns, where Event is either "comment" or the
    filename of a data file that appeared in the watched folder.'''

    description: ClassVar[str | None] = (
        "MicroNote lab-notebook log (Timestamp, Event, Notes CSV)"
    )
    file_extensions: ClassVar[tuple[str, ...]] = ('.csv',)

    def is_file_supported(self):
        if not _FILENAME_RE.match(Path(self.match_name).name):
            return False
        try:
            with open(self.file_to_upload, newline='', encoding='utf-8') as f:
                header = next(csv.reader(f), None)
        except (OSError, UnicodeDecodeError):
            return False
        return header == _EXPECTED_HEADER

    def _read_rows(self):
        with open(self.file_to_upload, newline='', encoding='utf-8') as f:
            return list(csv.DictReader(f))

    def get_scientific_metadata(self):
        super().get_scientific_metadata()
        rows = self._read_rows()
        comments = [r for r in rows if r['Event'] == _COMMENT_EVENT]
        referenced_files = [r['Event'] for r in rows if r['Event'] != _COMMENT_EVENT]
        timestamps = [r['Timestamp'] for r in rows if r['Timestamp']]

        self.scientific_metadata.update({
            'entry count': len(rows),
            'comment count': len(comments),
            'referenced files': referenced_files,
            'start time': timestamps[0] if timestamps else None,
            'end time': timestamps[-1] if timestamps else None,
        })
        logger.info(f'Got metadata from MicroNote log: {self.scientific_metadata=}')

    def parse_measurement(self):
        self.measurement = 'MicroNote Log'
        logger.info(f'{self.measurement=}')

    def parse_file_timestamp(self):
        start_time = self.scientific_metadata.get('start time')
        if start_time:
            self.timestamp = start_time
            logger.info(f'{self.timestamp=}')
            return
        super().parse_file_timestamp()
