import logging
from pathlib import Path
from typing import ClassVar

from .crucible_ingestor import CrucibleDatasetIngestor

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

_MEASUREMENT_BY_SUFFIX = {
    '.md': 'Markdown',
    '.markdown': 'Markdown',
    '.rst': 'reStructuredText',
    '.txt': 'Plain Text',
}

_PREVIEW_CHARS = 500


class TextIngestor(CrucibleDatasetIngestor):
    '''Generic fallback for plain-text documents (notes, readmes, logs) that no
    instrument-specific ingestor claims. Placed last in the registry so any
    content-specific .txt/.log ingestor gets first refusal.'''

    description: ClassVar[str | None] = (
        "Generic plain-text document (.txt, .md, .markdown, .rst)"
    )
    file_extensions: ClassVar[tuple[str, ...]] = ('.txt', '.md', '.markdown', '.rst')
    supported_filetypes: ClassVar[list[str]] = list(file_extensions)

    def is_file_supported(self):
        return Path(self.match_name).suffix.lower() in self.supported_filetypes

    def _read_text(self):
        try:
            return Path(self.file_to_upload).read_text(encoding='utf-8')
        except UnicodeDecodeError:
            return Path(self.file_to_upload).read_text(encoding='latin-1')

    def get_scientific_metadata(self):
        super().get_scientific_metadata()
        text = self._read_text()
        lines = text.splitlines()
        self.scientific_metadata.update({
            'line count': len(lines),
            'word count': len(text.split()),
            'character count': len(text),
            'preview': text[:_PREVIEW_CHARS],
        })
        logger.info(f'Got metadata from text file: {self.scientific_metadata=}')

    def parse_measurement(self):
        suffix = Path(self.match_name).suffix.lower()
        self.measurement = _MEASUREMENT_BY_SUFFIX.get(suffix, 'Plain Text')
        logger.info(f'{self.measurement=}')
