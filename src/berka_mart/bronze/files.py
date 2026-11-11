"""Facts about a raw file, measured without Spark.

Gate 0 compares what was loaded with what the file contains. For that control
to mean something, the file's row count and header are read here directly from
the bytes, independently of the engine that does the load.
"""

import hashlib
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class FileFacts:
    header: str
    rows: int
    sha256: str


def inspect_file(path: Path) -> FileFacts:
    """Return the header (quotes removed), the number of data rows and the checksum."""
    digest = hashlib.sha256()
    lines = 0
    header = ""
    with path.open("rb") as f:
        for i, line in enumerate(f):
            digest.update(line)
            if i == 0:
                header = line.decode("utf-8").strip().replace('"', "")
            # A blank line is not a row (it would only be a trailing newline).
            if line.strip():
                lines += 1
    return FileFacts(header=header, rows=max(lines - 1, 0), sha256=digest.hexdigest())
