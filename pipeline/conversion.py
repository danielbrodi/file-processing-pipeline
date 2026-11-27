import csv
import json
import os
from pathlib import Path

MAX_FILE_BYTES = 100_000_000
csv.field_size_limit(MAX_FILE_BYTES)


def read_header(reader):
    header = next(reader, None)
    if not header or any(not name.strip() or not name.isprintable() for name in header):
        raise ValueError("CSV requires a nonempty text header for each column")
    if len(header) != len(set(header)):
        raise ValueError("CSV column names must be unique")
    return header


def check_csv(path: Path):
    # The decoder can read ahead into data rows. Invalid bytes in the header
    # become nonprintable surrogates, while later bytes are checked by the worker.
    with path.open(encoding="utf-8-sig", errors="surrogateescape", newline="") as source:
        read_header(csv.reader(source, strict=True))


def checked_rows(reader, width):
    for row in reader:
        if len(row) != width:
            raise ValueError(f"CSV line {reader.line_num}: expected {width} fields, got {len(row)}")
        yield row


def validate(path: Path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source, strict=True)
        header = read_header(reader)
        for _ in checked_rows(reader, len(header)):
            pass
        return os.fstat(source.fileno()).st_size


def sync_directory(path: Path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def convert(source_path: Path, output_path: Path):
    with (source_path.open(encoding="utf-8-sig", newline="") as source,
          output_path.open("x", encoding="utf-8") as output):
        reader = csv.reader(source, strict=True)
        header = read_header(reader)
        output.write("[")
        separator = ""
        for row in checked_rows(reader, len(header)):
            output.write(separator)
            output.write(json.dumps(dict(zip(header, row)), ensure_ascii=False))
            separator = ",\n"
        output.write("]\n")
        output.flush()
        os.fsync(output.fileno())
    sync_directory(output_path.parent)
