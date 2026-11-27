import csv
import io
import os
from contextlib import contextmanager
from pathlib import Path

import ijson
import simplejson

from pipeline.progress import open_input
from pipeline.steps import transform_header, transform_records

MAX_FILE_BYTES = 100_000_000
csv.field_size_limit(MAX_FILE_BYTES)


def checked_header(header):
    if not header or any(not name.strip() or not name.isprintable() for name in header):
        raise ValueError("CSV requires a nonempty text header for each column")
    if len(header) != len(set(header)):
        raise ValueError("CSV column names must be unique")
    return header


def read_header(reader):
    return checked_header(next(reader, None))


def check_csv(path: Path, progress=None):
    # The decoder can read ahead into data rows. Invalid bytes in the header
    # become nonprintable surrogates, while later bytes are checked by the worker.
    with io.TextIOWrapper(open_input(path, progress, measure=False), encoding="utf-8-sig",
                          errors="surrogateescape", newline="") as source:
        read_header(csv.reader(source, strict=True))


def checked_rows(reader, width):
    for row in reader:
        if len(row) != width:
            raise ValueError(f"CSV line {reader.line_num}: expected {width} fields, got {len(row)}")
        yield row


def check_json(path, progress=None):
    with open_input(path, progress, measure=False) as source:
        for chunk in iter(lambda: source.read(65536), b""):
            prefix = chunk.lstrip(b" \t\r\n")
            if prefix:
                if prefix.startswith(b"["):
                    return
                break
    raise ValueError("Expected a UTF-8 JSON array")


def json_records(source):
    events = ijson.basic_parse(source, use_float=False)
    if next(events, None) != ("start_array", None):
        raise ValueError("Expected a JSON array")
    number = 0
    for event, _ in events:
        if event == "end_array":
            # Read to EOF so trailing garbage fails this step before publication.
            if next(events, None) is not None:
                raise ValueError("Unexpected data after JSON array")
            return
        number += 1
        if event != "start_map":
            raise ValueError(f"Record {number}: expected a flat JSON object")
        record = {}
        for event, key in events:
            if event == "end_map":
                break
            kind, value = next(events)
            if kind not in {"string", "number", "boolean", "null"}:
                raise ValueError(f"Record {number}: nested value in field {key!r}")
            if key in record:
                raise ValueError(f"Record {number}: duplicate field {key!r}")
            record[key] = value
        yield record


@contextmanager
def open_records(path, input_format, progress=None):
    def checked(records):
        for record in records:
            if progress is not None:
                progress.checkpoint()
            yield record

    with open_input(path, progress) as raw:
        if input_format == "json":
            yield None, checked(json_records(raw))
        else:
            with io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as source:
                reader = csv.reader(source, strict=True)
                header = read_header(reader)
                yield header, checked(dict(zip(header, row)) for row in checked_rows(reader, len(header)))


def validate(path, input_format, progress=None):
    with open_records(path, input_format, progress) as (_, records):
        for _ in records:
            pass
    return path.stat().st_size


def sync_directory(path: Path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def write_json(output, records):
    output.write("[")
    separator = ""
    for record in records:
        output.write(separator)
        output.write(simplejson.dumps(record, use_decimal=True, separators=(",", ":")))
        separator = ",\n"
    output.write("]\n")


def csv_cell(value):
    if isinstance(value, bool):
        return "true" if value else "false"
    return value  # csv.writer emits an empty cell for None and exact text for numbers.


def write_csv(output, header, records):
    writer = csv.writer(output)
    if header is not None:
        fields = set(header)
        writer.writerow(header)
    for number, record in enumerate(records, 1):
        if header is None:
            header = checked_header(list(record))
            fields = set(header)
            writer.writerow(header)
        if record.keys() != fields:
            missing = [key for key in header if key not in record]
            extra = [key for key in record if key not in fields]
            raise ValueError(f"Record {number}: convert field mismatch (missing {missing!r}, extra {extra!r})")
        writer.writerow(csv_cell(record[key]) for key in header)


def write_records(source_path, output_path, input_format, output_format, params=None, progress=None):
    with (open_records(source_path, input_format, progress) as (header, records),
          output_path.open("x", encoding="utf-8", newline="") as output):
        if params is not None:
            if header is not None:
                header = transform_header(header, params)
            records = transform_records(records, params)
        if output_format == "json":
            write_json(output, records)
        else:
            write_csv(output, header, records)
        output.flush()
        os.fsync(output.fileno())
    sync_directory(output_path.parent)
