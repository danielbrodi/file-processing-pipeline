"""Stream archive steps to service-owned attempt files."""

import gzip
import os
import shutil
import stat
import zipfile
from pathlib import PureWindowsPath

from pipeline.conversion import check_csv, check_json, sync_directory

CHUNK_BYTES = 64 * 1024
MAX_CATALOG_BYTES = 64 * 1024


def expanded_limit():
    raw = os.environ.get("PIPELINE_MAX_EXPANDED_BYTES", "100000000")
    try:
        limit = int(raw)
    except ValueError:
        raise ValueError("PIPELINE_MAX_EXPANDED_BYTES must be a positive integer") from None
    if limit <= 0:
        raise ValueError("PIPELINE_MAX_EXPANDED_BYTES must be a positive integer")
    return limit


def check_zip_signature(path):
    with path.open("rb") as source:
        if source.read(4) not in (b"PK\x03\x04", b"PK\x05\x06"):
            raise ValueError("Expected a ZIP archive")


def compress_gzip(source, destination):
    with source.open("rb") as data, destination.open("xb") as output:
        with gzip.GzipFile(filename="", mode="wb", fileobj=output, mtime=0) as compressed:
            shutil.copyfileobj(data, compressed, length=CHUNK_BYTES)
        output.flush()
        os.fsync(output.fileno())
    sync_directory(destination.parent)


def check_catalog(source):
    # Use the same bounded end-record reader as CPython 3.13's ZipFile. Its
    # constructor would otherwise allocate the whole catalog before we could check it.
    end = zipfile._EndRecData(source)
    if end is None:
        raise ValueError("Missing or truncated ZIP end record")
    signature, disk, start_disk, on_disk, total, size, offset, comment_size, comment, location = end
    if signature != b"PK\x05\x06" or disk or start_disk or on_disk != total:
        raise ValueError("Expected an ordinary single-disk ZIP")
    if size > MAX_CATALOG_BYTES:
        raise ValueError("ZIP catalog exceeds 64 KiB")
    if offset + size != location or len(comment) != comment_size:
        raise ValueError("Invalid ZIP catalog bounds")
    return total


def data_member(archive, output_format):
    selected = None
    for info in archive.infolist():
        name = PureWindowsPath(info.filename)
        if name.anchor or ".." in name.parts or "\x00" in info.orig_filename or not name.parts:
            raise ValueError("Unsafe ZIP member name")
        if info.flag_bits & 1 or info.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED):
            raise ValueError("Only unencrypted stored or deflated ZIP members are supported")
        if info.volume or info.extract_version >= 45:
            raise ValueError("Expected an ordinary single-disk ZIP member")
        mode = stat.S_IFMT(info.external_attr >> 16)
        # The low attribute bits also identify DOS volume labels and Windows reparse points.
        if mode not in (0, stat.S_IFREG, stat.S_IFDIR) or info.external_attr & (0x08 | 0x400):
            raise ValueError("ZIP contains a special file")
        if info.is_dir() or mode == stat.S_IFDIR or info.external_attr & 0x10:
            if info.file_size:
                raise ValueError("ZIP directory contains data")
            continue
        if selected is not None:
            raise ValueError("ZIP must contain exactly one regular data file")
        selected = info
    if selected is None:
        raise ValueError("ZIP must contain exactly one regular data file")
    if PureWindowsPath(selected.filename).suffix.lower() != "." + output_format:
        raise ValueError(f"Expected a .{output_format} ZIP member")
    return selected


def extract_zip(source, destination, output_format, limit):
    with source.open("rb") as raw:
        count = check_catalog(raw)
        with zipfile.ZipFile(raw) as archive:
            if len(archive.infolist()) != count:
                raise ValueError("Invalid ZIP member count")
            member = data_member(archive, output_format)
            written = 0
            with archive.open(member) as data, destination.open("xb") as output:
                while chunk := data.read(min(CHUNK_BYTES, limit - written + 1)):
                    if written + len(chunk) > limit:
                        raise ValueError(f"ZIP expansion exceeds {limit} bytes")
                    written += output.write(chunk)
                if written != member.file_size:
                    raise ValueError("Truncated ZIP member")
                output.flush()
                os.fsync(output.fileno())
    if output_format == "csv":
        check_csv(destination)
    else:
        check_json(destination)
    sync_directory(destination.parent)
