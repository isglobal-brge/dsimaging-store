"""On-demand public samples, pinned by packaged byte inventories.

LCTSC (CC BY 3.0) is the default. Explicit legacy selections retain their own
source terms; AMOS's conflicting notices are not an unrestricted reuse licence.
Only public reads occur here; review and publication remain separate operations.
"""

from __future__ import annotations

import hashlib
from importlib.resources import files
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
import struct
import tempfile
import time
from urllib.parse import urlsplit
import zipfile
import zlib

from filelock import FileLock, Timeout
import requests

from .ingest import IntakeError, _atomic_json, _private_directory, _safe_destination, sha256_file


def sample_manifest() -> dict:
    """Read package data (also available in installed wheels), never a local checkout."""
    manifest = json.loads(files("dsimaging_store").joinpath("public-samples.json").read_text(encoding="utf-8"))
    if manifest.get("schema_version") != 1:
        raise IntakeError("Unsupported public sample manifest version")
    return manifest


_AMOS = sample_manifest()["samples"]["amos"]
AMOS_URL = _AMOS["assets"][0]["url"]
AMOS_ARCHIVE_SIZE = _AMOS["assets"][0]["archive_size"]
AMOS_DOI = _AMOS["provenance"]["source_doi"]
AMOS_MEMBERS = tuple(_AMOS["assets"][0]["members"])


def _progress(callback, fraction: float, message: str) -> None:
    if callback:
        callback(min(1.0, max(0.0, fraction)), message)


def _verify_archive(path: Path, asset: dict) -> None:
    """Verify the complete member inventory; NBIA ZIP timestamps vary by request."""
    if path.is_symlink() or path.stat().st_size > asset["maximum_download_bytes"]:
        raise IntakeError("Public sample archive exceeds its size limit or is a symbolic link")
    expected = {entry["name"]: entry for entry in asset["members"]}
    with zipfile.ZipFile(path) as archive:
        members = archive.infolist()
        names = [entry.filename for entry in members]
        if len(set(names)) != len(names) or set(names) != set(expected):
            raise IntakeError("Public sample archive member inventory differs from the pin")
        for entry in members:
            name = PurePosixPath(entry.filename)
            mode = (entry.external_attr >> 16) & 0xFFFF
            if (entry.is_dir() or name.is_absolute() or ".." in name.parts
                    or "\\" in entry.filename or entry.flag_bits & 1
                    or stat.S_IFMT(mode) not in {0, stat.S_IFREG}):
                raise IntakeError("Unsafe public sample archive member")
            pin = expected[entry.filename]
            if entry.file_size != pin["bytes"]:
                raise IntakeError("Public sample member size differs from the pin")
            digest, received = hashlib.sha256(), 0
            with archive.open(entry) as source:
                while block := source.read(1024 * 1024):
                    received += len(block)
                    if received > pin["bytes"]:
                        raise IntakeError("Public sample member exceeded its pinned size")
                    digest.update(block)
            if received != pin["bytes"] or digest.hexdigest() != pin["sha256"]:
                raise IntakeError("Public sample member failed SHA-256 verification")


def _download_archive(asset: dict, target: Path, session, progress, deadline: float) -> None:
    if time.monotonic() > deadline:
        raise IntakeError("Public sample download timed out. Retry online or use DSIMAGING_SAMPLE_BASE.")
    parsed = urlsplit(asset["url"])
    if (parsed.username or parsed.password or
            (parsed.scheme != "https" and not (parsed.scheme == "http" and parsed.hostname in {"127.0.0.1", "::1", "localhost"}))):
        raise IntakeError("Public sample URLs require HTTPS (HTTP is allowed only on loopback)")
    fd, temporary = tempfile.mkstemp(prefix=".download-", dir=target.parent)
    try:
        with os.fdopen(fd, "wb") as handle:
            with session.get(asset["url"], stream=True, timeout=(10, 30), allow_redirects=False,
                             headers={"Accept-Encoding": "identity", "User-Agent": "dsimaging-store/0.4"}) as response:
                if response.status_code != 200:
                    raise IntakeError("Public sample host is unavailable. You may be offline; retry online or set "
                                      "DSIMAGING_SAMPLE_BASE to a local mirror folder.")
                limit = asset["maximum_download_bytes"]
                length = response.headers.get("Content-Length")
                if length is not None and (not length.isdecimal() or int(length) > limit):
                    raise IntakeError("Public sample download exceeds its pinned size limit")
                received = 0
                for block in response.iter_content(chunk_size=256 * 1024):
                    if time.monotonic() > deadline:
                        raise IntakeError("Public sample download timed out. Retry online or use DSIMAGING_SAMPLE_BASE.")
                    received += len(block)
                    if received > limit:
                        raise IntakeError("Public sample download exceeds its pinned size limit")
                    handle.write(block)
                    _progress(progress, received / limit,
                              f"Downloading {asset['filename']}: {received / 1e6:.1f} MB")
        _verify_archive(Path(temporary), asset)
        os.replace(temporary, target)
    finally:
        Path(temporary).unlink(missing_ok=True)


def _sample_files(root: Path, archives: list[tuple[Path, dict]]) -> Path:
    """Keep non-image members in archives; expose only reverified DICOM bytes."""
    target = _safe_destination(root, "files")
    pins = {f"{index}/{entry['name']}": entry for index, (_, asset) in enumerate(archives)
            for entry in asset["members"] if entry["name"].lower().endswith(".dcm")}
    if not pins:
        raise IntakeError("Public sample has no pinned DICOM images")
    if target.exists():
        actual = {str(p.relative_to(target)) for p in target.rglob("*") if p.is_file() or p.is_symlink()}
        if actual == set(pins) and all(
                not _safe_destination(target, name).is_symlink()
                and (target / name).stat().st_size == pin["bytes"]
                and sha256_file(target / name) == pin["sha256"] for name, pin in pins.items()):
            return target
    with tempfile.TemporaryDirectory(prefix=".extract-", dir=root) as temporary:
        stage = _private_directory(Path(temporary) / "files")
        for index, (path, asset) in enumerate(archives):
            with zipfile.ZipFile(path) as archive:
                for entry in asset["members"]:
                    if not entry["name"].lower().endswith(".dcm"):
                        continue
                    destination = _safe_destination(stage, f"{index}/{entry['name']}")
                    _private_directory(destination.parent)
                    with archive.open(entry["name"]) as source, destination.open("wb") as output:
                        shutil.copyfileobj(source, output, length=1024 * 1024)
                    destination.chmod(0o600)
                    if destination.stat().st_size != entry["bytes"] or sha256_file(destination) != entry["sha256"]:
                        raise IntakeError("Public sample changed during extraction")
        if target.exists():
            shutil.rmtree(target)
        os.replace(stage, target)
    return target


def download_public_sample(cache_dir: str | Path, *, sample: str = "lctsc", base: str | Path | None = None,
                           progress=None, session=None) -> Path:
    """Fetch one sample into the manager cache, or copy a verified offline mirror.

    ``DSIMAGING_SAMPLE_BASE`` (or ``base``) is a local folder containing the
    manifest's archive filenames. When set, missing/corrupt mirror files fail
    without a network fallback. Cached archives and extracted bytes are rehashed.
    Progress receives ``(fraction, message)``. Transfers have a ten-minute budget
    and at most one additional 30-second socket read timeout.
    """
    sources = sample_manifest()["samples"]
    if sample not in sources:
        raise IntakeError("Unknown public sample; choose " + ", ".join(sources))
    source = sources[sample]
    root = _private_directory(Path(cache_dir).expanduser() / sample)
    mirror_value = base if base is not None else os.environ.get("DSIMAGING_SAMPLE_BASE")
    mirror = Path(mirror_value).expanduser() if mirror_value else None
    own_session = session is None
    session = session or requests.Session()
    if own_session:
        # Honour configured proxies/CA bundles without borrowing .netrc credentials.
        session.auth = lambda request: request
    try:
        with FileLock(str(root / ".sample.lock"), timeout=30):
            _progress(progress, 0.0, "Checking the public sample cache…")
            if sample == "amos":
                folder = _download_amos(root, session=session, mirror=mirror, progress=progress)
            else:
                archive_root = _private_directory(root / "archives")
                archives = []
                deadline = time.monotonic() + 600
                for index, asset in enumerate(source["assets"]):
                    target = _safe_destination(archive_root, asset["filename"])
                    # Corrupt cache bytes are never reused; a retry may repair them.
                    if target.exists():
                        try:
                            _verify_archive(target, asset)
                        except (IntakeError, zipfile.BadZipFile):
                            target.unlink()
                    if not target.exists():
                        if mirror is not None:
                            original = _safe_destination(mirror, asset["filename"])
                            if not original.is_file():
                                raise IntakeError(f"Offline mirror is missing {asset['filename']}. "
                                                  "Copy the pinned archives there or unset DSIMAGING_SAMPLE_BASE to download.")
                            _verify_archive(original, asset)
                            fd, temporary = tempfile.mkstemp(prefix=".mirror-", dir=archive_root)
                            try:
                                with os.fdopen(fd, "wb") as output, original.open("rb") as incoming:
                                    shutil.copyfileobj(incoming, output, length=1024 * 1024)
                                _verify_archive(Path(temporary), asset)
                                os.replace(temporary, target)
                            finally:
                                Path(temporary).unlink(missing_ok=True)
                        else:
                            def advance(fraction, message):
                                _progress(progress, 0.9 * (index + fraction) / len(source["assets"]), message)
                            _download_archive(asset, target, session, advance, deadline)
                    archives.append((target, asset))
                    _progress(progress, 0.9 * (index + 1) / len(source["assets"]), "Verified " + asset["filename"])
                _progress(progress, 0.95, "Verifying extracted public images…")
                folder = _sample_files(root, archives)
            _atomic_json(root / "source.json", source)
            _progress(progress, 1.0, "Public sample downloaded and verified; ready for local review.")
            return folder
    except requests.RequestException as exc:
        raise IntakeError("Public sample could not be downloaded. You may be offline or the host may be unavailable. "
                          "Retry online, reuse a verified cache, or set DSIMAGING_SAMPLE_BASE to a local mirror folder.") from exc
    except (zipfile.BadZipFile, EOFError) as exc:
        raise IntakeError("Public sample archive is incomplete or invalid; retry the download or replace the mirror copy.") from exc
    except Timeout as exc:
        raise IntakeError("Another sample download is in progress. Wait for it to finish, then retry.") from exc
    finally:
        if own_session:
            session.close()


def _range(session, start: int, length: int) -> bytes:
    if length <= 0 or length > 16_000_000:
        raise IntakeError("Public sample byte range exceeds the pinned limit")
    end = start + length - 1
    # Distinct query keys avoid caches incorrectly reusing another range.
    response = session.get(AMOS_URL + f"?download=1&range_read={start}-{end}",
                           headers={"Range": f"bytes={start}-{end}", "Accept-Encoding": "identity"},
                           timeout=(15, 60), stream=True, allow_redirects=False)
    try:
        if response.status_code != 206:
            raise IntakeError("Public sample host did not honour the byte range; full-archive download refused")
        if response.headers.get("Content-Range") != f"bytes {start}-{end}/{AMOS_ARCHIVE_SIZE}":
            raise IntakeError("Public sample range or archive identity changed")
        result = bytearray()
        for chunk in response.iter_content(chunk_size=1024 * 1024):
            result.extend(chunk)
            if len(result) > length:
                raise IntakeError("Public sample server exceeded the requested range")
        if len(result) != length:
            raise IntakeError("Public sample range is incomplete; retry the small sample")
        return bytes(result)
    finally:
        response.close()


def _download_amos(cache_dir: str | Path, *, session, mirror=None, progress=None) -> Path:
    """Retain the explicit legacy API selection; never the default/UI sample."""
    root = _private_directory(Path(cache_dir))
    target_dir = _private_directory(root / "amos-0088")
    for index, member in enumerate(AMOS_MEMBERS):
        target = _safe_destination(target_dir, member["filename"])
        if target.exists() and target.stat().st_size == member["size"] and sha256_file(target) == member["sha256"]:
            continue
        if mirror is not None:
            original = _safe_destination(mirror, "amos-0088/" + member["filename"])
            if not original.is_file() or original.stat().st_size != member["size"] or sha256_file(original) != member["sha256"]:
                raise IntakeError("Offline AMOS mirror is missing a pinned member or has changed bytes")
            value = original.read_bytes()
        else:
            header = _range(session, member["header_offset"], 30)
            magic, _, flags, compression, _, _, _, _, _, name_len, extra_len = struct.unpack("<IHHHHHIIIHH", header)
            if magic != 0x04034B50 or flags & 1 or compression != 8 or name_len + extra_len > 4096:
                raise IntakeError("Pinned public ZIP member header changed")
            metadata = _range(session, member["header_offset"] + 30, name_len + extra_len)
            if metadata[:name_len].decode("utf-8") != member["name"]:
                raise IntakeError("Pinned public ZIP member name changed")
            compressed = _range(session, member["header_offset"] + 30 + name_len + extra_len,
                                member["compressed_size"])
            decompressor = zlib.decompressobj(-15)
            value = decompressor.decompress(compressed, member["size"] + 1)
            if (not decompressor.eof or decompressor.unused_data or len(value) != member["size"]
                    or zlib.crc32(value) != member["crc"]
                    or hashlib.sha256(value).hexdigest() != member["sha256"]):
                raise IntakeError("Public sample member failed size, CRC or SHA-256 verification")
        fd, temporary_name = tempfile.mkstemp(prefix=".download-", dir=target_dir)
        temporary = Path(temporary_name)
        try:
            with os.fdopen(fd, "wb") as output:
                output.write(value)
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
        _progress(progress, (index + 1) / len(AMOS_MEMBERS), "Verified public AMOS member")
    return target_dir
