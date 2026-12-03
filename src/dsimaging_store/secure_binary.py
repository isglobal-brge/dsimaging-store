"""Reproducible, bounded build of the managed S3 service with security fixes.

Upstream v1.11.0 archives contain Go 1.27.3 and x/crypto 0.58.0.  This
locally built derivative pins the upstream source, the fixed Go SDK, and the
complete dependency lockfiles.  Normal installs accept only the recorded
Linux/amd64 output hash.  No compiler or build cache survives installation.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import signal
import subprocess
import tarfile
import tempfile
import time
import urllib.request


_INPUTS = Path(__file__).with_name('_bundled')
_PINS = json.loads((_INPUTS / 'secure-build.json').read_text())
BUILD_ID = 'versity-1.11.0-dsimaging.1'
BINARY_SHA256 = _PINS['binary_sha256']
_TIMEOUT = 600
_DISK_LIMIT = 1300 * 1024 * 1024
_DOWNLOAD_LIMIT = 80 * 1024 * 1024


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def _download(url: str, destination: Path, expected: str, limit: int,
              deadline: float | None = None) -> None:
    if not url.startswith('https://'):
        raise ValueError('Build inputs must use HTTPS')
    size = 0
    digest = hashlib.sha256()
    request = urllib.request.Request(url, headers={'User-Agent': 'dsimaging-secure-builder/1'})
    with urllib.request.urlopen(request, timeout=30) as response, destination.open('xb') as output:
        if not response.url.startswith('https://'):
            raise RuntimeError('Build input redirected away from HTTPS')
        for chunk in iter(lambda: response.read(1024 * 1024), b''):
            if deadline is not None and time.monotonic() > deadline:
                raise RuntimeError('Managed S3 build exceeded its 600 second time limit')
            size += len(chunk)
            if size > limit:
                raise RuntimeError('Build input exceeds the download size limit')
            digest.update(chunk)
            output.write(chunk)
    if digest.hexdigest() != expected:
        raise RuntimeError('Build input SHA256 verification failed')


def _extract(archive: Path, destination: Path, limit: int) -> None:
    """Extract regular files/directories only; ignore archive ownership/modes."""
    total = 0
    with tarfile.open(archive, 'r:gz') as source:
        for member in source:
            path = Path(member.name)
            if path.is_absolute() or '..' in path.parts or not path.parts:
                raise RuntimeError('Unsafe path in build input archive')
            if not (member.isfile() or member.isdir()):
                raise RuntimeError('Links and special files are forbidden in build input archives')
            total += member.size
            if total > limit:
                raise RuntimeError('Build input exceeds the extraction size limit')
            target = destination / path
            if member.isdir():
                target.mkdir(parents=True, exist_ok=True)
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            stream = source.extractfile(member)
            if stream is None:
                raise RuntimeError('Unreadable file in build input archive')
            with stream, target.open('xb') as output:
                shutil.copyfileobj(stream, output)
            target.chmod(0o700 if member.mode & 0o111 else 0o600)


def _disk_usage(root: Path) -> int:
    total = 0
    for directory, _, filenames in os.walk(root):
        for filename in filenames:
            try:
                total += os.stat(os.path.join(directory, filename), follow_symlinks=False).st_size
            except FileNotFoundError:
                pass  # The compiler removes temporary files concurrently.
    return total


def _run(command: list[str], cwd: Path, env: dict[str, str], root: Path,
         deadline: float, metrics: dict) -> str:
    log = root / 'build-command.log'
    with log.open('wb') as stream:
        process = subprocess.Popen(command, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                                   stdout=stream, stderr=subprocess.STDOUT,
                                   start_new_session=True)
        try:
            while process.poll() is None:
                used = _disk_usage(root)
                metrics['peak_scratch_bytes'] = max(metrics.get('peak_scratch_bytes', 0), used)
                if used > _DISK_LIMIT:
                    raise RuntimeError('Managed S3 build exceeded its 1300 MiB scratch limit')
                if time.monotonic() > deadline:
                    raise RuntimeError('Managed S3 build exceeded its 600 second time limit')
                if log.stat().st_size > 16 * 1024 * 1024:
                    raise RuntimeError('Managed S3 build exceeded its diagnostic output limit')
                time.sleep(0.5)
        except BaseException:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait(timeout=10)
            raise
    output = log.read_text(errors='replace')
    if process.returncode:
        raise RuntimeError('Managed S3 build failed: ' + output[-5000:])
    return output


def _prepare(root: Path, pins: dict, deadline: float | None = None) -> tuple[Path, Path, dict[str, str]]:
    for kind in ('toolchain', 'source'):
        item = pins[kind]
        archive = root / (kind + '.tar.gz')
        _download(item['url'], archive, item['sha256'], _DOWNLOAD_LIMIT, deadline)
        _extract(archive, root, 350 * 1024 * 1024 if kind == 'toolchain' else 40 * 1024 * 1024)
        archive.unlink()
    source = root / pins['source']['directory']
    for name in ('go.mod', 'go.sum'):
        lockfile = _INPUTS / name
        if _sha256(lockfile) != pins['lockfiles'][name]:
            raise RuntimeError('Bundled Go dependency lockfile hash mismatch')
        shutil.copyfile(lockfile, source / name)
    compiler = root / 'go' / 'bin' / 'go'
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(('GO', 'CGO_'))}
    env.update(GOOS='linux', GOARCH='amd64', GOAMD64='v1', CGO_ENABLED='0',
               GOMAXPROCS='2', GOTOOLCHAIN='local', GOPROXY='https://proxy.golang.org',
               GOSUMDB='sum.golang.org', GOMODCACHE=str(root / 'gomodcache'),
               GOCACHE=str(root / 'gocache'), GOPATH=str(root / 'gopath'),
               GOROOT=str(root / 'go'), GOENV='off', GOWORK='off',
               TMPDIR=str(root / 'tmp'), TZ='UTC', LC_ALL='C')
    (root / 'tmp').mkdir()
    return source, compiler, env


def _compile(root: Path, source: Path, compiler: Path, env: dict[str, str],
             pins: dict, deadline: float, metrics: dict) -> Path:
    # Resolve/download the graph before compilation, verify extracted modules,
    # then remove redundant download archives. Keep ziphash/go.sum verification
    # records and all extracted sources; Go does not need the zip files to build.
    _run([str(compiler), 'list', '-mod=readonly', '-deps', './cmd/versitygw'],
         source, env, root, deadline, metrics)
    _run([str(compiler), 'mod', 'verify'], source, env, root, deadline, metrics)
    for archive in (root / 'gomodcache' / 'cache' / 'download').rglob('*.zip'):
        if archive.with_suffix('.ziphash').is_file():
            archive.unlink()
    output = root / 'versitygw'
    ldflags = ('-s -w -X=main.Build=' + pins['source']['commit'] +
               ' -X=main.BuildTime=' + pins['build_time'] +
               ' -X=main.Version=' + pins['version'])
    flags = ['-p=2', '-mod=readonly', '-trimpath', '-buildvcs=false', '-ldflags=' + ldflags]
    # A single large build retains temporary package archives while duplicating
    # them into GOCACHE. Compile dependencies in topological batches so each
    # command releases its work directory before the next batch. Sources and
    # checksum records stay untouched; the final link uses the resulting cache.
    dependencies = _run([str(compiler), 'list', '-mod=readonly', '-deps', './cmd/versitygw'],
                        source, env, root, deadline, metrics).splitlines()
    dependencies = [name for name in dependencies if name not in
                    ('unsafe', 'builtin', 'github.com/versity/versitygw/cmd/versitygw')]
    for offset in range(0, len(dependencies), 40):
        _run([str(compiler), 'build', *flags, *dependencies[offset:offset + 40]],
             source, env, root, deadline, metrics)
    _run([str(compiler), 'build', *flags, '-o', str(output), './cmd/versitygw'],
         source, env, root, deadline, metrics)
    return output


def build(destination: Path) -> dict:
    """Build and atomically install the exact pinned binary; return its receipt.

    The build requires outbound HTTPS to Go's official module proxy/checksum
    service, go.dev and GitHub, up to 1300 MiB of temporary disk and 600 seconds.
    It never uses the caller's Go installation, module cache or Go configuration.
    """
    if platform.system() != 'Linux' or platform.machine().lower() not in ('x86_64', 'amd64'):
        raise RuntimeError('The verified bundled S3 build supports Linux x86_64. '
                           'Use filesystem collections or your institution\'s S3 on this platform.')
    if len(BINARY_SHA256) != 64:
        raise RuntimeError('The bundled S3 output hash is not pinned')
    destination = Path(destination).resolve()
    destination.parent.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    metrics = {'peak_scratch_bytes': 0}
    with tempfile.TemporaryDirectory(prefix='.dsimaging-s3-build-', dir=destination.parent) as tmp:
        root = Path(tmp)
        source, compiler, env = _prepare(root, _PINS, started + _TIMEOUT)
        binary = _compile(root, source, compiler, env, _PINS, started + _TIMEOUT, metrics)
        if _sha256(binary) != BINARY_SHA256:
            raise RuntimeError('Rebuilt S3 binary SHA256 differs from the verified reproducible build')
        licenses = {}
        for name in ('LICENSE', 'NOTICE'):
            source_license = _INPUTS / name
            if _sha256(source_license) != _PINS['licenses'][name]:
                raise RuntimeError('Bundled upstream licence file hash mismatch')
            license_path = destination.with_name('VERSITY-' + name)
            temporary_license = root / ('VERSITY-' + name)
            shutil.copyfile(source_license, temporary_license)
            temporary_license.chmod(0o600)
            os.replace(temporary_license, license_path)
            licenses[name] = {'path': str(license_path), 'sha256': _PINS['licenses'][name]}
        binary.chmod(0o700)
        size = binary.stat().st_size
        os.replace(binary, destination)
    return {'build_id': BUILD_ID, 'binary_sha256': BINARY_SHA256,
            'binary_bytes': size, 'binary_path': str(destination),
            'source': _PINS['source'], 'toolchain': _PINS['toolchain'],
            'lockfiles': _PINS['lockfiles'], 'licenses': licenses, 'version': _PINS['version'],
            'build_time': _PINS['build_time'], 'elapsed_seconds': round(time.monotonic() - started, 3),
            **metrics}
