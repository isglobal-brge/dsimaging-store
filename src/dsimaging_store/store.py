"""Optional Compose project generation using the same installable manager tool."""
from __future__ import annotations
import json, re, secrets, shutil, subprocess, threading
from contextlib import contextmanager
from dataclasses import dataclass, asdict
from functools import wraps
from pathlib import Path
from filelock import FileLock
from .s3 import create_client
DEFAULT_CONTROLLER_IMAGE = "dsimaging-store:local"

@dataclass
class StoreConfig:
    path: str
    endpoint: str
    controller_url: str
    controller_token: str
    webhook_token: str
    bucket: str
    access_key: str
    secret_key: str
    s3_port: int
    console_port: int
    controller_port: int

    def to_dict(self):
        data = asdict(self)
        for key in ('access_key', 'secret_key', 'controller_token', 'webhook_token'):
            data.pop(key, None)
        data['credentials'] = 'configured' if self.access_key and self.secret_key else 'missing'
        return data

_PROJECT_LOCK_STATE = threading.local()


@contextmanager
def store_project_lock(path: str | Path):
    """Serialize lifecycle operations for one canonical store path."""
    root = Path(path).expanduser().resolve()
    root.parent.mkdir(parents=True, exist_ok=True)
    lock_path = str(root.parent / f".{root.name}.dsimaging-store.lock")
    held = getattr(_PROJECT_LOCK_STATE, "paths", set())
    if lock_path in held:
        yield root
        return
    with FileLock(lock_path, mode=0o600):
        held = set(held)
        held.add(lock_path)
        _PROJECT_LOCK_STATE.paths = held
        try:
            yield root
        finally:
            held.remove(lock_path)
            _PROJECT_LOCK_STATE.paths = held


def _with_store_project_lock(function):
    @wraps(function)
    def locked(dest, *args, **kwargs):
        with store_project_lock(dest):
            return function(dest, *args, **kwargs)
    return locked


@_with_store_project_lock
def init_store(dest, *, force=False, controller_image=DEFAULT_CONTROLLER_IMAGE,
               store_source=None, access_key=None, secret_key=None, bucket='imaging-data',
               s3_port=9000, console_port=8501, controller_port=8080,
               reconcile_interval=300, controller_token=None, webhook_token=None):
    root = Path(dest).expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    if (root / '.env').exists() and not force:
        raise FileExistsError('Store exists; explicitly use --force to regenerate its deployment files')
    previous = _read_env(root / '.env')
    values = {
        'DSIMAGING_ACCESS_KEY': access_key or previous.get('DSIMAGING_ACCESS_KEY') or 'dsimg' + secrets.token_hex(16),
        'DSIMAGING_SECRET_KEY': secret_key or previous.get('DSIMAGING_SECRET_KEY') or secrets.token_urlsafe(32),
        'DSIMAGING_CONTROLLER_TOKEN': controller_token or previous.get('DSIMAGING_CONTROLLER_TOKEN') or secrets.token_urlsafe(32),
        'DSIMAGING_WEBHOOK_TOKEN': webhook_token or previous.get('DSIMAGING_WEBHOOK_TOKEN') or secrets.token_urlsafe(32),
        'S3_PORT': str(s3_port), 'UI_PORT': str(console_port), 'CONTROLLER_PORT': str(controller_port),
        'BUCKET_NAME': bucket, 'DSIMAGING_IMAGE': controller_image,
        'RECONCILE_INTERVAL_SECONDS': str(reconcile_interval),
    }
    for key, value in values.items():
        _safe_env_value(key, value)
    if not re.fullmatch(r'[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', bucket):
        raise ValueError('bucket must be a canonical S3 bucket name')
    if any(isinstance(p, bool) or not isinstance(p, int) or not 1 <= p <= 65535 for p in (s3_port, console_port, controller_port)):
        raise ValueError('service port must be an integer between 1 and 65535')
    if len({s3_port, console_port, controller_port}) != 3:
        raise ValueError('store service ports must be distinct')
    compose = COMPOSE_TEMPLATE
    if store_source:
        import yaml
        source = Path(store_source).expanduser().resolve()
        if not (source / 'pyproject.toml').is_file():
            source = source.parent / 'dsimaging-store'
        if not (source / 'pyproject.toml').is_file() or not (source / 'Dockerfile').is_file():
            raise ValueError('store source requires the unified admin checkout with pyproject.toml and Dockerfile')
        project = yaml.safe_load(compose)
        project['services']['manager']['build'] = {'context': str(source)}
        compose = yaml.safe_dump(project, sort_keys=False)
    env = root / '.env'
    env.touch(mode=0o600, exist_ok=True)
    env.chmod(0o600)
    env.write_text(''.join(f'{k}={v}\n' for k,v in values.items()))
    (root / 'docker-compose.yml').write_text(compose)
    return load_store_config(root)


def load_store_config(path):
    root = Path(path).expanduser().resolve()
    for name in ('.env', 'docker-compose.yml'):
        if (root / name).is_symlink():
            raise ValueError(f'{name} is a symbolic link')
        if not (root / name).is_file():
            raise ValueError(f'not a dsimaging-store project: complete generated docker-compose.yml/.env required; {name} missing or unsafe')
    env = _read_env(root / '.env')
    needed = ['DSIMAGING_ACCESS_KEY','DSIMAGING_SECRET_KEY','DSIMAGING_CONTROLLER_TOKEN','DSIMAGING_WEBHOOK_TOKEN','S3_PORT','UI_PORT','CONTROLLER_PORT','BUCKET_NAME']
    missing = [k for k in needed if not env.get(k)]
    if missing:
        raise ValueError('missing required generated value(s): ' + ', '.join(missing))
    ports = []
    for key in ('S3_PORT', 'UI_PORT', 'CONTROLLER_PORT'):
        try:
            ports.append(int(env[key]))
        except ValueError as exc:
            raise ValueError(f'{key} must be an integer port') from exc
    if any(not 1 <= port <= 65535 for port in ports):
        raise ValueError('invalid port')
    return StoreConfig(str(root), f'http://127.0.0.1:{ports[0]}',
        f'http://127.0.0.1:{ports[2]}', env['DSIMAGING_CONTROLLER_TOKEN'],
        env['DSIMAGING_WEBHOOK_TOKEN'],env['BUCKET_NAME'],env['DSIMAGING_ACCESS_KEY'],
        env['DSIMAGING_SECRET_KEY'],*ports)


@_with_store_project_lock
def compose_up(path: str, build: bool = True) -> str:
    cmd = _compose_cmd(path) + ["up", "-d"]
    if build:
        cmd.append("--build")
    return _run(cmd, cwd=path)


@_with_store_project_lock
def compose_down(path: str, volumes: bool = False) -> str:
    cmd = _compose_cmd(path) + ["down"]
    if volumes:
        cmd.append("-v")
    return _run(cmd, cwd=path)


def compose_ps(path: str) -> str:
    return _run(_compose_cmd(path) + ["ps"], cwd=path)


def compose_ps_json(path: str) -> str:
    return _run(_compose_cmd(path) + ["ps", "--format", "json"], cwd=path)


def compose_logs(path: str, service: str | None = None, tail: int = 100) -> str:
    cmd = _compose_cmd(path) + ["logs", "--tail", str(tail)]
    if service:
        cmd.append(service)
    return _run(cmd, cwd=path)


def store_doctor(path):
    cfg = load_store_config(path)
    result = {'store': cfg.to_dict(), 's3': {}, 'controller': {'required': False}, 'docker': {}}
    try:
        result['docker'] = {'ok': True, 'ps': compose_ps(path)}
        s3 = create_client(cfg.endpoint, cfg.access_key, cfg.secret_key)
        s3.head_bucket(Bucket=cfg.bucket)
        result['s3'] = {'ok': True, 'versioning': s3.get_bucket_versioning(Bucket=cfg.bucket).get('Status', 'Disabled')}
    except Exception as exc:
        result['s3'] = {'ok': False, 'error': str(exc)}
    result['ok'] = result['s3'].get('ok', False)
    return result


def _compose_cmd(path: str) -> list[str]:
    if not shutil.which("docker"):
        raise RuntimeError("docker command not found")
    root = Path(path).expanduser().resolve()
    return ["docker", "compose", "--project-directory", str(root)]


def check_compose_prerequisites() -> None:
    """Fail before project generation when Docker Compose is unavailable."""
    if not shutil.which("docker"):
        raise RuntimeError("docker command not found")
    proc = subprocess.run(
        ["docker", "compose", "version"],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            proc.stdout.strip() or "docker compose is not available")


def _run(cmd: list[str], cwd: str) -> str:
    proc = subprocess.run(
        cmd,
        cwd=str(Path(cwd).expanduser().resolve()),
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(proc.stdout.strip() or f"command failed: {' '.join(cmd)}")
    return proc.stdout.rstrip()


def _safe_env_value(name: str, value: str, *, min_length: int = 1) -> str:
    """Validate an unquoted Compose dotenv value before writing it."""
    if (not isinstance(value, str) or len(value) < min_length or
            len(value.encode("utf-8")) > 2048 or value.strip() != value or
            not re.fullmatch(r"[A-Za-z0-9._~:/+@=-]+", value)):
        raise ValueError(f"{name} contains characters unsafe for a Compose .env file")
    return value


def _read_env(path: Path) -> dict[str, str]:
    values = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


COMPOSE_TEMPLATE = """services:
  manager:
    image: ${DSIMAGING_IMAGE:-dsimaging-store:local}
    command: [start, --home, /state, --host, 0.0.0.0, --no-browser]
    ports: ["127.0.0.1:${UI_PORT:-8501}:8501"]
    volumes: ["manager-state:/state"]
    restart: unless-stopped
  s3:
    image: ${DSIMAGING_IMAGE:-dsimaging-store:local}
    command: [bundled, run, --root, /state, --host, 0.0.0.0, --port, "9000", --bucket, "${BUCKET_NAME:-imaging-data}"]
    environment:
      DSIMAGING_ACCESS_KEY: ${DSIMAGING_ACCESS_KEY:?required}
      DSIMAGING_SECRET_KEY: ${DSIMAGING_SECRET_KEY:?required}
    ports: ["127.0.0.1:${S3_PORT:-9000}:9000"]
    volumes: ["s3-state:/state"]
    restart: unless-stopped
  watcher:
    profiles: [watch]
    image: ${DSIMAGING_IMAGE:-dsimaging-store:local}
    command: [serve, --host, 0.0.0.0]
    environment:
      DSIMAGING_S3_ENDPOINT: http://s3:9000
      DSIMAGING_ACCESS_KEY: ${DSIMAGING_ACCESS_KEY:?required}
      DSIMAGING_SECRET_KEY: ${DSIMAGING_SECRET_KEY:?required}
      BUCKET_NAME: ${BUCKET_NAME:-imaging-data}
      DSIMAGING_CONTROLLER_TOKEN: ${DSIMAGING_CONTROLLER_TOKEN:?required}
      DSIMAGING_WEBHOOK_TOKEN: ${DSIMAGING_WEBHOOK_TOKEN:?required}
    ports: ["127.0.0.1:${CONTROLLER_PORT:-8080}:8080"]
volumes:
  manager-state:
  s3-state:
"""
