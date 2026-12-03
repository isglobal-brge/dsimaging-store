"""One-command manager, explicit jobs and optional pipeline services."""
from __future__ import annotations
import json
import os
import signal
import sys
import time
from pathlib import Path
import click


def emit(value):
    click.echo(json.dumps(value, indent=2, default=str))


@click.group(invoke_without_command=True)
@click.option('--home', type=click.Path(path_type=Path), default=None, help='Private manager state directory')
@click.pass_context
def main(ctx, home):
    """Manage imaging collections. Start opens the local first-run wizard."""
    ctx.ensure_object(dict)
    ctx.obj['home'] = (home or Path(os.environ.get('DSIMAGING_HOME', '~/.local/share/dsimaging'))).expanduser().resolve()
    if ctx.invoked_subcommand is None:
        ctx.invoke(start)


@main.command()
@click.option('--home', 'start_home', type=click.Path(path_type=Path), default=None)
@click.option('--port', default=8501, type=click.IntRange(1024, 65535))
@click.option('--host', default='127.0.0.1')
@click.option('--open-browser/--no-browser', default=True)
@click.pass_context
def start(ctx, start_home, port, host, open_browser):
    """Open the UI; a local folder works without a server or controller."""
    from .ui import launch_ui
    home = (start_home or ctx.obj['home']).expanduser().resolve()
    home.mkdir(parents=True, mode=0o700, exist_ok=True)
    home.chmod(0o700)
    launch_ui(host=host, port=port, open_browser=open_browser, environment={'DSIMAGING_HOME': str(home)})


def store(ctx):
    from .collection import CollectionStore
    from .manager import load_profile
    config = load_profile(ctx.obj['home'])
    if not config:
        config = {'backend': 'filesystem', 'root': str(ctx.obj['home'] / 'collections')}
    return CollectionStore(config)


@main.command()
@click.argument('collection_id')
@click.argument('assets', type=click.Path(exists=True, path_type=Path))
@click.option('--idempotency-key', required=True)
@click.option('--expected-revision', default=None)
@click.pass_context
def finalize(ctx, collection_id, assets, idempotency_key, expected_revision):
    """Release a reviewed asset descriptor JSON; retry safely with the same key."""
    collection = store(ctx)
    collection.create_collection(collection_id)
    options = {} if expected_revision is None else {'expected_revision': expected_revision}
    emit(collection.finalize(collection_id, json.loads(assets.read_text()), idempotency_key,
                             **options))


@main.command('resource')
@click.argument('collection_id')
@click.option('--target', type=click.Choice(['opal', 'armadillo']), default='opal')
@click.option('--project', default=None, help='DataSHIELD project')
@click.option('--resource-name', default=None)
@click.option('--resource-endpoint', default=None, help='S3 endpoint reachable from compute; empty uses AWS endpoint rules')
@click.option('--armadillo-url', default='https://armadillo.example.org')
@click.option('--identity', default=None, envvar='DSIMAGING_RESOURCE_ACCESS_KEY', help='Dedicated reader identity; prefer the environment variable')
@click.option('--secret', default=None, envvar='DSIMAGING_RESOURCE_SECRET_KEY', help='Reader secret or credential JSON; prefer the environment variable')
@click.pass_context
def resource(ctx, collection_id, target, **kwargs):
    """Print private dsImaging 0.7.0 resource settings, including reader credentials.

    Protect redirected output (for example with umask 077). Never share it with analysts.
    """
    emit(store(ctx).resource_settings(collection_id, target=target,
                                    **{key: value for key, value in kwargs.items() if value is not None}))


@main.command()
@click.argument('collection_id', required=False)
@click.pass_context
def repair(ctx, collection_id):
    """Verify released inventories and recover durable pending jobs."""
    emit(store(ctx).repair(collection_id))


@main.command('import-s3')
@click.argument('collection_id')
@click.option('--source-config', required=True, type=click.Path(exists=True, path_type=Path))
@click.option('--prefix', required=True)
@click.option('--idempotency-key', required=True)
@click.option('--reviewed-source', is_flag=True, help='Assert this source was de-identified and patient mappings reviewed before migration')
@click.pass_context
def import_s3(ctx, collection_id, source_config, prefix, idempotency_key, reviewed_source):
    """Import any S3 provider into immutable layout with byte verification."""
    config = json.loads(source_config.read_text())
    if reviewed_source:
        config['deidentification_review'] = 'approved'
    emit(store(ctx).import_s3(collection_id, config, prefix=prefix,
                             patient_map=config.get('patient_map'), idempotency_key=idempotency_key))


@main.command()
@click.option('--interval', type=click.IntRange(5, 86400), default=300)
@click.option('--once', is_flag=True)
@click.pass_context
def watch(ctx, interval, once):
    """Optional periodic repair. Explicit finalize remains the normal path."""
    while True:
        emit(store(ctx).repair())
        if once:
            return
        time.sleep(interval)


@main.command()
@click.option('--host', default='127.0.0.1')
@click.option('--port', default=8080, type=click.IntRange(1024, 65535))
def serve(host, port):
    """Optional authenticated webhook/SQS watcher for direct S3 pipelines.

    Set DSIMAGING_S3_ENDPOINT, DSIMAGING_ACCESS_KEY/SECRET_KEY,
    BUCKET_NAME and DSIMAGING_CONTROLLER_TOKEN/WEBHOOK_TOKEN.
    """
    os.environ['DSIMAGING_CONTROLLER_HOST'] = host
    os.environ['PORT'] = str(port)
    from . import watcher
    watcher.main()


@main.group('bundled')
def bundled_group():
    """Install and manage the optional local S3 binary."""


@bundled_group.command('install')
@click.option('--root', required=True, type=click.Path(path_type=Path))
def bundled_install(root):
    from . import bundled
    emit({'binary': bundled.install(root), 'version': bundled.VERSION})


@bundled_group.command('start')
@click.option('--root', required=True, type=click.Path(path_type=Path))
@click.option('--port', default=19010, type=click.IntRange(1024, 65534))
@click.option('--bucket', default='imaging-data')
@click.pass_context
def bundled_start(ctx, root, port, bucket):
    from . import bundled
    from .manager import save_profile
    config = bundled.start(root, port=port, bucket=bucket)
    save_profile(ctx.obj['home'], config)
    emit(bundled.status(root))


@bundled_group.command('run')
@click.option('--root', required=True, type=click.Path(path_type=Path))
@click.option('--port', default=19010, type=click.IntRange(1024, 65534))
@click.option('--host', default='127.0.0.1')
@click.option('--bucket', default='imaging-data')
def bundled_run(root, port, host, bucket):
    """Supervise bundled S3 in systemd/Compose/Apptainer (foreground)."""
    from . import bundled
    bundled.start(root, port=port, host=host, bucket=bucket)
    def finish(*_):
        bundled.stop(root)
        raise SystemExit(0)
    signal.signal(signal.SIGTERM, finish)
    signal.signal(signal.SIGINT, finish)
    try:
        while bundled.status(root)['running']:
            time.sleep(2)
    finally:
        bundled.stop(root)


@bundled_group.command('stop')
@click.option('--root', required=True, type=click.Path(path_type=Path))
def bundled_stop(root):
    from . import bundled
    emit(bundled.stop(root))


@bundled_group.command('status')
@click.option('--root', required=True, type=click.Path(path_type=Path))
def bundled_status(root):
    from . import bundled
    emit(bundled.status(root))


if __name__ == '__main__':
    main()
