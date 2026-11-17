"""Private native-reference adaptation; enclosing resource admission is external.

Restore and explicit continuation are separate operator actions. Native raw
materialization keeps the installed repository engine's own exact-retry state.
This module neither captures another backup nor resumes any restored pending work.
"""
from __future__ import annotations

import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess

import qualify_restore as base
from lattice.canonical import generated_object, strict_json_loads
from lattice.backup_operator import configuration
from lattice.backup_recovery import limits as recovery_limits
from lattice.contracts import ProviderRoute

Failure = base.RestoreQualificationFailure


def address(value: str) -> Path:
    path = Path(value).expanduser().absolute()
    if not Path(value).is_absolute() or path.resolve() != path:
        raise Failure(f"absolute unredirected path required: {value}")
    return path


def bound_file(binding: dict) -> Path:
    path = address(binding['path'])
    if base._sha256_file(path)[0] != binding['sha256']:
        raise Failure(f"input bytes differ: {path}")
    return path


def separate(paths: dict[str, Path]) -> None:
    for index, (name, path) in enumerate(paths.items()):
        for other, target in list(paths.items())[index + 1:]:
            if path == target or path.is_relative_to(target) or target.is_relative_to(path):
                raise Failure(f"destinations/custody must be separate: {name}, {other}")


def load_request(path: Path) -> tuple[dict, dict, dict]:
    request = strict_json_loads(path.read_bytes())
    if request.get('contract_version') != 'LatticeNativeRestoreQualificationRequest/1.0':
        raise Failure('unsupported private native request')
    if not re.fullmatch(r'restic:[0-9a-f]{64}', request['recovery_reference']):
        raise Failure('exact restic: root required; no path conversion or discovery')
    files = {name: bound_file(request[name]) for name in (
        'runtime_manifest', 'installed_lattice', 'operator_config', 'kit_manifest',
        'accepted_database', 'retirement_config')}
    expected_code = {str(Path(__file__).resolve()), str(Path(base.__file__).resolve())}
    if {str(bound_file(item)) for item in request['implementation']} != expected_code:
        raise Failure('request must bind both exact qualifier modules')
    runtime = strict_json_loads(files['runtime_manifest'].read_bytes())
    if runtime.get('contract_version') != 'LatticeInstalledRuntime/4.0':
        raise Failure('installed runtime contract differs')
    if base._runtime_lattice(files['runtime_manifest']) != files['installed_lattice']:
        raise Failure('installed executable differs from runtime')
    _, operator = configuration(files['operator_config'])
    backend = operator.get('backend', {})
    if backend.get('kind') != 'restic-online-v1':
        raise Failure('native request requires repository operator configuration')
    paths = {key: address(request[key]) for key in ('source_root', 'raw_root', 'restored_root', 'evidence_root')}
    paths.update({key: address(backend[key]) for key in ('repository', 'kit', 'control')})
    paths['runtime'] = files['runtime_manifest'].parent
    paths['raw_operation'] = paths['raw_root'].with_name('.' + paths['raw_root'].name + '.repository-restore')
    separate(paths)
    if address(operator['source']) != paths['source_root']:
        raise Failure('operator source differs')
    if files['kit_manifest'] != paths['kit'] / 'recovery.json':
        raise Failure('recovery kit identity differs')
    kit = strict_json_loads(files['kit_manifest'].read_bytes())
    if kit.get('contract_version') != 'LatticeRepositoryRecovery/1.0' or kit.get('repository_id') != request['repository_id']:
        raise Failure('recovery repository identity differs')
    # Read only public kit metadata. Authentication is left to the native CLI.
    _, retirement = configuration(files['retirement_config'])
    if (retirement['source'] != str(paths['restored_root'])
            or retirement.get('backend', {'kind': 'backup-v5'}) != {'kind': 'backup-v5'}
            or address(retirement['control_root']) != paths['evidence_root'] / 'retirement-control'):
        raise Failure('private service requires private directory-backend retirement configuration')
    accepted = files['accepted_database']
    if (accepted == paths['source_root'] / 'lattice.sqlite3'
            or accepted.is_relative_to(paths['raw_root']) or accepted.is_relative_to(paths['restored_root'])
            or Path(str(accepted) + '-wal').exists()):
        raise Failure('accepted history must be a separately sealed pre-capture database')
    continuation = request['continuation']
    route = ProviderRoute.model_validate(continuation['route'])
    if (route.provider != 'openai' or route.model != 'gpt-6.1-sol'
            or route.execution_profile != 'compiled-fresh' or route.tools or route.permissions
            or route.workspace is not None or route.sandbox != 'read-only'
            or route.approval_policy != 'never' or route.network_policy != 'disabled'):
        raise Failure('continuation must use the explicit subscription Sol portable read-only route')
    if not request['conversation_ids'] or not continuation['operation_key'] or not continuation['marker']:
        raise Failure('representative history and fixed continuation identity required')
    return request, files, runtime


def restore_command(request: dict, files: dict) -> list[str]:
    return [str(files['installed_lattice']), 'restore', request['recovery_reference'],
            '--runtime', str(files['runtime_manifest'].parent), '--operator-config', str(files['operator_config']),
            '--to', request['restored_root'], '--raw-to', request['raw_root'], '--json']


def require_native_receipt(value: dict, request: dict) -> None:
    boundary = value.get('recovery_boundary', {})
    validation = value.get('validation', {})
    materialization = value.get('materialization', {})
    if (value.get('source_snapshot') != request['recovery_reference']
            or value.get('destination') != request['restored_root']
            or value.get('raw_destination') != request['raw_root']
            or value.get('backend') != 'restic-online-v1'
            or value.get('repository_integrity', {}).get('state') != 'healthy'
            or value.get('lattice_detachment_verified') is not True
            or validation.get('restore_verified') is not True
            or boundary.get('path') != request['recovery_reference']
            or boundary.get('repository_snapshot') != request['recovery_reference'][7:]
            or boundary.get('repository_id') != request['repository_id']
            or value.get('artifact_id') != boundary.get('artifact_id')
            or not boundary.get('artifact_id')
            or materialization.get('phase') != 'complete'
            or materialization.get('snapshot') != request['recovery_reference'][7:]
            or materialization.get('destination') != request['raw_root']
            or value.get('continuation_policy') != 'detached-history-explicit-continuation-only'):
        raise Failure('native CLI receipt does not verify the exact requested detached restore')


def read_database(path: Path):
    return sqlite3.connect(path.resolve(strict=True).as_uri() + '?mode=ro', uri=True)


def compare_history(accepted: Path, restored: Path, request: dict) -> dict:
    """Compare original rows/CAS bytes directly, independently of restore receipts.

    Scope is the parent's selected representative conversations, including every
    completed round and all admitted observation events for their executions.
    Full recovery membership remains the existing historical verifier's claim.
    """
    counts = {'completed_rounds': 0, 'checkpoints': 0, 'observation_events': 0, 'observation_chunks': 0, 'input_chunks': 0}
    with closing(read_database(accepted)) as source, closing(read_database(restored / 'lattice.sqlite3')) as target:
        source.row_factory = target.row_factory = sqlite3.Row
        source.execute('BEGIN')
        target.execute('BEGIN')
        def equal(table, key, identity, row):
            actual = target.execute(f'SELECT * FROM {table} WHERE {key}=?', (identity,)).fetchone()
            if actual is None or dict(actual) != dict(row):
                raise Failure(f'original accepted history differs: {table}/{identity}')
        def blob(digest):
            if not isinstance(digest, str) or not re.fullmatch('[0-9a-f]{64}', digest):
                raise Failure('invalid accepted blob identity')
            if base._sha256_file(restored / 'blobs' / digest[:2] / digest)[0] != digest:
                raise Failure('original observation/response bytes differ')
        for conversation in request['conversation_ids']:
            rounds = source.execute("SELECT * FROM conversation_rounds WHERE conversation_id=? AND state='completed' ORDER BY ordinal", (conversation,))
            for row in rounds:
                equal('conversation_rounds', 'round_id', row['round_id'], row)
                checkpoint = source.execute('SELECT * FROM conversation_checkpoints WHERE checkpoint_id=?', (row['checkpoint_id'],)).fetchone()
                if checkpoint is None:
                    raise Failure('original completed round lacks checkpoint')
                equal('conversation_checkpoints', 'checkpoint_id', row['checkpoint_id'], checkpoint)
                response = source.execute('SELECT * FROM context_blocks WHERE block_id=?', (row['accepted_response_id'],)).fetchone()
                if response is None:
                    raise Failure('original completed round lacks response')
                equal('context_blocks', 'block_id', row['accepted_response_id'], response)
                blob(response['content_sha256'])
                counts['completed_rounds'] += 1
                counts['checkpoints'] += 1
            for event in source.execute("""SELECT DISTINCT e.* FROM conversation_rounds r
                JOIN conversation_executions x USING(round_id) JOIN attempts a USING(invocation_id)
                JOIN events e ON e.subject_type='attempt' AND e.subject_id=a.attempt_id
                WHERE r.conversation_id=? AND e.event_type LIKE 'attempt.%' ORDER BY e.seq""", (conversation,)):
                equal('events', 'seq', event['seq'], event)
                counts['observation_events'] += 1
                if event['event_type'] in {'attempt.chunk', 'attempt.input-admitted'}:
                    payload = strict_json_loads(event['payload_json'])
                    blob(payload['sha256'])
                    counts['observation_chunks' if event['event_type'] == 'attempt.chunk' else 'input_chunks'] += 1
        if not counts['completed_rounds'] or not counts['observation_chunks']:
            raise Failure('representative baseline must contain completed rounds and admitted observation chunks')
        parent = request['continuation']
        expected = source.execute('SELECT project_id,state,manifest_sha256 FROM invocations WHERE invocation_id=?', (parent['parent_id'],)).fetchone()
        actual = target.execute('SELECT project_id,state,manifest_sha256 FROM invocations WHERE invocation_id=?', (parent['parent_id'],)).fetchone()
        if (expected is None or actual is None or tuple(expected) != tuple(actual)
                or tuple(expected) != (parent['project_id'], 'succeeded', parent['parent_manifest_sha256'])):
            raise Failure('explicit continuation parent is not the original accepted invocation')
    return {**counts, 'accepted_history_compared': True}


def environment(request: dict, runtime: dict) -> dict:
    # Keep subscription CLI discovery without copying provider secrets or homes.
    allowed = {'HOME', 'USER', 'LOGNAME', 'PATH', 'TMPDIR', 'LANG', 'LC_ALL', 'SHELL'}
    return {**{key: value for key, value in os.environ.items() if key in allowed},
            'LATTICE_DATA_DIR': request['source_root'], 'LATTICE_RUNTIME_ID': runtime['runtime_id']}


def observation(value: dict, *, kind: str, paths: list[Path]) -> dict:
    sources = [{'ref': f'file:{path.resolve()}', 'sha256': base._sha256_file(path)[0], 'revision': None} for path in paths]
    return {'generated_object': generated_object(kind=kind, schema_name=kind,
            subject='lattice:private-native-restore-qualification', role='snapshot', sources=sources), **value}


def require_supervision(supervision, request_path, request, files):
    from lattice.restore_custody import inherited
    inherited(required=True)
    from lattice.restore_custody import validate_paths
    validate_paths([request[name] for name in ('evidence_root','raw_root','restored_root')])
    if supervision is None:
        raise Failure('native action requires attached shared guardian supervision')
    supervision.prepare(request_path, request, files)
    return supervision


def restore(request_path: Path, *, supervision=None) -> dict:
    request, files, runtime = load_request(request_path)
    supervision = require_supervision(supervision, request_path, request, files)
    evidence = address(request['evidence_root'])
    evidence.mkdir(parents=True, exist_ok=True, mode=0o700)
    receipt_path = evidence / 'native-restore-receipt.json'
    if receipt_path.exists() or (evidence / 'continuation-intent.json').exists():
        raise Failure('restore receipt already retained; inspect/reuse the completed boundary instead of replaying restore')
    command = restore_command(request, files)
    intent = evidence / 'restore-intent.json'
    binding = {'request_sha256': base._sha256_file(request_path)[0], 'command': command}
    if intent.exists():
        if strict_json_loads(intent.read_bytes()) != binding:
            raise Failure('pending restore request differs')
    else:
        base._write_private(intent, binding)
    value = supervision.run_json(command, environment=environment(request, runtime))
    # Even a refusal-worthy receipt survives for independent parent inspection.
    base._write_private(receipt_path, value)
    require_native_receipt(value, request)
    return verify_before_start(request_path, request, files, receipt_path, supervision=supervision)


def verify_before_start(request_path: Path, request: dict, files: dict, receipt_path: Path, *, supervision=None) -> dict:
    supervision = require_supervision(supervision, request_path, request, files)
    evidence = address(request['evidence_root'])
    if (evidence / 'continuation-intent.json').exists():
        raise Failure('continuation already attempted; inspect retained service/result before any action')
    intent = strict_json_loads((evidence / 'restore-intent.json').read_bytes())
    if intent != {'request_sha256': base._sha256_file(request_path)[0], 'command': restore_command(request, files)}:
        raise Failure('retained restore intent differs from exact request/command')
    value = strict_json_loads(receipt_path.read_bytes())
    require_native_receipt(value, request)
    rows, validation = recovery_limits(configuration(files['operator_config'])[1])
    publication = evidence / 'detached-publication.sqlite3'
    verification = base._verify_online_recovery(address(request['raw_root']), address(request['restored_root']),
        inventory_limits=rows, validation_limits=validation, operator_config=files['operator_config'],
        publication_database=publication if not publication.exists() else None)
    if (verification['capture'].get('capture_verified') is not True
            or verification['restore'].get('restore_verified') is not True
            or verification['capture']['snapshot_artifact_id'] != value['artifact_id']
            or verification['capture']['manifest_sha256'] != value['validation']['latest_source_manifest_sha256']):
        raise Failure('native receipt and independent raw/detached capture identities differ')
    # A prior interrupted verification may already have retained its publication
    # image. Validate that image rather than overwriting/re-copying it.
    from lattice.snapshot_verification import verify_historical_restore
    with closing(read_database(publication)) as db:
        db.execute('BEGIN')
        retained = verify_historical_restore(db, address(request['restored_root']) / 'blobs',
            pointer=(address(request['restored_root']) / 'acceptance/historical-restore.json').read_bytes(), limits=validation)
    if retained['destination_rows_sha256'] != verification['restore']['destination_rows_sha256']:
        raise Failure('retained publication database differs from verified destination')
    history = compare_history(files['accepted_database'], address(request['restored_root']), request)
    base._require_idle(address(request['restored_root']))
    result = observation({'request_sha256': base._sha256_file(request_path)[0],
        'native_receipt_sha256': base._sha256_file(receipt_path)[0], 'verification': verification,
        'history': history, 'continuation_dispatched': False}, kind='lattice-native-restore-preflight',
        paths=[request_path, receipt_path, publication, files['accepted_database'], Path(__file__), Path(base.__file__)])
    target = evidence / 'pre-continuation.json'
    if target.exists():
        previous = strict_json_loads(target.read_bytes())
        if (previous['request_sha256'] != result['request_sha256']
                or previous['native_receipt_sha256'] != result['native_receipt_sha256']
                or previous['verification']['restored_state_digest'] != verification['restored_state_digest']):
            raise Failure('retained pre-continuation binding differs')
    else:
        base._write_private(target, result)
    return result


def verify_child(root: Path, request: dict, child: dict) -> dict:
    """Read accepted ancestry and exact result bytes independently of the API."""
    with closing(read_database(root / 'lattice.sqlite3')) as db:
        row = db.execute('''SELECT i.project_id,i.state,i.manifest_json,i.manifest_sha256,
            i.route_json,d.parents_json,b.content_sha256 FROM invocations i
            JOIN drafts d USING(draft_id) JOIN context_blocks b ON b.block_id=i.output_block_id
            WHERE invocation_id=?''', (child['invocation_id'],)).fetchone()
        if row is None:
            raise Failure('continued child missing from independent ledger')
        project, state, manifest, manifest_sha, route, parents, output_sha = row
        ancestry = {segment.get('producing_invocation_id') for segment in strict_json_loads(manifest).get('segments', [])
                    if isinstance(segment, dict) and segment.get('plane') == 'ancestry'}
        if (project != request['continuation']['project_id'] or state != 'succeeded'
                or manifest_sha != child['manifest_sha256']
                or base.sha256_bytes(manifest.encode()) != manifest_sha
                or strict_json_loads(parents) != [request['continuation']['parent_id']]
                or request['continuation']['parent_id'] not in ancestry
                or ProviderRoute.model_validate(strict_json_loads(route)) != ProviderRoute.model_validate(request['continuation']['route'])):
            raise Failure('continued child independent ancestry/route/manifest differs')
        content = root / 'blobs' / output_sha[:2] / output_sha
        if base._sha256_file(content)[0] != output_sha or request['continuation']['marker'] not in content.read_text(encoding='utf-8'):
            raise Failure('continued child independent result identity/marker differs')
    return {**child, 'output_sha256': output_sha, 'independent_child_verified': True}


def private_server(request: dict, files: dict, runtime: dict, port: int, logs: Path, *, supervision):
    """Same isolated lifecycle, with explicit retirement settings on installed code."""
    python = files['runtime_manifest'].parent / '.venv/bin/python'
    script = '''import sys
from pathlib import Path
from dataclasses import replace
import uvicorn
from lattice import LatticeConfig
from lattice.server import create_app
config=replace(LatticeConfig.from_environment(),axisvi_root=None,retirement_configuration=Path(sys.argv[1]))
uvicorn.run(create_app(config),host="127.0.0.1",port=int(sys.argv[2]),log_level="warning",workers=1)
'''
    script = supervision.service_prefix() + script
    env = environment(request, runtime)
    env.update(LATTICE_DATA_DIR=request['restored_root'], LATTICE_PORT=str(port), LATTICE_HOST='127.0.0.1')
    with (logs / 'restored-service.stdout').open('xb') as stdout, (logs / 'restored-service.stderr').open('xb') as stderr:
        return supervision.start_server([str(python), '-I', '-B', '-c', script, str(files['retirement_config']), str(port)],
            env=env, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr)


def continue_restored(request_path: Path, *, timeout: float, supervision=None) -> dict:
    request, files, runtime = load_request(request_path)
    supervision = require_supervision(supervision, request_path, request, files)
    evidence = address(request['evidence_root'])
    preflight = evidence / 'pre-continuation.json'
    if not preflight.is_file() or strict_json_loads(preflight.read_bytes()).get('request_sha256') != base._sha256_file(request_path)[0]:
        raise Failure('matching retained pre-continuation verification required')
    # Re-evaluate the retained receipt, independent verifier, and original history
    # before any service startup can append. Never trust a green preflight alone.
    verify_before_start(request_path, request, files, evidence / 'native-restore-receipt.json', supervision=supervision)
    continuation = request['continuation']
    port = base._free_port()
    url = f'http://127.0.0.1:{port}'
    base._write_private(evidence / 'continuation-intent.json', {'request_sha256': base._sha256_file(request_path)[0],
        'continuation': continuation, 'base_url': url, 'timeout': timeout})
    supervision = require_supervision(supervision, request_path, request, files)
    process = private_server(request, files, runtime, port, evidence, supervision=supervision)
    base._write_private(evidence / 'service.json', {'pid': process.pid, 'base_url': url,
        'data_root': request['restored_root'], 'runtime': str(files['runtime_manifest'].parent),
        'retirement_configuration': request['retirement_config']})
    try:
        health = base._wait_health(url, timeout=timeout)
        root = address(request['restored_root'])
        base._require_ready(health, data_root=root, runtime_id=runtime['runtime_id'])
        client = base.LatticeClient(url, (root / 'operator-token').read_text().strip(), f'127.0.0.1:{port}')
        child = base._project_continuation(client, project_id=continuation['project_id'],
            operation_key=continuation['operation_key'], marker=continuation['marker'],
            parent_id=continuation['parent_id'], timeout=timeout, route=continuation['route'])
        # Persist the completed round before lifecycle/receipt construction.
        base._write_private(evidence / 'continuation-result.json', child)
        child = verify_child(root, request, child)
        base._write_private(evidence / 'continuation-independent.json', child)
        invocation = client._request('GET', f"/api/v1/invocations/{child['invocation_id']}")
        base._write_private(evidence / 'continuation-invocation.json', invocation)
        history = compare_history(files['accepted_database'], root, request)
        base._require_ready(base._wait_health(url, timeout=timeout), data_root=root, runtime_id=runtime['runtime_id'])
        base._require_idle(root)
        supervision.stop_server(process)
    except BaseException as error:
        raise Failure(f'isolated restored service requires inspection; do not relaunch: {evidence}') from error
    result = observation({'request_sha256': base._sha256_file(request_path)[0], 'restored_root': str(root),
        'recovery_reference': request['recovery_reference'], 'restored_service_boot_id': health['boot_id'],
        'child': child, 'history': history, 'qualification_scope': 'one explicit portable continuation'},
        kind='lattice-native-restore-continuation', paths=[request_path, preflight,
            evidence / 'native-restore-receipt.json', evidence / 'continuation-result.json',
            evidence / 'continuation-independent.json', evidence / 'continuation-invocation.json', Path(__file__), Path(base.__file__)])
    base._write_private(evidence / 'qualification.json', result)
    return result


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['native-restore', 'native-verify', 'native-continue'])
    parser.add_argument('--request', type=Path, required=True)
    parser.add_argument('--timeout', type=float, default=180)
    args = parser.parse_args(argv)
    request_path = args.request.resolve(strict=True)
    if args.action == 'native-restore':
        result = restore(request_path)
    elif args.action == 'native-verify':
        request, files, _ = load_request(request_path)
        result = verify_before_start(request_path, request, files, address(request['evidence_root']) / 'native-restore-receipt.json')
    else:
        result = continue_restored(request_path, timeout=args.timeout)
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
