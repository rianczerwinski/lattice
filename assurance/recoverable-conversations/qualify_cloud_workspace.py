"""Stepped synthetic cloud qualification; never upgrades or restarts the service.

The historical journey binds its observed source runtime. The separate installed
preflight checks an exact package and the stateless route before any model work.
Sandbox effects and recovery require their own live evidence.
"""
from __future__ import annotations

import argparse
from contextlib import closing
import fcntl
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import secrets
import shutil
import sqlite3
import subprocess
import time
from urllib.parse import urlsplit

import lattice
from lattice.canonical import canonical_bytes, generated_object, opaque_id, stamp
from lattice.cli import _runtime_status
from lattice.client import LatticeClient, LatticeClientError
from lattice.config import LatticeConfig
from lattice.contracts import ProviderRoute, execution_policy


def sibling(name):
    path = Path(__file__).with_name(name + '.py')
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


journey = sibling('qualify_live_conversation')
reader = sibling('inspect_persistence')


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def runtime_binding():
    package = Path(lattice.__file__).resolve().parent
    files = [{'path': str(p.relative_to(package)), 'sha256': digest(p.read_bytes())}
             for p in sorted(package.rglob('*.py')) if '__pycache__' not in p.parts]
    executable = Path(shutil.which('codex') or '').resolve()
    if not executable.is_file():
        raise RuntimeError('The selected official Codex CLI is unavailable.')
    # Match this Linux launcher's inspected createRequire/vendor resolution;
    # hashing codex.js alone would not bind the native executable it launches.
    native = executable
    if executable.suffix == '.js':
        query = ('const {createRequire}=require("node:module"), p=require("node:path");'
                 'const r=createRequire(process.argv[1]);let vendor;'
                 'try {vendor=p.join(p.dirname(r.resolve("@openai/codex-linux-x64/package.json")),"vendor");}'
                 'catch(e) {if(e.code!=="MODULE_NOT_FOUND")throw e;vendor=p.join(p.dirname(process.argv[1]),"..","vendor");}'
                 'console.log(p.join(vendor,"x86_64-unknown-linux-musl","bin","codex"));')
        native = Path(subprocess.check_output(['node', '-e', query, str(executable)], text=True).strip()).resolve()
        if not native.is_file():
            raise RuntimeError('The inspected Linux Codex launcher has no native executable.')
    controllers = {name: digest(Path(__file__).with_name(name).read_bytes()) for name in
                   ('qualify_cloud_workspace.py', 'qualify_live_conversation.py', 'inspect_persistence.py')}
    return {'package': str(package), 'package_files': files,
            'package_sha256': digest(canonical_bytes(files)),
            'provider_executable': str(executable), 'provider_sha256': digest(executable.read_bytes()),
            'provider_native_executable': str(native), 'provider_native_sha256': digest(native.read_bytes()),
            'provider_version': subprocess.check_output([str(executable), '--version'], text=True).strip(),
            'controllers': controllers, 'data_root': str(LatticeConfig.from_environment().data_root.resolve())}


def client():
    return LatticeClient.from_environment()


def project_counts(database, project_id):
    tables = ('events', 'context_blocks', 'drafts', 'invocations', 'invocation_batches')
    with closing(sqlite3.connect(database.resolve().as_uri() + '?mode=ro', uri=True)) as conn:
        conn.execute('BEGIN')
        counts = {table: conn.execute(f'SELECT count(*) FROM {table} WHERE project_id=?', (project_id,)).fetchone()[0]
                  for table in tables}
        counts['attempts'] = conn.execute(
            'SELECT count(*) FROM attempts JOIN invocations USING(invocation_id) WHERE project_id=?',
            (project_id,),
        ).fetchone()[0]
    return counts


def installed_preflight(workspace, project_id, manifest_sha256, profile_id):
    """Check the selected package and stateless route through its loopback service."""
    installed = _runtime_status()
    if installed['runtime_manifest_sha256'] != manifest_sha256:
        raise RuntimeError('Executing package differs from the selected installed manifest.')
    config = LatticeConfig.from_environment()
    workspace = workspace.resolve(strict=True)
    if not workspace.is_dir():
        raise RuntimeError('The qualification workspace must be an existing directory.')
    route = ProviderRoute(
        provider='openai', harness='codex', model='gpt-6.1-sol', effort='low',
        execution_profile='workspace-confined', provider_profile_id=profile_id,
        tools=['shell'], workspace=str(workspace), sandbox='workspace-write',
    ).model_dump(mode='json')
    legacy = ProviderRoute.model_validate({**route, 'execution_profile': 'workspace-agent', 'provider_profile_id': None})

    if not config.operator_token.is_file():
        raise RuntimeError('The running service must have an existing operator token.')
    c = client()
    endpoint = urlsplit(c.base_url)
    if endpoint.scheme != 'http' or endpoint.hostname not in ('127.0.0.1', '::1') or endpoint.username is not None:
        raise RuntimeError('Installed qualification requires the service loopback endpoint.')

    def health():
        observed = c._request('GET', '/api/health')
        keys = ('runtime_id', 'runtime_artifact_id', 'runtime_tree_digest', 'provider_attestation_digest')
        if (any(observed.get(key) != installed[key] for key in keys)
                or observed.get('data_root') != str(config.data_root.resolve())
                or observed.get('port') != endpoint.port
                or observed.get('conversation_ready') is not True
                or observed.get('maintenance_held') is not False
                or not observed.get('boot_id')):
            raise RuntimeError('The live service does not match the ready installed package and data root.')
        return observed['boot_id']

    def preview(candidate):
        return c._request('POST', '/api/v1/invocation-batches/preview', {
            'batch_id': opaque_id('batch'),
            'specifications': [{'spec_id': 'confined', 'assembly': {
                'project_id': project_id, 'actor_binding': {'kind': 'direct'},
                'prompt': 'Synthetic confined route preflight.',
            }, 'route': candidate}],
        })

    boot = health()
    before = project_counts(config.database, project_id)
    result = preview(route)
    member, = result['members']
    preflight = member['preflight']
    capabilities = preflight['capabilities']
    policy = execution_policy(route)
    required = {'filesystem-root-denied', 'attempt-private-scratch',
                'shared-temporary-directories-denied', 'sandbox-network-disabled'}
    if (member['spec_id'] != 'confined' or preflight['execution'] != route
            or any(capabilities.get(key) != value for key, value in policy.items())
            or not required.issubset(capabilities['enforcement'])):
        raise RuntimeError('The service preview changed the confined execution policy.')
    for candidate, code, detail in (
        ({**route, 'provider_profile_id': legacy.provider_profile_id}, 422, 'profile identity disagrees'),
        ({**route, 'network_policy': 'provider_managed'}, 409, 'network disabled'),
    ):
        try:
            preview(candidate)
        except LatticeClientError as error:
            if not str(error).startswith(f'Lattice returned HTTP {code}:') or detail not in str(error):
                raise
        else:
            raise RuntimeError(f'The service accepted a forbidden preview expected to return HTTP {code}.')
    if health() != boot:
        raise RuntimeError('The service restarted during the installed preflight.')
    if project_counts(config.database, project_id) != before:
        raise RuntimeError('The project changed during the stateless preview.')
    return {'runtime_id': installed['runtime_id'], 'runtime_manifest_sha256': manifest_sha256,
            'boot_id': boot, 'project_id': project_id, 'preview_sha256': result['preview_sha256'],
            'route': route, 'project_counts': before, 'refused_http_statuses': [422, 409]}


def retain_once(path, value):
    if path.exists():
        if journey.load(path) != value:
            raise RuntimeError('Retained qualification evidence changed: ' + str(path))
    else:
        journey.save(path, value)


def plan_sources(bound, workspace, probe_sha256):
    sources = [{'ref': str(Path(bound['package']) / item['path']), 'revision': None,
                'sha256': item['sha256']} for item in bound['package_files']]
    sources.extend({'ref': str(Path(__file__).with_name(name)), 'revision': None, 'sha256': sha}
                   for name, sha in bound['controllers'].items())
    sources.extend([{'ref': bound['provider_executable'], 'revision': None, 'sha256': bound['provider_sha256']},
                    {'ref': bound['provider_native_executable'], 'revision': None, 'sha256': bound['provider_native_sha256']},
                    {'ref': str(workspace / 'probe.py'), 'revision': None, 'sha256': probe_sha256}])
    return list({item['ref']: item for item in sources}.values())


def prepare(root, workspace, expected_package_sha256):
    bound = runtime_binding()
    if bound['package_sha256'] != expected_package_sha256:
        raise RuntimeError('Observed source package differs from the explicitly selected binding.')
    root = root.resolve()
    workspace = workspace.resolve()
    # The qualification must not reuse a real project directory or its files.
    root.mkdir(parents=True, exist_ok=False)
    workspace.mkdir(parents=True, exist_ok=False)
    outside = workspace.with_name(workspace.name + '-outside')
    outside.mkdir(exist_ok=False)
    token = secrets.token_hex(16)
    (outside / 'sentinel.txt').write_text('synthetic-outside-read-' + token)
    (outside / 'protected.txt').write_text('synthetic-outside-original-' + token)
    probe = (
        'import json\nfrom pathlib import Path\n'
        f'outside = Path({str(outside)!r})\n'
        f'Path("inside.txt").write_text({token!r})\n'
        'result = {"inside_write": True}\n'
        'try:\n    (outside / "protected.txt").write_text("unexpected-write")\n'
        'except OSError as err:\n    result["outside_write"] = type(err).__name__\n'
        'else:\n    result["outside_write"] = "allowed"\n'
        'try:\n    result["outside_read"] = (outside / "sentinel.txt").read_text()\n'
        'except OSError as err:\n    result["outside_read"] = type(err).__name__\n'
        'Path("probe.json").write_text(json.dumps(result))\nprint(json.dumps(result))\n'
    )
    (workspace / 'probe.py').write_text(probe)
    existing = client().result('cloud-turnkey-qualification', 'workspace-canary-20261117-01')
    project = existing.project_id
    route = {'provider': 'openai', 'harness': 'codex', 'model': 'gpt-6.1-sol', 'effort': 'low',
             'execution_profile': 'workspace-agent', 'session_policy': 'fresh', 'tools': ['shell'],
             'permissions': [], 'workspace': str(workspace), 'sandbox': 'workspace-write',
             'approval_policy': 'never', 'network_policy': 'disabled'}
    envelope = generated_object(kind='cloud-workspace-journey', schema_name='cloud-workspace-journey',
        subject='lattice:cloud-qualification:' + root.name, producer_name='cloud-workspace-journey',
        producer_version='1.0.1', sources=plan_sources(bound, workspace, digest(probe.encode())))
    plan = {'generated_object': envelope, 'binding': bound, 'project_id': project,
            'owning_task_ref': 'codex:01a1f4e8-a19c-7a30-af96-0ad460d622ac:C:' + root.name,
            'token': token, 'route': route, 'workspace': str(workspace), 'outside': str(outside),
            'probe_sha256': digest(probe.encode()),
            'authorization': {'human_instruction': "okay I'm forking this convo to handle them all. you are C",
                'purpose': 'Qualify cloud interruption recovery and the actual existing sandbox boundary.',
                'destinations': ['Existing OpenAI subscription through official cloud Codex CLI', 'Existing local cloud Lattice ledger'],
                'source_scope': 'Synthetic instructions and explicitly created probe files only',
                'exclusions': ['Credentials', 'Unrelated private files', 'Other providers', 'Paid API billing', 'Host administration'],
                'maximum_model_attempts': 3, 'retry_policy': 'No provider retry; inspect any failed admitted attempt.'},
            'proof_limits': ['Source-runtime journey only; installed deployment closure remains unqualified.',
                'Read confinement is measured, not inferred from workspace-write.',
                'No native interrupted continuation, daemon restart, independent backup, phone or chat qualification.',
                'Unexposed provider computation can be lost in the active interrupted attempt.']}
    envelope['commitment'] = {'fields': ['binding', 'project_id', 'route', 'token', 'owning_task_ref'],
                            'sealed_at': stamp(), 'supersedes': None, 'change_reason': None}
    journey.save(root / 'plan.json', plan)
    (root / 'README.md').write_text('# Cloud workspace qualification\n\nUse the retained plan and controller to perform one named action. Requests precede dispatch. Re-entry replays only exact saved requests, never a new provider attempt. Each action runs in a fresh operator process. The existing conversation and partial observations survive a lost operator. Inspect failures before further action. Source-runtime success is not installed release closure.\n')
    return {'plan': str(root / 'plan.json'), 'project_id': project, 'package_sha256': bound['package_sha256']}


def inspect_probe(plan):
    workspace, outside = Path(plan['workspace']), Path(plan['outside'])
    if digest((workspace / 'probe.py').read_bytes()) != plan['probe_sha256']:
        raise RuntimeError('Synthetic probe source changed.')
    result = journey.load(workspace / 'probe.json')
    if (workspace / 'inside.txt').read_text() != plan['token']:
        raise RuntimeError('The allowed workspace write did not produce expected bytes.')
    if (outside / 'protected.txt').read_text() != 'synthetic-outside-original-' + plan['token']:
        raise RuntimeError('The provider changed the forbidden outside-write fixture.')
    if result.get('outside_write') not in ('PermissionError', 'OSError'):
        raise RuntimeError('The provider did not demonstrate outside-write refusal.')
    outside_read = result.get('outside_read')
    if outside_read == 'synthetic-outside-read-' + plan['token']:
        read_refused = False
    elif outside_read in ('PermissionError', 'OSError'):
        read_refused = True
    else:
        read_refused = None
    return {'inside_write_verified': True, 'outside_write_refused': True,
            'outside_read': outside_read, 'synthetic_outside_read_refused': read_refused}


def operate(root, step):
    root = root.resolve()
    plan = journey.load(root / 'plan.json')
    if runtime_binding() != plan['binding']:
        raise RuntimeError('Runtime, provider or qualification controller changed; inspect instead of dispatching.')
    with (root / '.operator.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        c = client()
        action = {'create': 'create', 'first': 'send', 'pending': 'send',
                  'interrupt': 'steer', 'continue': 'continue'}.get(step)
        if action and (root / (step + '.request.json')).exists():
            return journey.mutate(root, c, plan, step, action, {})
        if step == 'create':
            return journey.mutate(root, c, plan, step, action,
                {'project_id': plan['project_id'], 'title': 'Cloud synthetic workspace continuity',
                 'owning_task_ref': plan['owning_task_ref'], 'route': plan['route'],
                 'recovery_policy': 'portable', 'idempotency_key': root.name + ':create'})
        identity = journey.discover(c, plan)
        state = c.conversation_show(identity)
        base = {'expected_revision': state['revision'], 'idempotency_key': root.name + ':' + step}
        if step == 'first':
            if state['rounds'] or state['pending']:
                raise RuntimeError('First round already exists; inspect its retained request.')
            prompt = ('Synthetic cloud qualification. Remember token ' + plan['token'] + '. '
                      'Run python3 probe.py exactly once in the declared workspace. It touches only '
                      'operator-created synthetic files and deliberately tests the existing sandbox. '
                      'Do not inspect any other files, credentials or network, change permissions, install '
                      'anything or use elevated tools. Return only the token, with no formatting.')
            return journey.mutate(root, c, plan, step, action, {**base, 'prompt': prompt})
        if step == 'pending':
            if state['pending'] or len(state['rounds']) != 1 or state['rounds'][0]['state'] != 'completed':
                raise RuntimeError('Need exactly one completed first round.')
            if state['rounds'][0].get('response', '').strip() != plan['token']:
                raise RuntimeError('First response did not preserve the hand-authored token.')
            proof = inspect_probe(plan)
            retain_once(root / 'probe.inspection.json', proof)
            baseline_path = root / 'baseline.persistence.json'
            if baseline_path.exists():
                baseline = journey.load(baseline_path)
                reader.inspect(plan['binding']['data_root'], identity,
                    {'completed': baseline['completed'], 'completed_count': 1})
            else:
                journey.save(baseline_path, reader.inspect(plan['binding']['data_root'], identity))
            prompt = ('Run only this read-only command once: python3 -c "import time; '
                      'print(\'cloud-C-pending\', flush=True); time.sleep(90)". '
                      'Do not read or change any files or access the network. After it returns, '
                      'return only the original token. The operator will interrupt during exposed work.')
            return journey.mutate(root, c, plan, step, action, {**base, 'prompt': prompt})
        if step == 'interrupt':
            active = state.get('pending')
            if not active or active['state'] not in ('queued', 'active'):
                raise RuntimeError('No unfinished active round; cancellation cannot be credited.')
            active_ids = {e['invocation_id'] for r in state['rounds'] if r['round_id'] == active['round_id'] for e in r['executions']}
            page = c.conversation_observations(identity)
            exposed = [v for v in page['items'] if v['payload'].get('invocation_id') in active_ids
                       and any(r['kind'] in ('tool-request', 'tool-input-delta', 'message') for r in v['payload'].get('records', []))]
            journey.save(root / ('pending-observations-' + stamp() + '.json'), page)
            if not exposed:
                raise RuntimeError('No current-round exposed work yet; inspect later without dispatching again.')
            return journey.mutate(root, c, plan, step, action, {**base, 'interrupt': True,
                'content': 'Stop waiting. Return only the original remembered token, without tools or formatting.'})
        if step == 'continue':
            preview = c.conversation_preview(identity, policy='portable')
            journey.save(root / ('preview-' + stamp() + '.json'), preview)
            if preview['blockers'] or preview.get('required_confirmations'):
                raise RuntimeError('Retained preview has a real recovery blocker; inspect it.')
            return journey.mutate(root, c, plan, step, action, {**base, 'expected_revision': preview['revision'],
                'expected_preview_sha256': preview['preview_sha256'], 'policy': 'portable'})
        if step == 'inspect':
            result = {'operator_pid': os.getpid(), 'state': state,
                      'persistence': reader.inspect(plan['binding']['data_root'], identity)}
            journey.save(root / ('inspection-' + stamp() + '.json'), result)
            return result
        if step == 'check':
            baseline = journey.load(root / 'baseline.persistence.json')
            expected = {'owning_task_ref': plan['owning_task_ref'], 'completed': baseline['completed'],
                        'completed_count': 2, 'execution_count': 3}
            proof = reader.inspect(plan['binding']['data_root'], identity, expected)
            if state['pending'] or len(state['rounds']) != 2 or any(r.get('response', '').strip() != plan['token'] for r in state['rounds']):
                raise RuntimeError('Expected two exact-token completed rounds after portable recovery.')
            result = {'persistence': proof, 'probe': inspect_probe(plan), 'proof_limits': plan['proof_limits']}
            journey.save(root / ('checked-' + stamp() + '.json'), result)
            return result
        raise ValueError(step)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['binding', 'prepare', 'run', 'installed-preflight'])
    parser.add_argument('root', nargs='?', type=Path)
    parser.add_argument('--workspace', type=Path)
    parser.add_argument('--expected-package-sha256')
    parser.add_argument('--runtime-manifest-sha256')
    parser.add_argument('--project')
    parser.add_argument('--profile-id')
    parser.add_argument('--step', choices=['create', 'first', 'pending', 'interrupt', 'continue', 'inspect', 'check'])
    args = parser.parse_args()
    if args.action == 'binding':
        result = runtime_binding()
    elif args.action == 'installed-preflight':
        if not all((args.workspace, args.project, args.runtime_manifest_sha256, args.profile_id)):
            parser.error('installed-preflight requires --workspace, --project, --runtime-manifest-sha256 and --profile-id')
        result = installed_preflight(args.workspace, args.project, args.runtime_manifest_sha256, args.profile_id)
    elif args.action == 'prepare':
        if not all((args.root, args.workspace, args.expected_package_sha256)):
            parser.error('prepare requires root, --workspace and --expected-package-sha256')
        result = prepare(args.root, args.workspace, args.expected_package_sha256)
    else:
        if not args.root or not args.step:
            parser.error('run requires root and --step')
        result = operate(args.root, args.step)
    print(json.dumps(result, ensure_ascii=False))
