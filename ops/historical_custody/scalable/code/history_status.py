"""Derive current progress from exact receipts, retaining diagnostic history."""
import hashlib
import json
from pathlib import Path

STAGES = ('prepared', 'inventory', 'archive', 'validate', 'address-restoration-qualification', 'parent-retirement')


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def derive(work, state):
    work = Path(work)
    result = dict(state)
    completed = set(state.get('completed', [])) - {'inventory', 'archive', 'validate'}
    plan_hash = digest(work/'plan.json')
    for stage, name in (('inventory', 'inventory.json'), ('archive', 'archive.json'), ('validate', 'validation.json')):
        path = work/name
        if not path.exists():
            continue
        value = json.loads(path.read_bytes())
        if value.get('plan_sha256') != plan_hash:
            raise ValueError('status receipt plan binding differs: '+name)
        if stage in {'archive', 'validate'} and value.get('inventory_sha256') != digest(work/'inventory.json'):
            raise ValueError('status receipt inventory binding differs: '+name)
        if stage == 'validate':
            archive = json.loads((work/'archive.json').read_bytes())
            plan = json.loads((work/'plan.json').read_bytes())
            env = value.get('generated_object', {})
            if (value.get('archive_sha256') != digest(work/'archive.json')
                    or value.get('snapshot') != archive.get('snapshot')
                    or env.get('result') != 'pass' or env.get('role') != 'attestation'
                    or env.get('binding') != {'artifact_id': plan['generated_object']['artifact_id'], 'sha256': plan_hash}):
                raise ValueError('status validation receipt differs')
        completed.add(stage)
    result['completed'] = [s for s in STAGES if s in completed]
    result['remaining'] = [s for s in STAGES if s not in completed]
    # A completed operation's last sampled percentage is history, not current
    # work. Failures remain failures even when an earlier archive is admitted.
    if state.get('phase') in {'inventoried', 'archived', 'validated-original-preserved'}:
        if 'native_progress' in result:
            progress = result.pop('native_progress')
            if progress is not None:
                result['last_native_progress'] = progress
        result['native_state'] = 'idle'
        if 'native_final' not in result:
            # Legacy producer has immutable command/result/output evidence but
            # did not publish the terminal native event into its status file.
            records = sorted(work.glob('native-*-result.json'))
            if len(records) > 1024:
                raise ValueError('bounded historical native result collection exceeded')
            for path in reversed(records):
                native = json.loads(path.read_bytes())
                if not any(a in native.get('args', []) for a in ('backup', 'restore')):
                    continue
                output = path.with_name(path.name.removesuffix('-result.json')+'.jsonl')
                if 'native_final' in native:
                    result['native_final']=native['native_final']
                    result['native_result']=str(path)
                    break
                if output.stat().st_size > 16*1024**2:
                    raise ValueError('historical terminal native evidence exceeds status bound')
                result['native_final'] = final_native(native, output.read_text())
                result['native_result'] = str(path)
                break
    return result


def final_native(result, output):
    events = []
    for line in output.splitlines():
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue  # Raw native output remains retained by the caller.
        if isinstance(value, dict) and value.get('message_type') == 'summary':
            events.append(value)
    return {'state': 'failed' if result['exit'] or result.get('refusal') else 'complete',
            'diagnostic':result.get('refusal'), 'exit': result['exit'],
            'summary': events[-1] if events else None,
            'counters': 'native-final-summary' if events else 'not-reported'}
