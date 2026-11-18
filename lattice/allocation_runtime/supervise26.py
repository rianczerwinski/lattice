#!/usr/bin/env python3
"""One bounded command under runjob; no retry, environment dump, or cleanup."""
import argparse
import hashlib
import fcntl
import json
import math
import os
from pathlib import Path
import queue
import resource
import signal
import stat
import subprocess
import sys
import threading
import time

SUPPORT=Path(__file__).resolve().parent
from .group_observation17 import GroupMonitor, process_sample, FRESHNESS

from .accounting26 import storage_policy, enforce_fresh

GIB = 1024 ** 3


def save(path, value):
    temporary = path.with_name(path.name + '.next')
    with temporary.open('w') as stream:
        json.dump(value, stream, sort_keys=True, indent=2)
        stream.write('\n')
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def lexical(path):
    path = Path(os.path.abspath(path))
    for member in (path, *path.parents):
        if member.is_symlink():
            raise RuntimeError('symlink in monitored root: ' + str(member))
    return path


def measure(roots, check):
    """Original worker's net shared-volume basis; no payload traversal."""
    seen = set()
    rows = []
    for root in roots:
        check()
        ancestor = root
        while not ancestor.exists():
            ancestor = ancestor.parent
        volume = ancestor.stat().st_dev
        if volume in seen:
            continue
        seen.add(volume)
        fs = os.statvfs(ancestor)
        rows.append(dict(root=str(root), allocated_bytes=(fs.f_blocks-fs.f_bavail)*fs.f_frsize,
                         logical_bytes=None, members=None, volume=volume,
                         basis='net shared volume pressure; concurrent deletion can mask growth'))
    return rows



def lease_free(repository):
    fd = os.open(repository, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        os.close(fd)


def teardown(proc, repository, *, sample=process_sample, pause=time.sleep):
    """Pin a direct unreaped guardian through the LAST signal; then only observe.

    No poll/wait on this Popen is allowed before the final SIGKILL. Even an
    unexpectedly dead guardian retains its PID as our unreaped direct child.
    Thus neither a PID reuse nor a stale disk record can grant kill authority.
    """
    result = dict(termination=[], errors=[], remaining=None, lease_free=False)
    if proc is not None:
        for number in (signal.SIGTERM, signal.SIGKILL):
            try:
                os.killpg(proc.pid, number)
                result['termination'].append(signal.Signals(number).name)
            except ProcessLookupError:
                result['termination'].append(signal.Signals(number).name+':absent')
            except OSError as error:
                result['errors'].append(repr(error))
            if number == signal.SIGTERM:
                pause(5)
        try:
            result['guardian_returncode'] = proc.wait(timeout=2)
        except subprocess.TimeoutExpired as error:
            result['errors'].append(repr(error))
        # No more signals after reaping. A later numeric match can only cause
        # conservative uncertainty, never permission to signal an unrelated PID.
        try:
            deadline = time.monotonic()+2
            while True:
                rows = sample(proc.pid)
                result['remaining'] = rows
                if not rows or time.monotonic() >= deadline:
                    break
                pause(0.05)
        except Exception as error:
            result['errors'].append('final_native_liveness: '+repr(error))
    else:
        result['remaining'] = []
    # Applies on success, signal, timeout, resource refusal AND supervisor error.
    try:
        lease_free(repository)
        result['lease_free'] = True
    except Exception as error:
        result['errors'].append('final_repository_lease: '+repr(error))
    result['termination_uncertain'] = bool(result['errors'] or result['remaining'] or not result['lease_free'])
    return result


def control_paths(home):
    names=('supervision.json','samples.jsonl','latest.json','process.json','process-latest.json',
        'process-samples.jsonl','output.log','importer.json','importer-exit.json','interruption.json','teardown.json','result.json','supervisor.stacks')
    return [Path(home)/name for name in names]+[Path(home)/(name+'.next') for name in names if name.endswith('.json')]+[Path(home)/name for name in ('importer.next','importer-exit.next')]


def run(args):
    if signal.getsignal(signal.SIGCHLD) != signal.SIG_DFL:
        raise RuntimeError('guardian ownership requires default SIGCHLD and no external reaper')
    begin = time.monotonic()
    end = begin + args.seconds
    home = lexical(args.evidence)
    home.mkdir(mode=0o700, parents=True, exist_ok=False)
    temp = home/'temp'
    temp.mkdir(mode=0o700)
    roots = sorted(set([lexical(p) for p in args.root] + [home]), key=lambda p: len(p.parts))
    roots = [p for p in roots if not any(q != p and q in p.parents for q in roots)]
    for root in roots:
        if root.exists() and not root.is_dir():
            raise RuntimeError('monitored root is not a directory: ' + str(root))
    record = dict(command=args.command, cwd=str(lexical(args.cwd)), roots=[str(p) for p in roots],
                  target_record=str(args.target_record) if args.target_record else None,
                  target_parent=str(lexical(args.target_parent)) if args.target_parent else None,
                  wall_seconds=args.seconds, owned_storage_limit_bytes=args.bytes, rss_bytes=args.rss_bytes,
                  ownership_repository=str(args.ownership_repository),
                  free_floor_bytes=args.free_floor, admission_free_bytes=args.admit_free,
                  sample_seconds=args.interval, temp=str(temp),
                  process_observation='native owned-group; separate single flight',
                  rss_freshness_seconds=FRESHNESS,
                  supervisor_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  started_utc=time.strftime('%Y%m%dT%H%M%S', time.gmtime()),
                  mechanism='runjob supervisor; unreaped direct guardian pins importer/native foreground group' )
    save(home/'supervision.json', record)
    environment = dict(os.environ, TMPDIR=str(temp), PYTHONUNBUFFERED='1', PYTHONDONTWRITEBYTECODE='1')
    command = [v.replace('{SUPERVISION_RECORD}', str(home/'supervision.json')) for v in args.command]
    record['command'] = command
    save(home/'supervision.json', record)
    stop = threading.Event()
    initial = threading.Event()
    final_requested = threading.Event()
    events = queue.Queue(maxsize=2)
    state = dict(pgid=None)
    caught = dict(signal=None)
    proc = None
    owner_write = None
    cause = None
    monitor = None
    final_disk = False
    last_process_status = None

    def check():
        if stop.is_set():
            raise InterruptedError('sampling stopped')
        if time.monotonic() >= end:
            raise TimeoutError('wall deadline while sampling')

    last_policy_sample=[None];sampler_phase=['starting']

    def sampler():
        baseline = None
        baseline_target = 0
        target = None
        first = True
        try:
            with (home/'samples.jsonl').open('x', buffering=1) as samples:
                while not stop.is_set():
                    scan_start = time.monotonic()
                    check()
                    if args.target_record and args.target_record.exists():
                        if args.target_record.stat().st_size > 65536:
                            raise RuntimeError('target record exceeds 65536 bytes')
                        new_target = lexical(json.loads(args.target_record.read_bytes())['target'])
                        if new_target.parent != lexical(args.target_parent):
                            raise RuntimeError('target outside exact runtime parent')
                        if any(new_target == r or r in new_target.parents or new_target in r.parents for r in roots):
                            raise RuntimeError('target and private roots overlap')
                        if target is not None and new_target != target:
                            raise RuntimeError('runtime target identity changed')
                        target = new_target
                    rows = measure(roots + ([target] if target else []), check)
                    if baseline is None:
                        baseline = [r['allocated_bytes'] for r in rows[:len(roots)]]
                        baseline_target = rows[-1]['allocated_bytes'] if target else 0
                    bases = baseline + ([baseline_target] if target else [])
                    growth = sum(max(0, row['allocated_bytes']-base) for row, base in zip(rows, bases))
                    volumes = []
                    for root in roots + ([target] if target else []):
                        ancestor = root
                        while not ancestor.exists():
                            ancestor = ancestor.parent
                        fs = os.statvfs(ancestor)
                        volumes.append(dict(root=str(root), free_bytes=fs.f_bavail*fs.f_frsize))
                    sample = dict(elapsed_seconds=time.monotonic()-begin, scan_seconds=time.monotonic()-scan_start,
                                  roots=rows, net_volume_growth_bytes=growth, volumes=volumes,
                                  process_status=str(home/'process-latest.json'),
                                  supervisor_cpu_seconds=time.process_time(),
                                  supervisor_maxrss_native=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
                    samples.write(json.dumps(sample, sort_keys=True)+'\n')
                    samples.flush()
                    os.fsync(samples.fileno())
                    save(home/'latest.json', sample)
                    sampler_phase[0]='storage-policy'
                    # A slow completeness pass is separately scheduled. Fast
                    # safety continues until its post-exit generation is ready.
                    sample['owned_charged_bytes'] = storage_policy(args, state, growth=growth,
                        volumes=volumes, first=first, final=False)
                    # Measurement can promote a completion delta and change the
                    # generation. Test final readiness AFTER that measurement.
                    final_ready=final_requested.is_set() and storage_policy.final_ready()
                    if final_ready:storage_policy.verify_final(args)
                    save(home/'latest.json', sample)
                    last_policy_sample[0]=scan_start;sampler_phase[0]='published'
                    initial.set()
                    # This sample must begin after the command exited.
                    if final_ready and scan_start >= state.get('exited_at', math.inf):
                        events.put(('complete', None))
                        return
                    first = False
                    stop.wait(args.interval)
        except Exception as error:
            if not stop.is_set():
                events.put(('refusal', dict(type=type(error).__name__, message=str(error))))

    def interrupted(number, frame):
        caught['signal'] = signal.Signals(number).name

    prior = {s:signal.signal(s, interrupted) for s in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)}
    for path in control_paths(home):inventory.register(path)
    from .diagnostics22 import Diagnostics
    diagnostic=Diagnostics(home/'supervisor.stacks',lambda:dict(start=begin,last_safety=last_policy_sample[0],
        inventory=dict(inventory.status),phase=sampler_phase[0],cause=cause),timeout=5)
    diagnostic.__enter__()
    thread = threading.Thread(target=sampler, daemon=True)
    thread.start()
    child_exit = None
    termination = []
    termination_uncertain = False
    try:
        while True:
            if caught['signal']:
                cause = dict(kind='signal', signal=caught['signal'])
                break
            if time.monotonic() >= end:
                cause = dict(kind='wall_timeout', seconds=args.seconds)
                break
            try:
                kind, detail = events.get_nowait()
                if kind == 'refusal':
                    cause = dict(kind='resource_or_accounting_refusal', detail=detail)
                    break
                if kind == 'complete':
                    final_disk = True
            except queue.Empty:
                pass
            if initial.is_set() and proc is None:
                owner_read, owner_write = os.pipe()
                try:
                    with (home/'output.log').open('xb', buffering=0) as output:
                        proc = subprocess.Popen([sys.executable, '-I', '-B',
                            str(SUPPORT/'guardian10.py'), str(owner_read), str(home), *command],
                            cwd=args.cwd, env=environment, stdin=subprocess.DEVNULL,
                            stdout=output, stderr=subprocess.STDOUT, start_new_session=True,
                            pass_fds=(owner_read,))
                finally:
                    os.close(owner_read)
                state['pgid'] = proc.pid
                state['launched_at'] = time.monotonic()
                monitor = GroupMonitor(proc.pid, time.monotonic(), args.rss_bytes, cadence=args.interval)
                save(home/'process.json', dict(pid=proc.pid, pgid=proc.pid, command=command,
                    ownership='unreaped direct guardian; never signal from persisted identity alone'))
            # Never poll the guardian: that could reap/release the group identity.
            exited = home/'importer-exit.json'
            if proc is not None and child_exit is None and exited.exists():
                child_exit = json.loads(exited.read_bytes())['returncode']
                state['exited_at'] = time.monotonic()
                storage_policy.request_final(args)
                final_requested.set()
            if monitor is not None:
                try:
                    enforce_fresh(args, state)
                except Exception as error:
                    cause = dict(kind='resource_or_accounting_refusal', detail=dict(
                        type=type(error).__name__, message=str(error)))
                    break
                now = time.monotonic()
                refusal = monitor.tick(now)
                observation = monitor.status(now)
                key = (observation['sequence'], observation['state'], int(observation['age_seconds']))
                if key != last_process_status or refusal:
                    save(home/'process-latest.json', observation)
                    with (home/'process-samples.jsonl').open('a') as output:
                        output.write(json.dumps(observation, sort_keys=True)+'\n')
                        output.flush()
                        os.fsync(output.fileno())
                    last_process_status = key
                if refusal:
                    cause = dict(kind='resource_or_accounting_refusal', detail=dict(
                        type='ProcessObservationRefusal', message=refusal, observation=observation))
                    break
                if final_disk and child_exit is not None and monitor.complete_after(state['exited_at']):
                    remaining = [p for p in monitor.last_good['processes'] if p['pid'] != proc.pid]
                    cause = (dict(kind='descendants_outlived_command', processes=remaining) if remaining
                             else dict(kind='command_exit', returncode=child_exit))
                    break
            time.sleep(min(0.05, args.interval))
    except Exception as error:
        cause = dict(kind='supervisor_error', type=type(error).__name__, message=str(error))
    finally:
        diagnostic.dump('before-teardown')
        diagnostic.__exit__(None,None,None)
        stop.set()
        if monitor is not None:
            monitor.close()
        # Persist the cause before signaling, including externally requested stop.
        print(json.dumps(dict(interruption=cause)), flush=True)
        try:
            save(home/'interruption.json', dict(cause=cause, elapsed_seconds=time.monotonic()-begin))
        finally:
            cleanup = teardown(proc, args.ownership_repository)
            termination = cleanup['termination']
            termination_uncertain = cleanup['termination_uncertain']
            save(home/'teardown.json', cleanup)
            if owner_write is not None:
                os.close(owner_write)
            for sig, handler in prior.items():
                signal.signal(sig, handler)
    rc = (child_exit if child_exit is not None and child_exit >= 0 else 1) if cause['kind'] == 'command_exit' else 124
    if termination_uncertain:
        rc = 124
    save(home/'result.json', dict(termination_uncertain=termination_uncertain, cause=cause, exit=rc, child_returncode=child_exit,
                                termination=termination, elapsed_seconds=time.monotonic()-begin,
                                complete=rc == 0 and cause['kind'] == 'command_exit', teardown=cleanup))
    print(json.dumps(dict(evidence=str(home), exit=rc, cause=cause)), flush=True)
    return rc


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--cwd', type=Path, required=True)
    parser.add_argument('--root', type=Path, action='append', required=True)
    parser.add_argument('--target-record', type=Path)
    parser.add_argument('--target-parent', type=Path)
    parser.add_argument('--seconds', type=float, default=600)
    parser.add_argument('--bytes', type=int, default=8*GIB)
    parser.add_argument('--free-floor', type=int, default=10*GIB)
    parser.add_argument('--admit-free', type=int, default=18*GIB)
    parser.add_argument('--rss-bytes', type=int, required=True)
    parser.add_argument('--ownership-repository', type=Path, required=True)
    parser.add_argument('--interval', type=float, default=1)
    parser.add_argument('command', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.command[:1] == ['--']:
        args.command = args.command[1:]
    if (not args.command or bool(args.target_record) != bool(args.target_parent)
        or not all(math.isfinite(v) and v > 0 for v in (args.seconds, args.interval))
        or min(args.bytes, args.free_floor, args.admit_free) < 0 or args.rss_bytes <= 0):
        parser.error('command, positive finite times, nonnegative budgets, and paired target fields required')
    return run(args)


if __name__ == '__main__':
    sys.exit(main())
