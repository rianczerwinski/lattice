"""Namespace checkpoint barriers and the final pre-effect authority fence."""
import ast
from contextlib import closing
import inspect
import os
import sqlite3
from types import SimpleNamespace

import pytest
from lattice import backup_worker as w, backup_repository as r
from lattice import payload_scratch as s, payload_retirement as p
from lattice import recovered_quiescence as q
from lattice.snapshot_index import SnapshotCancelled, SnapshotResourceRefusal
from lattice.repository_operation import operation
from lifecycle_support import ready, disposal, normal, f, no_execution, retire, assert_protected, write

pytestmark = pytest.mark.regression


@pytest.fixture(autouse=True)
def retain_fixture_bytes(disposal):
    yield


def memory_scope(control, name, *, retirement=None):
    scratch = s.PayloadScratch.__new__(s.PayloadScratch)
    scratch.control, scratch.repository, scratch.scope = control, control, 'backup-e73'
    scratch.lease = SimpleNamespace(validate=lambda repo: None)
    scratch.retirement = retirement
    scratch.db = sqlite3.connect(':memory:')
    scratch.db.executescript(s.SCHEMA)
    scratch.db.execute('INSERT INTO scopes VALUES(?,?,?)', (scratch.scope, b'{}', b'{"outcome":"success"}'))
    scratch.db.execute('INSERT INTO roots VALUES(?,?,?,?,?,?,?)', (scratch.scope, 'gone', 'capture', 1, 2, 1, 1))
    path = control/name
    info = path.stat() if path.exists() else SimpleNamespace(st_dev=1, st_ino=2, st_size=4, st_mtime_ns=5)
    scratch.db.execute('INSERT INTO paths VALUES(?,?,?,?,?,?,?,?,?)',
        (scratch.scope, name, 'gone', info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, 0, 0))
    scratch.db.commit()
    return scratch


@pytest.mark.parametrize('parent_exists', [True, False])
def test_reopened_missing_entry_syncs_surviving_namespace_before_done(tmp_path, monkeypatch, parent_exists):
    control = tmp_path/'control';control.mkdir()
    if parent_exists:
        (control/'gone').mkdir()
    events = []
    monkeypatch.setattr(s, 'sync_directory', lambda path: events.append(('sync', path)))
    scratch = memory_scope(control, 'gone/payload.db')
    scratch.db.set_trace_callback(lambda sql: events.append(('sql', sql)))
    try:
        result = scratch.retire(dispose=lambda *args: pytest.fail('missing path cannot cause an effect'))
        expected = control/'gone' if parent_exists else control
        barrier = ('sync', expected)
        assert barrier in events, 'missing-entry recovery omitted namespace durability'
        commit = next(i for i, event in enumerate(events) if event == ('sql', 'COMMIT'))
        assert events.index(barrier) < commit, 'done became durable before namespace barrier'
        assert result['state'] == 'retired' and result['settled_paths'] == 1
    finally:
        scratch.db.close()


@pytest.mark.parametrize('fault', ['cancel', 'stale', 'authority-missing'])
def test_last_observation_save_cannot_admit_effect_with_changed_authority(tmp_path, monkeypatch, fault):
    control = tmp_path/'control';(control/'gone').mkdir(parents=True)
    (control/'gone/payload.db').write_bytes(b'fixture')
    clock, cancelled, effects, saves = [100.0], [False], [], []
    monkeypatch.setattr(p.time, 'monotonic', lambda: clock[0])
    owner = p.Retirement.__new__(p.Retirement)
    owner.home = control
    owner.attempt = control/'attempt'
    owner.attempt.mkdir()
    owner.catalog = control/'catalog'
    owner.request = dict(backend=dict(control=str(control)), limits=dict(max_rss_bytes=None, rss_freshness_seconds=6.0))
    owner.deadline = 110.0
    def validate():
        if cancelled[0]:
            if fault == 'authority-missing':
                raise FileNotFoundError('synthetic current authority missing')
            raise SnapshotCancelled('synthetic current cancellation')
    owner.validate = validate
    body = dict(members={}, phase='intent')
    def save():
        if body.get('phase') == 'disposing':
            saves.append(True)
            # The first save is the intent. The second is check()'s final
            # observation persistence, after validate() already returned.
            if len(saves) == 2:
                if fault in ('cancel', 'authority-missing'):
                    cancelled[0] = True
                else:
                    clock[0] += 7.0
    owner.arena = SimpleNamespace(body=body, measure=lambda paths: None, save=save,
        total=lambda: 0, check_policy=lambda: None)
    owner.after_checkpoint = lambda count: None
    scratch = memory_scope(control, 'gone/payload.db', retirement=owner)
    try:
        error = {'cancel': SnapshotCancelled, 'stale': SnapshotResourceRefusal,
            'authority-missing': FileNotFoundError}[fault]
        with pytest.raises(error, match='cancellation|observation stale|authority missing'):
            scratch.retire(dispose=lambda *args: effects.append(args))
        assert len(saves) == 2 and effects == []
        assert scratch.db.execute('SELECT done FROM paths').fetchone() == (0,)
        assert clock[0] < owner.deadline, 'unit deadline must not stand in for freshness'
    finally:
        scratch.db.close()


def test_public_cancel_at_final_arena_save_preserves_accepted_success(ready, monkeypatch):
    x = ready
    save0 = p.Arena.save
    hit = []
    def save(arena):
        save0(arena)
        if arena.body['phase'] == 'disposing' and arena.body.get('effect_intent') == str(x.payload_root.relative_to(x.control)/'payload.db'):
            hit.append(True)
            if len(hit) == 2:
                p.cancel(x.home, x.attempt)
    monkeypatch.setattr(p.Arena, 'save', save)
    result = retire(x)
    assert len(hit) >= 2 and result['state'] == 'pending' and x.disposal[0] == []
    assert p.status(x.home, x.attempt)['failure']['type'] == 'SnapshotCancelled'
    assert_protected(x)


def test_legacy_attempt_cancel_keeps_existing_reader_refusal(ready):
    x = ready
    write(x.attempt_home/'cancel.json', dict(requested=True))
    with pytest.raises(OSError, match='publication authority changed'):
        r.successful_receipt(x.request, x.home)
    assert (x.attempt_home/'finalizer-tail.bin').read_bytes() == x.closed_tail
    assert x.disposal[0] == []


def test_ordinary_receipt_resume_and_supervisor_cleanup_keep_bounded_route(normal, disposal, monkeypatch):
    x = normal
    launch = w._read(x.attempt_home/'launch.json')
    launch['lifetime_route'] = None
    write(x.attempt_home/'launch.json', launch)
    root = x.control/('online-'+x.job)/('.lattice-online-'+'1'*32)
    root.parent.mkdir()
    with operation(x.repo) as lease:
        with closing(s.PayloadScratch(x.repo, x.control, 'backup-'+x.job, r.payload_binding(x.request), lease)) as scratch:
            assert scratch.claim(root, 'capture')
            root.mkdir();(root/'payload.db').write_bytes(b'ordinary fixture')
            scratch.created(root);scratch.ready(root)
    r.record_success(x.request, x.home, x.attempt)
    monkeypatch.setattr(p, 'retire', lambda *a, **k: pytest.fail('ordinary receipt requires no managed finalizer'))
    result = x.worker.resume(x.job)
    assert result['state'] == 'complete' and not result['redispatched']
    assert result['payload_retirement']['state'] == 'retired' and disposal[0] == ['payload.db']
    assert not (x.attempt_home/'payload-retirement.bin').exists()
    assert r.successful_receipt(x.request, x.home)[1] == x.receipt
    # Execute the actual native supervisor's cleanup stanza with live inherited
    # exclusion descriptions, without launching a supervisor or capture.
    tree = ast.parse(inspect.getsource(w._supervise))
    stanza = next(node for node in ast.walk(tree) if isinstance(node, ast.If)
        and ast.unparse(node.test).startswith("state['state'] == 'complete'"))
    calls = []
    retire0 = r.retire_success
    def retirement(request, home, lease, **kwargs):
        calls.append(kwargs)
        return retire0(request, home, lease, **kwargs)
    monkeypatch.setattr(r, 'retire_success', retirement)
    with q.worker_ownership(x.root/'worker.lock') as owner, operation(x.repo) as lease:
        compiled = compile(ast.fix_missing_locations(ast.Module(body=[stanza], type_ignores=[])), w.__file__, 'exec')
        exec(compiled, dict(__name__=w.__name__, __package__=w.__package__,
            state=dict(state='complete'), request=x.request, home=x.home,
            lease=owner.fd, launch=dict(operation_fd=lease.fd), _atomic=w._atomic))
        assert calls == [dict(worker_fd=owner.fd)]
    assert disposal[0] == ['payload.db']
