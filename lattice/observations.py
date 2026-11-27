"""Lossless observation admission over the existing append-only event ledger.

Raw bytes precede normalized records. Stable channel offsets permit deterministic
re-indexing after a crash between journal fsync and event admission. Incomplete
UTF-8/JSON tails remain bytes, never invented completed provider messages.
"""
from __future__ import annotations

import hashlib
import json
import os
import stat
import tempfile
from pathlib import Path

from .canonical import sha256_json, strict_json_loads
from .execution.providers.claude import is_synthetic_error
from .execution.providers.antigravity import web_observations as antigravity_web_observations
from .execution.providers.muse_observations import normalize as normalize_muse
from .execution.provider_evidence import CONTRACT
from .store import LatticeConflict
from .durability import sync_checkpoint, sync_directory


LEGACY_PIN_QUANTUM_BYTES = 256 * 1024


def _claude_metadata(message: dict) -> bool:
    """Recognize observed non-command envelopes; added fields stay unknown.

    Task/progress envelopes still refer to actions. Recovery separately requires
    their foreground Bash request/result evidence; metadata never acknowledges
    an action, including a child task that only reports completion elsewhere.
    """
    common = {'type', 'session_id', 'uuid'}
    if not all(isinstance(message.get(key), str) and message[key] for key in ('session_id', 'uuid')):
        return False
    kind, subtype = message.get('type'), message.get('subtype')
    fields = None
    if kind == 'system':
        common.add('subtype')
        if subtype == 'thinking_tokens':
            fields = {'estimated_tokens', 'estimated_tokens_delta'}
            valid = all(type(message.get(key)) is int and message[key] >= 0 for key in fields)
        elif subtype == 'vcs_state_changed':
            fields = {'kind', 'branch', 'cwd'}
            valid = message.get('kind') == 'commit' and all(isinstance(message.get(key), str) for key in ('branch', 'cwd'))
        elif subtype in ('task_started', 'task_notification'):
            fields = {'task_id', 'run_id', 'tool_use_id'}
            valid = all(isinstance(message.get(key), str) and message[key] for key in fields)
            if subtype == 'task_started':
                fields |= {'description', 'is_backgrounded', 'task_type'}
                valid = valid and message.get('is_backgrounded') is False and message.get('task_type') == 'local_bash' and isinstance(message.get('description'), str)
            else:
                fields |= {'status', 'output_file', 'summary'}
                valid = valid and message.get('status') == 'completed' and all(isinstance(message.get(key), str) for key in ('output_file', 'summary'))
    elif kind == 'tool_progress':
        fields = {'tool_use_id', 'tool_name', 'parent_tool_use_id', 'elapsed_time_seconds', 'heartbeat'}
        valid = (message.get('heartbeat') is True and message.get('tool_name') == 'Bash'
                 and type(message.get('elapsed_time_seconds')) is int and message['elapsed_time_seconds'] >= 0
                 and all(isinstance(message.get(key), str) and message[key] for key in ('tool_use_id', 'parent_tool_use_id')))
    return fields is not None and set(message) == common | fields and valid


def _claude_thinking_delta(message: dict) -> str | None:
    common = {'type', 'event', 'session_id', 'uuid', 'api_message_id', 'parent_tool_use_id'}
    event = message.get('event')
    if (message.get('type') != 'stream_event' or set(message) - common - {'thinking_display'}
            or not common <= set(message) or message['parent_tool_use_id'] is not None
            or not all(isinstance(message.get(key), str) for key in ('session_id', 'uuid', 'api_message_id'))
            or message.get('thinking_display', 'updates') != 'updates'
            or not isinstance(event, dict) or set(event) != {'type', 'index', 'delta'}
            or event['type'] != 'content_block_delta' or type(event['index']) is not int or event['index'] < 0):
        return None
    delta = event['delta']
    if not isinstance(delta, dict):
        return None
    kind = delta.get('type')
    if (kind == 'thinking_delta' and set(delta) == {'type', 'thinking', 'estimated_tokens'}
            and delta['thinking'] == '' and type(delta['estimated_tokens']) is int and delta['estimated_tokens'] >= 0):
        return kind
    if kind == 'signature_delta' and set(delta) == {'type', 'signature'} and isinstance(delta['signature'], str):
        return kind
    return None


def claude_retry_output(raw: bytes) -> tuple[bytes, dict]:
    """Project known transport-only thinking records from portable retry text."""
    kept = []
    counts = {}
    peak = None
    *lines, tail = raw.split(b'\n')
    for line in lines:
        try:
            message = strict_json_loads(line)
        except (ValueError, UnicodeDecodeError, RecursionError):
            kept.append(line)
            continue
        if not isinstance(message, dict):
            kept.append(line)
            continue
        if message.get('subtype') == 'thinking_tokens' and _claude_metadata(message):
            kind = 'thinking_tokens'
            peak = max(peak or 0, message['estimated_tokens'])
        else:
            kind = _claude_thinking_delta(message)
        if kind is not None:
            counts[kind] = counts.get(kind, 0) + 1
            continue
        native = message.get('message')
        if (message.get('type') == 'assistant' and isinstance(native, dict)
                and native.get('role') == 'assistant' and isinstance(native.get('content'), list)):
            stripped = 0
            for block in native['content']:
                if (isinstance(block, dict) and set(block) == {'type', 'thinking', 'signature'}
                        and block['type'] == 'thinking' and block['thinking'] == ''
                        and isinstance(block['signature'], str)):
                    del block['signature']
                    stripped += 1
            if stripped:
                counts['thinking_signatures'] = counts.get('thinking_signatures', 0) + stripped
                line = json.dumps(message, separators=(',', ':')).encode()
        kept.append(line)
    return b'\n'.join([*kept, tail]), {'records': counts, 'peak_reported_thinking_tokens': peak}


def normalize(message: dict) -> list[dict]:
    """Extract exposed protocol facts, without promoting their content to authority."""
    if 'payload_type' in message:
        return normalize_muse(message)
    kind = message.get('type')
    records = []
    if kind == 'system' and message.get('subtype') == 'init':
        records.append({'kind': 'session', 'session_id': message.get('session_id'), 'model': message.get('model')})
    elif kind == 'system' and message.get('subtype') == 'compact_boundary':
        records.append({'kind':'compaction','detail':message})
    elif kind == 'thread.started':
        records.append({'kind': 'session', 'session_id': message.get('thread_id')})
    elif kind == 'stream_event' and isinstance(message.get('event'), dict):
        event = message['event']
        if event.get('type') == 'message_start' and isinstance(event.get('message'), dict) and event['message'].get('model'):
            records.append({'kind':'model','model':event['message']['model']})
        if event.get('type') == 'content_block_start' and isinstance(event.get('content_block'), dict):
            block = event['content_block']
            if block.get('type') == 'tool_use':
                records.append({'kind':'tool-request','id':block.get('id'),'name':block.get('name'),'arguments':block.get('input'),'partial':True})
        elif event.get('type') == 'content_block_delta' and isinstance(event.get('delta'), dict):
            delta = event['delta']
            if delta.get('type') == 'text_delta':
                records.append({'kind':'message','role':'assistant','text':delta.get('text'),'partial':True})
            elif delta.get('type') == 'input_json_delta':
                records.append({'kind':'tool-input-delta','index':event.get('index'),'partial_json':delta.get('partial_json')})
    if kind in ('assistant', 'user'):
        native = message.get('message')
        if kind=='assistant' and isinstance(native,dict) and native.get('model'):
            if is_synthetic_error(message):
                records.append({'kind':'failure','detail':message})
            else:
                records.append({'kind':'model','model':native['model']})
        content = native.get('content', []) if isinstance(native, dict) else []
        if isinstance(content, str):
            records.append({'kind': 'message', 'role': kind, 'text': content})
        elif isinstance(content, list):
            for block in content:
                if not isinstance(block, dict):
                    continue
                if block.get('type') == 'tool_use':
                    records.append({'kind': 'tool-request', 'id': block.get('id'), 'name': block.get('name'), 'arguments': block.get('input'), 'stream_complete':True})
                elif block.get('type') == 'tool_result':
                    records.append({'kind': 'tool-result', 'id': block.get('tool_use_id'), 'result': block.get('content'), 'is_error': block.get('is_error', False)})
                elif block.get('type') == 'text':
                    records.append({'kind': 'message', 'role': kind, 'text': block.get('text')})
    elif kind in ('item.started', 'item.updated', 'item.completed'):
        item = message.get('item', {})
        if isinstance(item, dict):
            item_kind = item.get('type')
            if (kind == 'item.completed' and item_kind == 'error'
                    and set(message) == {'type', 'item'}
                    and set(item) == {'id', 'type', 'message'}
                    and all(isinstance(item.get(key), str) and item[key].strip()
                            for key in ('id', 'message'))):
                records.append({'kind': 'failure', 'detail': message})
            elif item_kind == 'agent_message':
                records.append({'kind': 'message', 'role': 'assistant', 'text': item.get('text'), 'partial': kind != 'item.completed'})
            elif item_kind in ('command_execution', 'file_change', 'mcp_tool_call', 'web_search'):
                record={'kind': 'tool-result' if kind == 'item.completed' else 'tool-request', 'id': item.get('id'), 'name': item_kind, 'detail': item}
                if kind=='item.updated':
                    record['progress_update']=True
                elif kind=='item.completed':
                    record['is_error']=item.get('status') in ('failed','declined') or item.get('exit_code') not in (None,0) or bool(item.get('error'))
                records.append(record)
    elif kind == 'result':
        records.append({'kind': 'terminal', 'success': message.get('is_error') is False and message.get('subtype') == 'success'})
    elif kind in ('error', 'turn.failed'):
        records.append({'kind': 'failure', 'detail': message})
    elif kind == 'stream_event' and not records:
        records.append({'kind': 'partial', 'detail': message.get('event')})
    # Recognized protocol records with no action facts still have meaning.
    # Unknown kinds/subtypes stay empty so recovery retains effect uncertainty.
    if not records and (
        kind in ('turn.started', 'turn.completed', 'rate_limit_event')
        or (kind in ('item.started', 'item.updated', 'item.completed')
            and isinstance(message.get('item'), dict)
            and message['item'].get('type') in ('reasoning', 'todo_list'))
        or (kind == 'system' and message.get('subtype') in ('status', 'session_state_changed'))
        or _claude_metadata(message)
    ):
        records.append({'kind':'lifecycle','detail':message})
    return records


class ObservationStore:
    def __init__(self, store):
        self.store = store

    def _events(self, conn, attempt_id, event_type):
        # Namespace is both an evidence boundary and the leading key of
        # events_subject_seq; omitting it scans unrelated historical events.
        return [dict(r) | {'payload': json.loads(r['payload_json'])} for r in conn.execute(
            "SELECT seq,payload_json FROM events WHERE subject_type='attempt' AND subject_id=? AND event_type=? ORDER BY seq", (attempt_id, event_type))]

    def bytes(self, attempt_id: str, channel: str) -> bytes:
        with self.store._connect() as conn:
            return self._bytes(conn, attempt_id, channel)

    def _bytes(self, conn, attempt_id, channel, event_type='attempt.chunk'):
        pieces = []
        offset = 0
        for event in self._events(conn, attempt_id, event_type):
            value = event['payload']
            if value['channel'] != channel:
                continue
            chunk = self.store.blobs.get(value['sha256'])
            if value.get('offset', offset) != offset or len(chunk) != value['byte_count']:
                raise LatticeConflict('observation stream has a gap or changed bytes')
            pieces.append(chunk)
            offset += len(chunk)
        return b''.join(pieces)

    def _version(self, conn, attempt_id, event_type):
        # No JSON channel filter: events_subject_seq answers this seek without
        # walking another channel's history, including while holding the writer.
        row = conn.execute("SELECT seq FROM events WHERE subject_type='attempt' AND subject_id=? AND event_type=? ORDER BY seq DESC LIMIT 1", (attempt_id, event_type)).fetchone()
        return row[0] if row else 0

    def _latest_event(self, conn, attempt_id, event_type, channel=None):
        query = "SELECT seq,payload_json FROM events WHERE subject_type='attempt' AND subject_id=? AND event_type=?"
        args = [attempt_id, event_type]
        if channel is not None and event_type in ('attempt.chunk', 'attempt.input-admitted', 'attempt.observation'):
            latest = conn.execute(query + ' ORDER BY seq DESC LIMIT 1', args).fetchone()
            if latest is None:
                return None
            payload = json.loads(latest['payload_json'])
            if payload.get('channel') == channel:
                return {'seq':latest['seq'], 'payload':payload}
            cursor = payload.get('channel_cursors', {}).get(channel)
            if cursor is not None:
                row = conn.execute(query + ' AND seq=?', [*args, cursor]).fetchone()
                value = json.loads(row['payload_json']) if row else None
                if value is None or value.get('channel') != channel or cursor >= latest['seq']:
                    raise LatticeConflict('observation channel cursor disagrees with its ledger source')
                return {'seq':row['seq'], 'payload':value}
            if payload.get('channel_cursors_complete'):
                return None
            # Older writers did not carry cursors. Never infer absence or
            # stronger integrity from a missing new field.
        if channel is not None:
            query += " AND json_extract(payload_json,'$.channel')=?"
            args.append(channel)
        row = conn.execute(query + ' ORDER BY seq DESC LIMIT 1', args).fetchone()
        return {'seq':row['seq'], 'payload':json.loads(row['payload_json'])} if row else None

    def _cursor_metadata(self, conn, attempt_id, event_type):
        """Carry bounded seeks to prior channels, bound to immutable event rows.

        The caller's event-type version check invalidates concurrent writes.
        This is ledger metadata, not a process cache or an admission authority.
        Legacy/mixed writers retain the conservative descending-query fallback.
        """
        latest = self._latest_event(conn, attempt_id, event_type)
        value = latest['payload'] if latest else {}
        cursors = dict(value.get('channel_cursors', {}))
        if latest and 'channel' in value:
            cursors[value['channel']] = latest['seq']
        complete = latest is None or value.get('channel_cursors_complete', False)
        if len(cursors) > 16:
            cursors = dict(sorted(cursors.items(), key=lambda item:item[1], reverse=True)[:16])
            complete = False
        return {'channel_cursors':cursors, 'channel_cursors_complete':complete}

    def _latest(self, conn, attempt_id, event_type, channel=None):
        event = self._latest_event(conn, attempt_id, event_type, channel)
        return event['payload'] if event else None

    def membership(self, attempt_id: str):
        with self.store._connect() as conn:
            membership = self._latest(conn, attempt_id, 'attempt.journal')
        if membership and membership.get('evidence_contract') not in (None, CONTRACT):
            raise LatticeConflict('unsupported provider evidence contract')
        return membership

    def prepare_legacy_recovery(self, attempt_id: str) -> dict | None:
        steps = self._prepare_legacy_recovery_steps(attempt_id)
        try:
            while True:
                next(steps)
        except StopIteration as completed:
            return completed.value
        finally:
            steps.close()

    @staticmethod
    def _legacy_source_identity(path, stream, identity):
        current = os.fstat(stream.fileno())
        named = path.lstat()
        expected = (identity.st_dev, identity.st_ino, identity.st_size, identity.st_mtime_ns, identity.st_ctime_ns)
        for value in (current, named):
            if not stat.S_ISREG(value.st_mode) or (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns) != expected:
                raise LatticeConflict('legacy recovery source changed during pinning')

    def _pin_legacy_source_steps(self, path, channel, identities):
        """Yield bounded hash/copy/conflict reads using the existing CAS barrier.

        Like BlobStore.put_file(expected_*), copy a second pass and require
        its exact finite hash. No ledger authority exists for these objects.
        """
        try:
            descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | getattr(os, 'O_NOFOLLOW', 0))
        except FileNotFoundError:
            identities[path] = None
            return {'absent':True}
        with os.fdopen(descriptor, 'rb', buffering=0) as stream:
            identity = os.fstat(stream.fileno())
            self._legacy_source_identity(path, stream, identity)
            identities[path] = identity
            remaining = identity.st_size
            digest = hashlib.sha256()
            while remaining:
                chunk = stream.read(min(LEGACY_PIN_QUANTUM_BYTES, remaining))
                if not chunk:
                    raise LatticeConflict('legacy recovery source truncated during pinning')
                remaining -= len(chunk)
                digest.update(chunk)
                yield {'phase':'pin-hash','channel':channel,'bytes':len(chunk)}
            self._legacy_source_identity(path, stream, identity)
            value = digest.hexdigest()
            stream.seek(0)
            descriptor, name = tempfile.mkstemp(prefix='.legacy-pin.', suffix='.pending', dir=self.store.blobs.root)
            temporary = Path(name)
            try:
                with os.fdopen(descriptor, 'wb') as destination:
                    os.fchmod(destination.fileno(), 0o600)
                    remaining = identity.st_size
                    copied = hashlib.sha256()
                    while remaining:
                        chunk = stream.read(min(LEGACY_PIN_QUANTUM_BYTES, remaining))
                        if not chunk:
                            raise LatticeConflict('legacy recovery source truncated during copying')
                        destination.write(chunk)
                        remaining -= len(chunk)
                        copied.update(chunk)
                        yield {'phase':'pin-copy','channel':channel,'bytes':len(chunk)}
                    self._legacy_source_identity(path, stream, identity)
                    if copied.hexdigest() != value:
                        raise LatticeConflict('legacy recovery source bytes changed during pinning')
                target = self.store.blobs.path_for(value)
                target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                try:
                    os.link(temporary, target)
                except FileExistsError:
                    # A previous/concurrent publication is not a durability
                    # receipt. Compare in steps, then synchronize it afresh.
                    descriptor = os.open(target, os.O_RDONLY | os.O_NONBLOCK | getattr(os, 'O_NOFOLLOW', 0))
                    with os.fdopen(descriptor, 'rb', buffering=0) as existing, temporary.open('rb', buffering=0) as expected:
                        before = os.fstat(existing.fileno())
                        if not stat.S_ISREG(before.st_mode) or before.st_size != identity.st_size:
                            raise LatticeConflict('legacy recovery CAS conflict')
                        remaining = identity.st_size
                        while remaining:
                            size = min(LEGACY_PIN_QUANTUM_BYTES // 2, remaining)
                            left, right = existing.read(size), expected.read(size)
                            if len(left) != size or left != right:
                                raise LatticeConflict('legacy recovery CAS conflict')
                            remaining -= size
                            yield {'phase':'pin-existing','channel':channel,'bytes':size * 2}
                        self._legacy_source_identity(target, existing, before)
                # Data, shard and root names precede the receipt/orphan commit.
                # This required OS durability operation is not a read quantum.
                sync_checkpoint(self.store.blobs.root, [target], {self.store.blobs.root, target.parent})
                self._legacy_source_identity(path, stream, identity)
                return {'content_ref':f'lattice:blob/{value}', 'sha256':value, 'byte_count':identity.st_size,
                        'device':identity.st_dev, 'inode':identity.st_ino}
            finally:
                temporary.unlink(missing_ok=True)
                sync_directory(temporary.parent)

    def _prepare_legacy_recovery_steps(self, attempt_id: str):
        """Pin observed source bytes in CAS before atomically orphaning a worker.

        CAS publication is not admission. Only the pending ledger receipt grants
        import authority, and only for these exact finite bytes, on any boot.
        """
        membership = self.membership(attempt_id)
        from .historical_restore import is_historical
        if not membership or membership.get('evidence_contract') or is_historical(self.store, 'attempts', attempt_id):
            return None
        prior = self.legacy_recovery_status(attempt_id)
        if prior['state'] != 'not-required' and prior.get('stage') != 'before-orphan':
            raise LatticeConflict('legacy recovery already has immutable pinned authority')
        root = self.store.config.runs / Path(membership['path']).name
        request = self.store.blobs.get(membership['request_ref'].removeprefix('lattice:blob/'))
        if (root/'request.json').read_bytes() != request:
            raise LatticeConflict('attempt journal request binding changed')
        sources = {}
        identities = {}
        for channel in ('stdout', 'stderr'):
            path = root / (channel+'.log')
            sources[channel] = yield from self._pin_legacy_source_steps(path, channel, identities)
        # Detect replacement of an earlier channel while another was copied.
        for path, identity in identities.items():
            if identity is None:
                if path.exists() or path.is_symlink():
                    raise LatticeConflict('absent legacy recovery source appeared during pinning')
            else:
                descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | getattr(os, 'O_NOFOLLOW', 0))
                with os.fdopen(descriptor, 'rb') as stream:
                    self._legacy_source_identity(path, stream, identity)
        return {'state':'pending', 'contract':'legacy-raw-recovery-v1', 'membership_sha256':sha256_json(membership),
                'request_ref':membership['request_ref'], 'sources':sources}

    def legacy_recovery_status(self, attempt_id: str) -> dict:
        with self.store._connect() as conn:
            receipt = self._latest_event(conn, attempt_id, 'attempt.legacy-recovery')
        if receipt is None:
            with self.store._connect() as conn:
                failure = self._latest_event(conn, attempt_id, 'attempt.legacy-recovery-pin-failed')
            return {**failure['payload'], 'receipt_seq':failure['seq']} if failure else {'state':'not-required'}
        from .historical_restore import is_historical
        payload = receipt['payload']
        return {**payload, 'receipt_seq':receipt['seq'],
                **({'state':'historical-detached', 'admission_state':payload['state']} if is_historical(self.store, 'attempts', attempt_id) else {})}

    def legacy_pin_failed(self, attempt_id: str, error: Exception) -> None:
        """Retain pin failure without orphaning or granting import authority."""
        attempt = self.store.get_attempt(attempt_id)
        invocation = self.store.get_invocation(attempt['invocation_id'])
        payload = {'state':'failed', 'stage':'before-orphan', 'error':f'{type(error).__name__}: {error}'}
        with self.store.transaction() as conn:
            if self._latest(conn, attempt_id, 'attempt.legacy-recovery-pin-failed') != payload:
                self.store._event(conn, project_id=invocation['project_id'], event_type='attempt.legacy-recovery-pin-failed',
                                  subject_type='attempt', subject_id=attempt_id, payload=payload)

    def _legacy_recovery_state(self, attempt_id: str, receipt: dict, state: str, error: Exception | None = None) -> None:
        payload = {k:v for k,v in receipt.items() if k not in ('receipt_seq','error','state')}
        payload['state'] = state
        if error is not None:
            payload['error'] = f'{type(error).__name__}: {error}'
        attempt = self.store.get_attempt(attempt_id)
        invocation = self.store.get_invocation(attempt['invocation_id'])
        with self.store.transaction() as conn:
            latest = self._latest(conn, attempt_id, 'attempt.legacy-recovery')
            if latest is None or latest['state']=='completed' or latest==payload:
                return
            self.store._event(conn, project_id=invocation['project_id'], event_type='attempt.legacy-recovery',
                              subject_type='attempt', subject_id=attempt_id, payload=payload)

    def legacy_recovery_steps(self, attempt_id: str):
        """Stream pinned verification, prefix comparison and finite admissions.

        Each yield releases the shared scheduler after at most 256 KiB of
        source work or one admitted extent. A replacement operator repeats
        verification, then resumes from durable offsets, never from raw logs.
        """
        receipt = self.legacy_recovery_status(attempt_id)
        if receipt['state'] not in ('pending','failed') or receipt.get('stage')=='before-orphan':
            return
        try:
            if sha256_json(self.membership(attempt_id)) != receipt['membership_sha256']:
                raise LatticeConflict('legacy recovery membership changed after pinning')
            for channel, source in receipt['sources'].items():
                size = source.get('byte_count', 0)
                if source.get('absent'):
                    with self.store._connect() as conn:
                        prior = self._latest(conn, attempt_id, 'attempt.chunk', channel)
                        prior_size = (prior['offset']+prior['byte_count'] if prior and 'offset' in prior else conn.execute("SELECT COALESCE(SUM(json_extract(payload_json,'$.byte_count')),0) FROM events WHERE subject_type='attempt' AND subject_id=? AND event_type='attempt.chunk' AND json_extract(payload_json,'$.channel')=?",(attempt_id,channel)).fetchone()[0])
                    if prior_size:
                        raise LatticeConflict('absent pinned source has admitted bytes')
                    continue
                path = self.store.blobs.path_for(source['sha256'])
                descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | getattr(os, 'O_NOFOLLOW', 0))
                with os.fdopen(descriptor, 'rb') as pinned:
                    before = os.fstat(pinned.fileno())
                    if not stat.S_ISREG(before.st_mode) or before.st_size != size:
                        raise LatticeConflict('pinned legacy source extent changed')
                    digest = hashlib.sha256()
                    remaining = size
                    while remaining:
                        raw = pinned.read(min(256*1024,remaining))
                        if not raw:
                            raise LatticeConflict('pinned legacy source truncated')
                        remaining -= len(raw)
                        digest.update(raw)
                        yield {'phase':'verifying-pinned','channel':channel,'bytes':len(raw)}
                    if pinned.read(1) or digest.hexdigest()!=source['sha256']:
                        raise LatticeConflict('pinned legacy source hash changed')
                    pinned.seek(0)
                    # Stream metadata and objects; never join an entire prior
                    # channel or retain a history-sized event list.
                    seq = 0
                    offset = 0
                    while True:
                        with self.store._connect() as conn:
                            rows = list(conn.execute("SELECT seq,payload_json FROM events WHERE subject_type='attempt' AND subject_id=? AND event_type='attempt.chunk' AND seq>? ORDER BY seq LIMIT 32", (attempt_id, seq)))
                        if not rows:
                            break
                        for row in rows:
                            seq = row['seq']
                            item = json.loads(row['payload_json'])
                            if item['channel'] != channel:
                                continue
                            if item.get('offset',offset)!=offset:
                                raise LatticeConflict('legacy recovery admitted prefix has a gap')
                            computed = hashlib.sha256()
                            count = 0
                            with self.store.blobs.path_for(item['sha256']).open('rb') as admitted:
                                remaining = item['byte_count']
                                while remaining:
                                    raw = admitted.read(min(256*1024,remaining))
                                    if not raw:
                                        raise LatticeConflict('legacy recovery admitted extent truncated')
                                    remaining -= len(raw)
                                    if pinned.read(len(raw))!=raw:
                                        raise LatticeConflict('pinned legacy source disagrees with admitted observation prefix')
                                    computed.update(raw);count += len(raw)
                                    yield {'phase':'comparing-prefix','channel':channel,'bytes':len(raw)}
                                if admitted.read(1):
                                    raise LatticeConflict('legacy recovery admitted extent grew')
                            if count!=item['byte_count'] or computed.hexdigest()!=item['sha256']:
                                raise LatticeConflict('legacy recovery admitted extent changed')
                            offset += count
                        yield {'phase':'scanning-prefix','channel':channel,'rows':len(rows)}
                    while offset < size:
                        raw = pinned.read(min(256*1024,size-offset))
                        if not raw:
                            raise LatticeConflict('pinned legacy suffix truncated')
                        self.append(attempt_id,channel,raw,offset=offset,index=False)
                        offset += len(raw)
                        yield {'phase':'admitting-suffix','channel':channel,'bytes':len(raw),'offset':offset}
                    after = os.fstat(pinned.fileno())
                    if offset!=size or (before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns)!=(after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns):
                        raise LatticeConflict('pinned legacy source changed during recovery')
            self._legacy_recovery_state(attempt_id,receipt,'completed')
        except Exception as error:
            self._legacy_recovery_state(attempt_id,receipt,'failed',error)
            raise

    def recover_legacy(self, attempt_id: str) -> None:
        for _progress in self.legacy_recovery_steps(attempt_id):
            pass

    def input_bytes(self, attempt_id: str) -> bytes:
        with self.store._connect() as conn:
            return self._bytes(conn, attempt_id, 'stdin', 'attempt.input-admitted')

    def admit_input(self, attempt_id: str, offset: int, raw: bytes):
        self.append(attempt_id, 'stdin', raw, offset=offset, input_admission=True)

    def append(self, attempt_id: str, channel: str, chunk: bytes, *, offset: int | None = None, source: dict | None = None, input_admission: bool = False, index: bool = True):
        membership = self.membership(attempt_id)
        declaration = None
        if membership and membership.get('evidence_contract'):
            declaration = membership['channels'].get(channel)
            if declaration is None or (declaration['role']=='transport-input') != input_admission:
                raise LatticeConflict('channel is not declared for this evidence role')
        if input_admission and declaration is None:
            raise LatticeConflict('local input acceptance requires explicit channel membership')
        event_type = 'attempt.input-admitted' if input_admission else 'attempt.chunk'
        digest = self.store.blobs.put(chunk)
        # Read a consistent frontier outside writer exclusion, then validate
        # its event-type version inside the write transaction. A concurrent
        # admission invalidates the snapshot; retry without reserving the writer
        # during JSON scans or CAS verification. No process-local cache is used.
        while True:
            with self.store._connect() as conn:
                conn.execute('BEGIN')
                version = self._version(conn, attempt_id, event_type)
                latest = self._latest(conn, attempt_id, event_type, channel)
                cursor_metadata = self._cursor_metadata(conn, attempt_id, event_type)
                attempt = self.store._row(conn.execute('SELECT a.invocation_id,i.project_id FROM attempts a JOIN invocations i USING(invocation_id) WHERE attempt_id=?', (attempt_id,)).fetchone(), attempt_id)
                if declaration and declaration.get('continuity')=='observed-prefix':
                    if not isinstance(source,dict) or set(source)!={'device','inode'}:
                        raise LatticeConflict('observed sidecar requires its source identity')
                    # Each prior insertion enforced this identity; no empty
                    # source observation creates an admitted identity.
                    if latest is not None and latest.get('source') != source:
                        raise LatticeConflict('observed sidecar source identity changed')
                size = (latest['offset'] + latest['byte_count'] if 'offset' in (latest or {})
                        else len(self._bytes(conn, attempt_id, channel, event_type)) if latest else 0)
                start = size if offset is None else offset
                if start < size:
                    prior = self._bytes(conn, attempt_id, channel, event_type)
                    if prior[start:start+len(chunk)] != chunk or start+len(chunk)>size:
                        raise LatticeConflict('observation replay disagrees with admitted bytes')
                elif start != size:
                    raise LatticeConflict('observation admission cannot skip bytes')
            with self.store.transaction() as conn:
                if self._version(conn, attempt_id, event_type) != version:
                    continue
                if start == size:
                    self.store._event(conn, project_id=attempt['project_id'], event_type=event_type, subject_type='attempt', subject_id=attempt_id, payload={
                        'invocation_id':attempt['invocation_id'], 'channel':channel,'offset':start,'sha256':digest,'content_ref':f'lattice:blob/{digest}', 'byte_count':len(chunk), 'preview':chunk.decode('utf-8', errors='replace')[:1000], **cursor_metadata,
                        **({'stream_id':declaration['stream_id'],'role':declaration['role'],'parser':declaration['parser']} if declaration else {}),
                        **({'source':source} if source is not None else {}),
                        **({'acceptance':'local-attempted-delivery','delivery':'unresolved','replay':'never'} if input_admission else {})})
            break
        if index and not input_admission and b'\n' in chunk and (declaration is None or declaration['parser']=='provider-jsonl'):
            self.reindex(attempt_id, channel)

    def index_status(self, attempt_id: str, channel: str = 'stdout') -> dict:
        """A missing derived frontier is pending, never empty successful history."""
        with self.store._connect() as conn:
            conn.execute('BEGIN')
            chunk_event = self._latest_event(conn, attempt_id, 'attempt.chunk', channel)
            chunk = chunk_event['payload'] if chunk_event else None
            observation_event = self._latest_event(conn, attempt_id, 'attempt.observation', channel)
            observation = observation_event['payload'] if observation_event else None
            state_event = self._latest_event(conn, attempt_id, 'attempt.index-state', channel)
            state = state_event['payload'] if state_event else None
            # Only committed progress on this channel can supersede an error.
            # A no-op retry and another channel's progress leave it current.
            failed = bool(state and state.get('state') == 'failed'
                          and (observation_event is None or state_event['seq'] > observation_event['seq']))
            membership = self._latest(conn, attempt_id, 'attempt.journal')
            declaration = membership.get('channels', {}).get(channel) if membership and membership.get('evidence_contract') else None
            indexable = (declaration is not None and declaration['role']=='provider-output' and declaration['parser']=='provider-jsonl') if membership and membership.get('evidence_contract') else channel=='stdout'
            if chunk is None:
                admitted = 0
            elif 'offset' in chunk:
                admitted = chunk['offset'] + chunk['byte_count']
            elif observation and observation.get('source_seq') == chunk_event['seq']:
                admitted = observation['source_offset'] + chunk['byte_count']
            else:
                # Very old extents lack offsets/cursors. Count ledger metadata;
                # status must never reread all CAS bytes just to test readiness.
                admitted = conn.execute("SELECT COALESCE(SUM(json_extract(payload_json,'$.byte_count')),0) FROM events WHERE subject_type='attempt' AND subject_id=? AND event_type='attempt.chunk' AND json_extract(payload_json,'$.channel')=?", (attempt_id,channel)).fetchone()[0]
            indexed = observation['end_offset'] if observation else 0
        recovery = self.legacy_recovery_status(attempt_id)
        return {**({'raw_recovery':recovery} if recovery['state']!='not-required' else {}),
                'state':recovery['state'] if recovery['state'] in ('pending','failed') else 'not-indexed' if not indexable else 'complete' if indexed == admitted else 'failed' if failed else 'pending',
                'channel':channel, 'indexed_bytes':indexed, 'admitted_bytes':admitted,
                **({'error':state['error']} if failed and state.get('error') and indexed != admitted else {})}

    def index_failed(self, attempt_id: str, channel: str, error: Exception) -> None:
        attempt = self.store.get_attempt(attempt_id)
        invocation = self.store.get_invocation(attempt['invocation_id'])
        payload = {'channel':channel,'state':'failed','error':f'{type(error).__name__}: {error}'}
        while True:
            with self.store._connect() as conn:
                conn.execute('BEGIN')
                version = self._version(conn, attempt_id, 'attempt.index-state')
                state = self._latest_event(conn, attempt_id, 'attempt.index-state', channel)
                progress = self._latest_event(conn, attempt_id, 'attempt.observation', channel)
                if (state and state['payload'] == payload
                        and (progress is None or state['seq'] > progress['seq'])):
                    return
            with self.store.transaction() as conn:
                if self._version(conn, attempt_id, 'attempt.index-state') != version:
                    continue
                self.store._event(conn, project_id=invocation['project_id'], event_type='attempt.index-state', subject_type='attempt', subject_id=attempt_id, payload=payload)
            return

    def reindex(self, attempt_id: str, channel: str, *, max_lines: int | None = None, max_bytes: int | None = None, cancel_event=None):
        """Synchronous compatibility wrapper over the finite private scanner.

        The byte quantum limits each scanner visit, not the size of a supported
        record or the synchronous wrapper's total work. The supervisor retains
        and advances the iterator instead of draining it on its single worker.
        """
        steps = self.reindex_steps(attempt_id, channel, max_lines=max_lines,
                                   max_bytes=max_bytes, cancel_event=cancel_event)
        try:
            for step in steps:
                if max_lines is not None and step['phase'] == 'publishing':
                    break
        finally:
            steps.close()
        membership = self.membership(attempt_id)
        if membership and membership.get('evidence_contract'):
            declaration = membership['channels'].get(channel)
            if declaration is None or declaration['role']!='provider-output' or declaration['parser']!='provider-jsonl':
                return
        if cancel_event is not None and cancel_event.is_set():
            return
        return self.index_status(attempt_id, channel)

    def _publish_index_batch(self, attempt_id, channel, attempt, batch, *, cancel_event=None):
        digests = self.store.blobs.put_many([item['_bytes'] for item in batch], cancel_event=cancel_event)
        if digests is None:
            return False
        for item, digest in zip(batch, digests):
            item.pop('_bytes')
            item.update(source_ref=f'lattice:blob/{digest}', sha256=digest)
        # Bound both prepared records and each writer reservation. The
        # automatic invocations cover only their declared quantum.
        while True:
            with self.store._connect() as conn:
                conn.execute('BEGIN')
                version = self._version(conn, attempt_id, 'attempt.observation')
                latest = self._latest(conn, attempt_id, 'attempt.observation', channel)
                current = latest['end_offset'] if latest else 0
                cursor_metadata = self._cursor_metadata(conn, attempt_id, 'attempt.observation')
            with self.store.transaction() as conn:
                if self._version(conn, attempt_id, 'attempt.observation') != version:
                    continue
                for payload in batch:
                    if payload['end_offset'] <= current:
                        continue
                    if payload['offset'] != current:
                        raise LatticeConflict('observation index frontier disagrees with admitted line boundaries')
                    self.store._event(conn, project_id=attempt['project_id'], event_type='attempt.observation', subject_type='attempt', subject_id=attempt_id, payload={**payload, **cursor_metadata})
                    current = payload['end_offset']
            break
        return True

    def reindex_steps(self, attempt_id: str, channel: str, *, max_lines: int | None = None,
                      max_bytes: int | None = None, cancel_event=None):
        """Finite verified scanning; only complete exact lines become events.

        Retain this iterator only for active scheduling steps. Its spool/hash/
        cursor are private derived state; admitted CAS bytes and committed line
        frontiers are the only restart authority. One source read per yield is
        bounded by the quantum. Extent verification and scanning are separate
        passes, so a corrupt extent cannot publish even its first complete line.
        """
        from .execution.process import MAX_MODEL_OUTPUT_BYTES

        quantum = 256 * 1024 if max_bytes is None else max_bytes
        if quantum <= 0 or (max_lines is not None and max_lines <= 0):
            raise ValueError('observation scan budgets must be positive')
        membership = self.membership(attempt_id)
        if membership and membership.get('evidence_contract'):
            declaration = membership['channels'].get(channel)
            if declaration is None or declaration['role']!='provider-output' or declaration['parser']!='provider-jsonl':
                return {'work_remaining':False}
        with self.store._connect() as conn:
            conn.execute('BEGIN')
            latest = self._latest(conn, attempt_id, 'attempt.observation', channel)
            frontier = latest['end_offset'] if latest else 0
            source_seq = (latest or {}).get('source_seq', 0)
            source_offset = (latest or {}).get('source_offset', 0)
            pinned_version = self._version(conn, attempt_id, 'attempt.chunk')
            attempt = conn.execute("""SELECT a.invocation_id,i.project_id,json_extract(i.route_json,'$.provider') AS provider
                FROM attempts a JOIN invocations i USING(invocation_id) WHERE attempt_id=?""", (attempt_id,)).fetchone()
        state = {'frontier':frontier}

        def scan():
            offset = frontier
            line_size = 0
            line_count = 0
            prepared = []
            prepared_bytes = 0
            seq = source_seq
            extent_offset = source_offset
            inclusive = True

            def publish():
                nonlocal prepared, prepared_bytes
                if not prepared:
                    return True
                if not self._publish_index_batch(attempt_id, channel, attempt, prepared, cancel_event=cancel_event):
                    return False
                state['frontier'] = prepared[-1]['end_offset']
                prepared = []
                prepared_bytes = 0
                return True

            # A disk-only spool, at most the existing single-line CAS limit.
            # It needs no fsync: after process loss, reconstruct from admitted
            # raw extents, never promote private spool bytes to authority.
            with tempfile.TemporaryFile(mode='w+b', prefix='observation-scan-') as spool:
                while True:
                    with self.store._connect() as conn:
                        row = conn.execute("SELECT seq,payload_json FROM events WHERE subject_type='attempt' AND subject_id=? AND event_type='attempt.chunk' AND seq" + ('>=?' if inclusive else '>?') + " AND seq<=? AND json_extract(payload_json,'$.channel')=? ORDER BY seq LIMIT 1", (attempt_id,seq,pinned_version,channel)).fetchone()
                    if row is None:
                        break
                    seq = row['seq']
                    inclusive = False
                    item = json.loads(row['payload_json'])
                    start = item.get('offset', extent_offset)
                    end = start + item['byte_count']
                    extent_offset = end
                    if end <= frontier:
                        yield {'phase':'metadata','bytes':0,'work_remaining':True}
                        continue
                    if start > offset + line_size or end < start:
                        raise LatticeConflict('observation source frontier has a gap')
                    path = self.store.blobs.path_for(item['sha256'])
                    descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | getattr(os, 'O_NOFOLLOW', 0))
                    # Unbuffered reads make the actual-byte quantum observable;
                    # no hidden buffered prefetch can consume another quantum.
                    with os.fdopen(descriptor, 'rb', buffering=0) as stream:
                        before = os.fstat(stream.fileno())
                        def identity(value):
                            return (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns)
                        def unchanged():
                            if identity(os.fstat(stream.fileno())) != identity(before) or identity(path.stat()) != identity(before):
                                raise LatticeConflict('observation source extent changed during scanning')
                        if not stat.S_ISREG(before.st_mode) or path.is_symlink() or before.st_size != item['byte_count']:
                            raise LatticeConflict('observation source extent changed')
                        digest = hashlib.sha256()
                        remaining = item['byte_count']
                        while remaining:
                            unchanged()
                            raw = stream.read(min(64 * 1024, quantum, remaining))
                            if not raw:
                                raise LatticeConflict('observation source extent truncated')
                            remaining -= len(raw)
                            digest.update(raw)
                            yield {'phase':'verifying','bytes':len(raw),'source_seq':seq,'work_remaining':True}
                        unchanged()
                        if digest.hexdigest() != item['sha256']:
                            raise LatticeConflict('observation source extent hash changed')
                        position = max(0, offset + line_size - start)
                        stream.seek(position)
                        while position < item['byte_count']:
                            unchanged()
                            raw = stream.read(min(64 * 1024, quantum, item['byte_count'] - position))
                            if not raw:
                                raise LatticeConflict('observation source extent truncated')
                            position += len(raw)
                            unchanged()
                            yield {'phase':'scanning','bytes':len(raw),'source_seq':seq,'work_remaining':True}
                            cursor = 0
                            while cursor < len(raw):
                                boundary = raw.find(b'\n', cursor)
                                stop = len(raw) if boundary < 0 else boundary + 1
                                count = stop - cursor
                                if line_size + count > MAX_MODEL_OUTPUT_BYTES:
                                    raise LatticeConflict('observation record exceeds the supported object limit; admitted raw evidence retained')
                                spool.write(memoryview(raw)[cursor:stop])
                                line_size += count
                                cursor = stop
                                if boundary < 0:
                                    continue
                                # This explicit larger parse/publication unit is
                                # bounded by the supported object size, not by
                                # the scan quantum. LF alone delimits records.
                                spool.seek(0)
                                line = spool.read(line_size)
                                spool.seek(0)
                                spool.truncate(0)
                                try:
                                    message = strict_json_loads(line.decode('utf-8', errors='strict'))
                                    records = normalize(message) if isinstance(message, dict) else []
                                    if isinstance(message, dict) and attempt['provider'] == 'google':
                                        records.extend(antigravity_web_observations(message))
                                    framing = 'json-object' if isinstance(message, dict) else 'nonobject'
                                except (UnicodeDecodeError, ValueError, RecursionError):
                                    records = []
                                    framing = 'unparsed'
                                if cancel_event is not None and cancel_event.is_set():
                                    return {'work_remaining':False}
                                unchanged()
                                if prepared and prepared_bytes + len(line) > 256 * 1024:
                                    if not publish():
                                        return {'work_remaining':False}
                                prepared.append({'invocation_id':attempt['invocation_id'],'channel':channel,'offset':offset,'end_offset':offset+len(line),
                                                 'source_seq':seq,'source_offset':start,'_bytes':line,
                                                 'framing':framing,'records':records,'authority':'provider-evidence'})
                                prepared_bytes += len(line)
                                offset += len(line)
                                line_size = 0
                                line_count += 1
                                if len(prepared) == 128:
                                    if not publish():
                                        return {'work_remaining':False}
                                if max_lines is not None and line_count >= max_lines:
                                    if not publish():
                                        return {'work_remaining':False}
                                    # Retain the verified extent and unread
                                    # suffix across record quanta as well as
                                    # byte quanta; never rehash its prefix just
                                    # because 32 small lines were published.
                                    yield {'phase':'publishing','bytes':0,'work_remaining':True}
                                    line_count = 0
                        unchanged()
                if not publish():
                    return {'work_remaining':False}
                with self.store._connect() as conn:
                    newest = self._latest_event(conn, attempt_id, 'attempt.chunk', channel)
                    more = newest is not None and newest['seq'] > pinned_version
                # At the pinned available EOF, a partial line stays pending.
                # No internal continuation spins waiting for its future LF.
                return {'work_remaining':more}

        steps = scan()
        try:
            while True:
                if cancel_event is not None and cancel_event.is_set():
                    return {'work_remaining':False}
                with self.store._connect() as conn:
                    current = self._latest(conn, attempt_id, 'attempt.observation', channel)
                if (current['end_offset'] if current else 0) != state['frontier']:
                    # A concurrent indexer committed first. Drop private state;
                    # the next finite visit rebinds to that durable frontier.
                    return {'work_remaining':True}
                try:
                    progress = next(steps)
                except StopIteration as finished:
                    return finished.value
                yield progress
        finally:
            steps.close()

    def reconcile_journal(self, attempt_id: str, root: Path, *, import_raw: bool = True, index: bool = True, **index_options):
        """Legacy suffix import cannot extend a declared committed frontier.

        New-boundary projection reconstruction is separate work. Only reindex
        committed CAS output here; raw suffixes remain diagnostic evidence.
        """
        membership = self.membership(attempt_id)
        if membership and membership.get('evidence_contract'):
            for channel, declaration in membership['channels'].items():
                if index and declaration['role']=='provider-output' and declaration['parser']=='provider-jsonl':
                    self.reindex(attempt_id,channel, **index_options)
            return
        if not import_raw:
            if index:
                self.reindex(attempt_id, 'stdout', **index_options)
            return
        for channel in ('stdout', 'stderr'):
            path = root / (channel+'.log')
            if not path.exists():
                continue
            raw = path.read_bytes()
            prior = self.bytes(attempt_id, channel)
            if not raw.startswith(prior):
                raise LatticeConflict('persisted journal disagrees with admitted observation prefix')
            if len(raw)>len(prior):
                self.append(attempt_id, channel, raw[len(prior):], offset=len(prior), index=False)
            if index and channel=='stdout':
                self.reindex(attempt_id, channel, **index_options)
