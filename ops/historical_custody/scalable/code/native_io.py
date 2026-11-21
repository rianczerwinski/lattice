"""Bound native Restic output without discarding retained diagnostic bytes.

The historical operation's existing lock/capacity descriptors enter the child.
The native repository and application receipts remain completion authorities.
"""
from collections import deque
import json
import math
import os
from pathlib import Path
import selectors
import subprocess
import time

OUTPUT_BYTES = 64 * 1024**2
METADATA_BYTES = 16 * 1024**2
LINE_BYTES = 65536


def run(executable, arguments, output, *, descriptors=(), stream=False,
        on_progress=None, timeout=12*3600, stall_seconds=15*60,
        output_bytes=OUTPUT_BYTES, metadata_bytes=METADATA_BYTES):
    """Retain an exact captured prefix; a limit crossing is an explicit refusal.

    One read chunk may cross the retained-output ceiling. The result reports
    truncation/refusal rather than fabricating a native exit code or accepting
    partial JSON as a successful metadata result.
    """
    if (any(type(value) not in (int, float) or not math.isfinite(value) or value <= 0
            for value in (timeout, stall_seconds))
            or type(output_bytes) is not int or not 0 < output_bytes <= OUTPUT_BYTES
            or type(metadata_bytes) is not int or not 0 < metadata_bytes <= METADATA_BYTES):
        raise ValueError('finite native deadlines and bounded output ceilings required')
    output = Path(output)
    started, monotonic = time.time(), time.monotonic()
    completed, changed, elapsed, count = None, 0.0, 0.0, 0
    metadata, pending, terminal = bytearray(), b'', deque(maxlen=16)
    refusal = None
    command = [str(executable), *map(str, arguments)]
    with output.open('xb') as retained:
        os.chmod(output, 0o600)
        process = subprocess.Popen(command, stdin=subprocess.DEVNULL,
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                   pass_fds=tuple(descriptors))
        assert process.stdout is not None
        selector = selectors.DefaultSelector()
        selector.register(process.stdout, selectors.EVENT_READ)
        pipe_open = True
        try:
            while pipe_open or process.poll() is None:
                elapsed = max(elapsed, time.time()-started, time.monotonic()-monotonic)
                if elapsed > timeout:
                    refusal = 'native command deadline exceeded'
                elif stream and elapsed-changed > stall_seconds:
                    refusal = 'native command made no reported progress before stall deadline'
                if refusal:
                    if process.poll() is None:
                        process.kill()
                    break
                for key, _events in selector.select(0.25):
                    chunk = os.read(key.fd, 65536)
                    if not chunk:
                        selector.unregister(key.fileobj)
                        pipe_open = False
                        continue
                    retained.write(chunk)
                    retained.flush()
                    count += len(chunk)
                    if count > output_bytes:
                        refusal = 'retained native output byte ceiling exceeded'
                        break
                    if not stream:
                        if len(metadata)+len(chunk) > metadata_bytes:
                            refusal = 'native metadata byte ceiling exceeded'
                            break
                        metadata.extend(chunk)
                        continue
                    pending += chunk
                    while b'\n' in pending:
                        raw, pending = pending.split(b'\n', 1)
                        if len(raw) > LINE_BYTES:
                            refusal = 'native JSON line byte ceiling exceeded'
                            break
                        text = raw.decode('utf-8', 'replace').strip()
                        if not text:
                            continue
                        try:
                            event = json.loads(text)
                        except json.JSONDecodeError:
                            continue  # Exact diagnostic text remains in output.
                        if not isinstance(event, dict):
                            refusal = 'native progress event is not an object'
                            break
                        if event.get('message_type') == 'status':
                            progress = tuple(event.get(name) for name in
                                             ('bytes_done','files_done','bytes_restored','files_restored',
                                              'bytes_skipped','files_skipped','total_bytes','total_files'))
                            if progress != completed:
                                completed, changed = progress, elapsed
                            if on_progress:
                                on_progress(event)
                        else:
                            terminal.append(text)
                    if len(pending) > LINE_BYTES:
                        refusal = 'native JSON line byte ceiling exceeded'
                    if refusal:
                        break
                if not pipe_open and process.poll() is None:
                    time.sleep(0.05)
            if refusal and process.poll() is None:
                process.kill()
            process.wait(timeout=10)
            # Restic JSON events are newline-delimited. A final unterminated
            # event is retained diagnostically but cannot become a summary.
            retained.flush()
            os.fsync(retained.fileno())
        finally:
            selector.close()
            process.stdout.close()
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)
    result = {'args': command, 'exit': process.returncode,
              'seconds': elapsed, 'output_bytes': count, 'output': str(output),
              'output_complete': refusal is None, 'refusal': refusal}
    if stream:
        return result, '\n'.join(terminal)
    try:
        return result, metadata.decode('utf-8')
    except UnicodeDecodeError:
        result['refusal'] = 'native metadata is not UTF-8; raw bytes retained'
        return result, ''
