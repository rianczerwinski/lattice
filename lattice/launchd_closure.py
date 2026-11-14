"""Current macOS closure observations for explicitly qualified managed routes.

Fresh independent worker/repository exclusion is supplied by H6. Process group
absence alone is never authority. Trusted supported descendants must retain the
qualified ownership descriptions. An escaped holder keeps exclusion unavailable;
a route that closes those descriptions early is outside this proof contract.
"""
import ctypes
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from .native_settlement import canonical, digest, source


def predecessor(home, binding):
    from .launchd_backup import validate_ack, validate_retained_guardian
    attempt_id = binding['predecessor']['attempt_id']
    attempt = home/'attempts'/attempt_id
    intent = source(attempt/'dispatch-intent.json')[1]
    ack = source(attempt/'ownership-ack.json')[1]
    validate_ack(ack,intent,source(attempt/'dispatch-intent.json')[0]['sha256'])
    guardian = source(attempt/'native-guardian.json')[1]
    validate_retained_guardian(guardian,home,attempt_id,binding['baseline'])
    if (binding['request'] != source(home/'request.json')[0]
            or binding['predecessor']['launch'] != source(attempt/'launch.json')[0]
            or intent.get('route') != 'launchd-foreground-v1'):
        raise OSError('closure does not bind managed predecessor')
    return ack['pgid']


def supervisor_excluded(home):
    # Probe the existing inode only; missing is unknown, never successful empty.
    fd = os.open(home/'supervisor.lock',os.O_RDWR|os.O_NOFOLLOW)
    try:
        opened,named = os.fstat(fd),(home/'supervisor.lock').stat()
        if (opened.st_dev,opened.st_ino) != (named.st_dev,named.st_ino):
            raise OSError('supervisor exclusion inode changed')
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    finally:
        os.close(fd)


class LaunchdClosureProvider:
    identity = 'darwin-qualified-descriptor-exclusion-and-ps-v1'
    def __init__(self,home,qualification):
        self.home,self.qualification = Path(home),qualification

    def observe(self,binding,ownership):
        if sys.platform != 'darwin':
            raise OSError('macOS closure provider required')
        started = time.monotonic()
        pgid = predecessor(self.home,binding)
        supervisor_excluded(self.home)
        result = subprocess.run(['/bin/ps','-axo','pid=,pgid=,rss='],
            stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.PIPE,
            timeout=1,check=True,env={'PATH':os.defpath,'LC_ALL':'C'})
        if len(result.stdout) > 4*1024**2:
            raise OSError('process observation exceeds bound')
        rows = []
        for line in result.stdout.splitlines():
            values = line.split()
            if len(values) != 3:
                raise OSError('incomplete process observation')
            row = tuple(map(int,values))
            if row[0] <= 0 or row[1] <= 0 or row[2] < 0:
                raise OSError('invalid process observation')
            rows.append(row)
        self_rows = [r for r in rows if r[0] == os.getpid()]
        if len(self_rows) != 1 or any(r[1] == pgid for r in rows):
            raise OSError('predecessor group remains or finalizer RSS unknown')
        scopes = sorted({name for _,raw in binding['registrations']
            for name in json.loads(raw).get('scopes',[json.loads(raw)['home']])})
        from .recovered_quiescence import CONTRACT
        return dict(contract_version=CONTRACT,binding_sha256=digest(canonical(binding)),
            ownership=ownership,qualification=self.qualification,
            started_monotonic=started,finished_monotonic=time.monotonic(),
            writer_coverage='complete',descriptor_coverage='complete',unknown_holders=[],
            remaining_writers=[],closed_registrations=[k for k,_ in binding['registrations']],
            closed_scopes=scopes,current_rss_bytes=self_rows[0][2]*1024,
            platform_observation=dict(pgid=pgid,source='ps-current-process-table',
                process_table_sha256=digest(result.stdout)),
            proof_limit='Qualified same-group trusted children retaining worker/repository descriptions; no historical peak, unknown holder or arbitrary setsid containment claim.')


class DarwinClosureVerifier:
    identity = 'darwin-independent-libproc-pgrp-verifier-v2'
    def __init__(self,home):
        self.home = Path(home)

    def verify(self,evidence,binding,ownership):
        if sys.platform != 'darwin':
            raise OSError('macOS independent verifier required')
        # A separately issued kernel query, rather than parsing/endorsing ps.
        # Local libproc.h exposes proc_listpgrppids; proc_info.h defines groups.
        pgid = predecessor(self.home,binding)
        supervisor_excluded(self.home)
        library = ctypes.CDLL('/usr/lib/libproc.dylib',use_errno=True)
        query = library.proc_listpgrppids
        query.argtypes = [ctypes.c_int,ctypes.c_void_p,ctypes.c_int]
        query.restype = ctypes.c_int
        slots = (ctypes.c_int*4096)()
        ctypes.set_errno(0)
        count = query(pgid,slots,ctypes.sizeof(slots))
        # proc_listpgrppids divides proc_listpids bytes by sizeof(pid_t).
        # Saturation or errno cannot be interpreted as a complete empty group.
        if count < 0 or ctypes.get_errno() or count >= len(slots):
            raise OSError('independent group observation unavailable/truncated')
        if any(slots[i] for i in range(count)):
            return False
        return (evidence.get('ownership') == ownership
            and evidence.get('platform_observation',{}).get('pgid') == pgid
            and evidence.get('binding_sha256') == digest(canonical(binding)))
