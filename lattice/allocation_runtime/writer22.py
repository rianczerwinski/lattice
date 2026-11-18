"""Pre-write registration for the private Python control process.

The native snapshot callbacks cover clone creation before ctypes enters C.
Python audit events cover ordinary file opens, links, renames and SQLite families.
This is accounting instrumentation, not a sandbox for arbitrary extension code.
"""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import sys
import threading
from urllib.parse import unquote, urlsplit, parse_qs

_ACTIVE=None
_INSTALLED=False
_LOCAL=threading.local()


def _path(value,dir_fd=None):
    if isinstance(value,int):return None
    if dir_fd not in (None,-1):raise RuntimeError('allocation audit cannot resolve dir_fd; allocation refused')
    return Path(os.path.abspath(os.fsdecode(value)))


def _audit(event,args):
    monitor=_ACTIVE
    if monitor is None or getattr(_LOCAL,'busy',False):return
    paths=[];sqlite=False
    if event=='open':
        value,mode,flags=args
        if not flags & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC|os.O_APPEND):return
        path=_path(value)
        if path is None:return  # Already opened descriptor; registered at its open.
        if path==Path('/dev/null'):return
        paths=[path]
    elif event=='sqlite3.connect':
        value=args[0]
        if value==':memory:':return
        value=os.fsdecode(value)
        if value.startswith('file:'):
            parts=urlsplit(value);query=parse_qs(parts.query)
            if query.get('mode') in (['ro'],['memory']):return
            value=unquote(parts.path)
        paths=[_path(value)];sqlite=True
    elif event in ('os.link','os.rename'):
        paths=[_path(args[1],args[3])]
    else:return
    _LOCAL.busy=True
    try:
        for path in paths:
            if path in getattr(monitor.inventory,'controls',()):continue
            roots=(monitor.inventory.root,*getattr(monitor.inventory,'lock_roots',()))
            if any(path==root or root in path.parents for root in roots):
                # The sampler must publish its own evidence even on refusal.
                if threading.current_thread() is not monitor.thread:monitor.check()
                monitor.inventory.register(path,sqlite=sqlite)
            else:raise RuntimeError('uncovered allocating path; write refused: '+str(path))
    finally:_LOCAL.busy=False


@contextmanager
def writers(monitor):
    global _ACTIVE,_INSTALLED
    if not _INSTALLED:sys.addaudithook(_audit);_INSTALLED=True
    if _ACTIVE is not None:raise RuntimeError('nested private allocation instrumentation refused')
    from lattice import backup_allocation
    token=backup_allocation._ACTIVE.set(monitor)
    _ACTIVE=monitor
    try:yield
    finally:
        _ACTIVE=None;backup_allocation._ACTIVE.reset(token)


def atomic_json(path,value):
    """Fixed registered publication slots; no per-observation path churn."""
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
    temporary=path.with_name(path.name+'.next')
    with temporary.open('w') as stream:
        json.dump(value,stream,sort_keys=True);stream.write('\n');stream.flush();os.fsync(stream.fileno())
    os.replace(temporary,path)
    descriptor=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY)
    try:os.fsync(descriptor)
    finally:os.close(descriptor)
