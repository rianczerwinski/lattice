"""Preopened lock-independent all-thread timeout evidence for private controls."""
import faulthandler
import json
import os
from pathlib import Path
import threading
import time


class Diagnostics:
    def __init__(self,path,state,*,timeout=6):
        self.path=Path(path);self.state=state;self.timeout=timeout
        self.stream=self.path.open('xb',buffering=0)
        self.stop=threading.Event();self.last_progress=None;self.last_dump=0
        self.thread=threading.Thread(target=self.loop,daemon=True,name='timeout-diagnostics')

    def dump(self,reason):
        # No inventory lock, path traversal, publication fsync or stream lock.
        value=dict(reason=reason,at_monotonic=time.monotonic(),state=self.state())
        os.write(self.stream.fileno(),(json.dumps(value,sort_keys=True,default=str)+'\n').encode())
        faulthandler.dump_traceback(file=self.stream,all_threads=True)

    def loop(self):
        while not self.stop.wait(0.5):
            now=time.monotonic();state=self.state();progress=state.get('last_safety')
            if progress is None:progress=state.get('start',now)
            if now-progress>=self.timeout and now-self.last_dump>=self.timeout:
                self.dump('safety-timeout');self.last_dump=now

    def __enter__(self):self.thread.start();return self

    def __exit__(self,kind,value,traceback):
        if kind is not None:self.dump('exception-before-teardown: '+repr(value))
        self.stop.set();self.thread.join(timeout=1);self.stream.close()
