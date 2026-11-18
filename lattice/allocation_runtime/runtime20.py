"""Private service and native Python launch adapters inside the existing guardian."""
from contextlib import contextmanager
from contextvars import ContextVar
import http.client
import importlib.util
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time
import uuid
from .boundary20 import require, private, plain, save_new, digest

ROOT = Path(__file__).resolve().parent
MAINTENANCE = {('GET','/api/health'), ('GET','/api/v1/maintenance'), ('POST','/api/v1/maintenance')}


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    value = importlib.util.module_from_spec(spec)
    sys.modules[name] = value
    spec.loader.exec_module(value)
    return value


def private_operator(path, home, data_root, loader):
    path = private(path, home)
    _, value = loader(path)
    require(plain(value['source']) == plain(data_root), 'retirement source is not private service root')
    require(value['volume_reservation_required'] is True, 'private retirement needs reservation')
    private(value['control_root'], home)
    backend = value['backend']
    require(backend['kind'] == 'restic-online-v1', 'private retirement must retain actual repository route')
    for name in ('repository', 'control', 'kit'):
        private(backend[name], home)
    return value


class DirectClient:
    """Existing maintenance serialization over direct HTTP; no proxy or redirect."""
    def __init__(self, endpoint, token):
        require(token and '\n' not in token, 'private token required')
        self.base_url, self.host_header = endpoint.url, '127.0.0.1:'+str(endpoint.port)
        self.port, self.token = endpoint.port, token

    def _request(self, method, path, payload=None, *, timeout=2):
        from lattice.client import LatticeClientError
        require((method,path) in MAINTENANCE, 'request outside private maintenance surface')
        connection = http.client.HTTPConnection('127.0.0.1', self.port, timeout=timeout)
        try:
            connection.request(method, path, body=None if payload is None else json.dumps(payload),
                headers={'Host': self.host_header, 'Authorization':'Bearer '+self.token,
                         'Content-Type':'application/json'})
            response = connection.getresponse()
            require(200 <= response.status < 300, 'private HTTP status '+str(response.status))
            raw = response.read(1024*1024+1)
            require(len(raw) <= 1024*1024, 'private HTTP response budget')
            return json.loads(raw)
        except (OSError, ValueError, RuntimeError, http.client.HTTPException) as error:
            raise LatticeClientError(str(error)) from error
        finally:
            connection.close()

    def maintenance_status(self):
        return self._request('GET','/api/v1/maintenance')

    def maintenance_transition(self, value):
        from lattice.client import LatticeClient
        return LatticeClient.maintenance_transition(self, value)


class MaintenanceSurface:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope['type'] == 'lifespan':
            return await self.app(scope, receive, send)
        if scope['type'] != 'http' or (scope.get('method'),scope.get('path')) not in MAINTENANCE:
            if scope['type'] == 'http':
                await send({'type':'http.response.start','status':404,'headers':[]})
                await send({'type':'http.response.body','body':b'private maintenance only'})
            else:
                await send({'type':'websocket.close','code':1008})
            return
        await self.app(scope, receive, send)


def guardian():
    value = int(os.environ['LATTICE_GUARDIAN_PID'])
    require(value > 1 and os.getpgrp() == value, 'launch outside owned guardian')
    return value


class PythonChildren:
    """Instrument existing -I -B -c native children without replacing their code.

    Exact argv/code is retained before dispatch. Every child samples its own
    anonymous descriptors; the outer existing supervisor remains kill authority.
    """
    def __init__(self, home, lease, limits, dependencies, save, *, catalog=None):
        self.home, self.lease, self.limits = Path(home), lease, limits
        self.dependencies, self.save = dependencies, save
        self.live = []
        self.owned_fds = ()
        self.catalog = catalog
        self.scope = ContextVar("native_launch_scope",default=None)
        self.completions = {}

    @contextmanager
    def launch_scope(self, paths, *, label):
        token=self.scope.set((tuple(paths),label))
        try:yield
        finally:self.scope.reset(token)

    def launch(self, command, **kwargs):
        guardian()
        require(self.catalog is not None,'shared parent catalog required before native launch')
        scopes = kwargs.pop('allocation_scopes',None)
        if scopes is None and self.scope.get() is not None:scopes=self.scope.get()[0]
        require(scopes is not None,'explicit bounded native prelaunch scopes required')
        command = list(map(str,command))
        require(command[1:4] == ['-I','-B','-c'], 'only bound native isolated Python -c route supported')
        require(not kwargs.get('start_new_session') and not kwargs.get('shell'), 'detached native child refused')
        unit = self.home/('child-'+uuid.uuid4().hex)
        self.catalog.watch(unit,tree=True)
        for scope in scopes:self.catalog.watch(scope,tree=True)
        from .lifecycle23 import Completion
        completion=Completion(self.catalog,unit,guardian())
        unit.mkdir(mode=0o700)
        spec = dict(command=command, home=str(unit), roots=[str(self.home)], limits=self.limits,
                    dependencies=self.dependencies, identity=str(unit), mode='code', shared_catalog=self.catalog.spec(), ownership_fds=list(self.owned_fds))
        save_new(unit/'request.json', spec)
        actual = command[:3]+[str(ROOT/'child20.py'),str(unit/'request.json')]
        kwargs['pass_fds'] = tuple(dict.fromkeys((*kwargs.get('pass_fds',()),self.lease['fd'],*self.owned_fds)))
        process = subprocess.Popen(actual, **kwargs)
        self.live.append((process,unit))
        self.completions[process]=completion
        completion.started(process)
        self.save(unit/'process.json',dict(pid=process.pid, guardian=guardian()))
        return process

    def stop(self, process):
        require(any(p is process for p,_ in self.live), 'unowned child stop refused')
        if process.poll() is not None:
            return
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
        require(process.returncode is not None, 'private child termination uncertain')

    def observations(self):
        from .accounting26 import valid_sample, FRESHNESS
        total = 0
        for process, unit in self.live:
            # Only this direct Popen grants liveness authority, never saved PID.
            ended = process.poll() is not None
            path = unit/'accounting.json'
            if not path.exists():
                require(not ended and time.time()- (unit/'request.json').stat().st_mtime <= FRESHNESS,
                        'allocating child accounting missing')
                continue
            if ended:
                done = json.loads((unit/'complete.json').read_bytes())
                require(done['accounting_sha256'] == digest(path), 'child final accounting differs')
                item = json.loads(path.read_bytes())
                require(item['identity'] == str(unit) and item['error'] is None, 'child accounting failed')
            else:
                item = valid_sample(path, str(unit), time.monotonic())
            # Named files are charged once by the parent tree inventory.
            total += item['anonymous_charged_bytes'] if not ended else 0
        return total

    def finish(self, process, *, descendant_observer=None):
        unit = next((unit for p,unit in self.live if p is process),None)
        require(unit is not None,'unowned native completion')
        if descendant_observer is not None:
            self.catalog.native_finished(process.pid,unit,process=process,observer=descendant_observer)
        else:self.completions[process].finish(process)


@contextmanager
def instrument_installer(installer, children):
    original = installer.subprocess
    class Proxy:
        def __getattr__(self, name):
            return getattr(original,name)
        def Popen(self, command, **kwargs):
            process=children.launch(command, **kwargs)
            # Keep the exact Popen object; the real consumer's successful reap
            # supplies completion. A timed-out migration remains owned/live.
            wait=process.wait
            def reaped(*args,**kw):
                result=wait(*args,**kw)
                children.finish(process)
                return result
            process.wait=reaped
            return process
        def run(self, command, **kwargs):
            # Keep the ordinary subprocess.run communication/timeout behavior,
            # but bind its Popen dispatch to this exact owned instrument.
            timeout = kwargs.pop('timeout', None)
            check = kwargs.pop('check', False)
            require('input' not in kwargs and not kwargs.pop('capture_output',False), 'unsupported native communication contract')
            process = children.launch(command, **kwargs)
            try:
                stdout, stderr = process.communicate(timeout=timeout)
            except BaseException:
                children.stop(process)
                raise
            finally:
                if process.poll() is not None:children.finish(process)
            result = subprocess.CompletedProcess(command,process.returncode,stdout,stderr)
            if check and result.returncode:
                raise subprocess.CalledProcessError(result.returncode,command,output=stdout,stderr=stderr)
            return result
    installer.subprocess = Proxy()
    try:
        yield
    finally:
        installer.subprocess = original


def retirement_config(spec, config_class, loader):
    home, data = Path(spec['arm']), Path(spec['data_root'])
    private_operator(spec['operator'],home,data,loader)
    kwargs = dict(data_root=data,axisvi_root=None,host='127.0.0.1',port=spec['port'],
        runtime_id=Path(spec['target']).name,octopus_base_url='http://127.0.0.1:1')
    if 'retirement_configuration' in config_class.__dataclass_fields__:
        kwargs['retirement_configuration'] = Path(spec['operator'])
    else:
        import lattice.payload_retirement as retirement
        def resolved_private(root):
            require(plain(root) == plain(data), 'retirement requested another data root')
            return private_operator(spec['operator'],home,data,loader)
        retirement.installed_configuration = resolved_private
    return config_class(**kwargs)


def serve(spec, listener_fd):
    """Real create_app startup/recovery on a maintenance-only prebound socket."""
    from lattice.backup_operator import configuration
    from lattice.config import LatticeConfig
    from lattice.server import create_app
    import uvicorn
    home, data = Path(spec['arm']), Path(spec['data_root'])
    private_operator(spec['operator'],home,data,configuration)
    require(Path(sys.prefix).resolve() == (Path(spec['target'])/'.venv').resolve(), 'private interpreter differs')
    listener = socket.socket(fileno=listener_fd)
    host, port = listener.getsockname()
    require(host == '127.0.0.1' and port == spec['port'], 'inherited endpoint differs')
    config = retirement_config(spec,LatticeConfig,configuration)
    app = MaintenanceSurface(create_app(config))
    uvicorn.Server(uvicorn.Config(app,host=host,port=port,lifespan='on',
        access_log=False,log_level='info')).run(sockets=[listener])


class ServiceCallbacks:
    def __init__(self, children, operator, before_start):
        self.children, self.operator, self.before_start = children, Path(operator), before_start
        self.logs = {}

    def start(self, target, endpoint):
        guardian()
        private(endpoint.home,self.children.home)
        self.before_start(target,endpoint.data_root)
        spec = dict(arm=str(endpoint.home),data_root=str(endpoint.data_root),
                    operator=str(self.operator),target=str(target),port=endpoint.port)
        # Plain repr literals are parsed as Python literals, never by a shell.
        code = 'import sys; sys.path.insert(0,'+repr(str(ROOT))+'); from runtime20 import serve; serve('+repr(spec)+','+str(endpoint.listener.fileno())+')'
        log_path = endpoint.home/('service-'+uuid.uuid4().hex+'.log')
        from .lifecycle23 import database_writers
        database_writers(self.children.catalog,endpoint.data_root)
        self.children.catalog.admit_cohort([log_path])
        log = log_path.open('xb')
        try:
            process = self.children.launch([str(target/'.venv/bin/python'),'-I','-B','-c',code],
                cwd=endpoint.home,stdin=subprocess.DEVNULL,stdout=log,stderr=log,
                pass_fds=(endpoint.listener.fileno(),),allocation_scopes=())
        finally:
            log.close()
        return process

    def stop(self, process):
        self.children.stop(process)
        self.children.finish(process)
