"""Open a retained result using the ordinary CLI on a bound installed runtime."""

import hashlib
import importlib.util
import json
from pathlib import Path
import sys


OVERLAY = {'client.py', 'security.py', 'cumulative_work_cli.py', 'cumulative_work_result.py'}


def checked_bytes(path, digest):
    if path.resolve(strict=True) != path or not path.is_file():
        raise ValueError(f'redirected work result dependency: {path}')
    body = path.read_bytes()
    if hashlib.sha256(body).hexdigest() != digest:
        raise ValueError(f'work result dependency changed: {path}')
    return body


def run(arguments):
    binding_digest, *command = arguments
    if command[:2] != ['work', 'result']:
        raise ValueError('the bound program only serves lattice work result')
    home = Path(__file__).resolve().parent
    binding = json.loads(checked_bytes(home / 'binding.json', binding_digest))
    runtime = Path(binding['runtime'])
    if runtime.resolve(strict=True) != runtime or Path(sys.prefix) != runtime / '.venv':
        raise ValueError('work result CLI interpreter differs from the bound installed runtime')
    manifest = json.loads(checked_bytes(runtime / 'runtime.json', binding['runtime_manifest_sha256']))
    overlay = home / 'overlay'
    if overlay.resolve(strict=True) != overlay or {path.name for path in overlay.iterdir()} != OVERLAY:
        raise ValueError('work result Python overlay membership differs')
    for name in OVERLAY:
        checked_bytes(overlay / name, binding['overlay'][name])

    package = Path(manifest['module_locations']['lattice'])
    if not package.is_relative_to(runtime / '.venv') or package.resolve(strict=True) != package:
        raise ValueError('work result CLI package differs from the bound installed runtime')
    if any(name == 'lattice' or name.startswith('lattice.') for name in sys.modules):
        raise ValueError('work result CLI package loaded before the bound overlay')
    # Lattice's initializer imports its client. Set the package search order
    # before executing that initializer so it cannot cache the old client.
    spec = importlib.util.spec_from_file_location('lattice', package,
                                                  submodule_search_locations=[str(overlay), str(package.parent)])
    module = importlib.util.module_from_spec(spec)
    sys.modules['lattice'] = module
    spec.loader.exec_module(module)
    from lattice.cli import main

    main(command)


if __name__ == '__main__':
    try:
        run(sys.argv[1:])
    except (OSError, RuntimeError, ValueError, KeyError, TypeError) as error:
        print(f'lattice: {error}', file=sys.stderr)
        raise SystemExit(1)
