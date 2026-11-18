"""Startup imports preserve bounded accounting entry and public export identity."""
import os
from pathlib import Path
import subprocess
import sys


def isolated(code):
    source = Path(__file__).resolve().parents[1]
    env = dict(os.environ, PYTHONPATH=str(source), PYTHONDONTWRITEBYTECODE='1')
    return subprocess.run([sys.executable, '-B', '-c', code], env=env, capture_output=True, text=True, timeout=15)


def test_accounting_entry_does_not_load_conversation_providers():
    result = isolated("""
import sys
from lattice.allocation_runtime import integrity_entry23
for name in ('lattice.operations', 'lattice.store', 'lattice.execution', 'claude_agent_sdk', 'mcp'):
    assert name not in sys.modules, 'startup imported conversation provider before accounting: '+name
print('bounded-import-closure')
""")
    assert result.returncode == 0, result.stdout+result.stderr


def test_lazy_public_exports_preserve_identity():
    result = isolated("""
import lattice
from importlib import import_module
assert set(lattice.__all__) <= set(dir(lattice))
for name, module in [('LatticeConfig','config'),('LatticeClient','client'),('LatticeClientError','client'),('Lattice','operations'),('LatticeStore','store')]:
    expected = getattr(import_module('lattice.'+module),name)
    assert getattr(lattice,name) is expected
    assert getattr(lattice,name) is expected
try:
    lattice.nonexistent_export
except AttributeError:
    pass
else:
    raise AssertionError('unknown export accepted')
print('public-export-identity')
""")
    assert result.returncode == 0, result.stdout+result.stderr
