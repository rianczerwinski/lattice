"""Explicit installation paths shared by fixture parents and fresh interpreters.

Changing DEFAULT_DATA_ROOT does not rebind module constants computed at import.
Keep publication/recovery on the test's own paths, including early exceptions.
"""
from pathlib import Path


def bind_publication_paths(install, root, *, monkeypatch=None):
    root = Path(root).absolute()
    runtime = root / 'runtime'
    paths = dict(RUNTIME_ROOT=runtime, VERSIONS_ROOT=runtime / 'versions',
                 CURRENT_LINK=runtime / 'current', PREVIOUS_LINK=runtime / 'previous',
                 SHIM=root / '.local/bin/lattice', LAUNCH_AGENTS=root / 'LaunchAgents',
                 LOG_ROOT=root / 'logs')
    for name, path in paths.items():
        if monkeypatch is None:
            setattr(install, name, path)
        else:
            monkeypatch.setattr(install, name, path)
    return paths
