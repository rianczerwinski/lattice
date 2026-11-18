"""Lattice's local-first conversational lattice kernel.

Load the public convenience exports on access. Importing a bounded backup
component must not initialize conversation providers before startup accounting.
"""
from importlib import import_module
from typing import TYPE_CHECKING

from .__about__ import __version__

if TYPE_CHECKING:
    from .config import LatticeConfig
    from .client import LatticeClient, LatticeClientError
    from .operations import Lattice
    from .store import LatticeStore

__all__ = ["Lattice", "LatticeClient", "LatticeClientError", "LatticeConfig", "LatticeStore", "__version__"]

_EXPORTS = {
    "LatticeConfig": ".config",
    "LatticeClient": ".client",
    "LatticeClientError": ".client",
    "Lattice": ".operations",
    "LatticeStore": ".store",
}


def __getattr__(name):
    module = _EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(module, __name__), name)
    globals()[name] = value
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__))
